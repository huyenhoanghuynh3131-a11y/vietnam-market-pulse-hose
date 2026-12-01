"""
Adapter kết nối SSI FastConnect API v3 (REST + WebSocket, Read-Only).

Bám sát tài liệu chính thức SSI Developer Portal (v3):
- Xác thực: POST /api/v3/auth/token (apiKey, apiSecret) -> Bearer accessToken.
- REST Market Data (Read-Only):
  * GET /api/v3/data/securitiesByBoard?board=HOSE
  * GET /api/v3/data/indexList?board=HOSE
  * GET /api/v3/data/securitiesSummary (symbol hoặc index, from/to dạng YYYY/MM/DD)
  * GET /api/v3/data/indexSummary (index hoặc board, tradingDate dạng YYYY/MM/DD)
- WebSocket Market Data (Read-Only):
  * Endpoint: wss://stream.ssi.com.vn/ws/v3 (Authorization: Bearer <token>)
  * Subscribe: {"method": "SUBSCRIBE", "channel": "DATA", "topics": [...]}
  * Ánh xạ chính xác các trường rút gọn của indexsummary, trade, trade.index, quote, room, market.
- Bảo mật tuyệt đối: không in apiKey, apiSecret, token hay IP; tuyệt đối không kết nối /ws/v3/trading.
"""

from __future__ import annotations

import json
import random
import threading
import time
from datetime import date, timedelta
from typing import Any, Callable, Dict, Iterator, List, Optional, Sequence, Set, Tuple

import requests
import websocket

from src.config import AppConfig, load_config, mask_secret, setup_logging
from src.providers.base import (
    FOREIGN_FLOW_CANONICAL_COLUMNS,
    INDEX_CANONICAL_COLUMNS,
    STOCK_CANONICAL_COLUMNS,
    BaseMarketDataProvider,
    ProviderAuthError,
    ProviderConnectionError,
    ProviderError,
    ProviderRateLimitError,
    RateLimiter,
    ensure_canonical_record,
    format_timestamp_vn,
    normalize_session_status,
    normalize_trading_date,
    now_vn,
)

# ==============================================================================
# 1. HẰNG SỐ ENDPOINT SSI API V3 & HÀM TIỆN ÍCH CHUYỂN ĐỔI AN TOÀN
# ==============================================================================

DEFAULT_SSI_V3_REST_URL = "https://api.ssi.com.vn"
DEFAULT_SSI_V3_WS_URL = "wss://stream.ssi.com.vn/ws/v3"

LEGACY_V2_HOSTS = ("fc-data.ssi.com.vn", "fc-datahub.ssi.com.vn")
SENSITIVE_KEY_TOKENS = (
    "secret",
    "token",
    "password",
    "apikey",
    "consumerid",
    "authorization",
)

# Bảng chuẩn hóa mã chỉ số rút gọn từ luồng WebSocket (vd: VNIND -> VNINDEX)
INDEX_ALIAS_MAP: Dict[str, str] = {
    "VNIND": "VNINDEX",
    "VNINDEX": "VNINDEX",
    "VN30": "VN30",
    "HNXINDEX": "HNXINDEX",
    "HNXUPCOMINDEX": "UPCOMINDEX",
    "UPCOMINDEX": "UPCOMINDEX",
}


def _extract_first_key(payload: Dict[str, Any], candidates: Sequence[str]) -> Any:
    """Trích xuất giá trị đầu tiên khác None/rỗng theo danh sách biến thể tên khóa."""
    if not isinstance(payload, dict):
        return None

    for key in candidates:
        if key in payload and payload[key] not in (None, ""):
            return payload[key]

    lower_map = {str(k).lower(): v for k, v in payload.items()}
    for key in candidates:
        val = lower_map.get(key.lower())
        if val not in (None, ""):
            return val

    return None


def _to_float(value: Any) -> Optional[float]:
    """Chuyển đổi giá trị sang float an toàn, không crash khi gặp None/chuỗi rỗng."""
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return float(value)

    text = str(value).strip().replace(",", "")
    if not text or text in {"-", "--", "N/A", "NA", "null", "None"}:
        return None
    try:
        return float(text)
    except ValueError:
        return None


def _to_int(value: Any) -> Optional[int]:
    """Chuyển đổi giá trị sang int an toàn thông qua float."""
    parsed = _to_float(value)
    if parsed is None:
        return None
    return int(round(parsed))


def _nonzero_float(value: Any) -> Optional[float]:
    """Trả về None nếu giá trị bằng 0 (dùng cho trường o/h/l bị đặt '0' ở tick chỉ số)."""
    parsed = _to_float(value)
    if parsed is None or parsed == 0.0:
        return None
    return parsed


def _normalize_index_code(raw_code: Any, default: str = "VNINDEX") -> str:
    """Chuẩn hóa tên chỉ số (vd: 'VNIND' -> 'VNINDEX')."""
    if raw_code is None:
        return default
    cleaned = str(raw_code).strip().upper()
    if not cleaned:
        return default
    return INDEX_ALIAS_MAP.get(cleaned, cleaned)


def _sanitize_payload(obj: Any) -> Any:
    """Che toàn bộ trường nhạy cảm trước khi xuất mẫu kiểm tra."""
    if isinstance(obj, dict):
        cleaned: Dict[str, Any] = {}
        for k, v in obj.items():
            key_lower = str(k).lower()
            if any(tok in key_lower for tok in SENSITIVE_KEY_TOKENS):
                cleaned[k] = "[ĐÃ ẨN]"
            else:
                cleaned[k] = _sanitize_payload(v)
        return cleaned
    if isinstance(obj, list):
        return [_sanitize_payload(item) for item in obj]
    return obj


def _iter_date_chunks(
    start_date: date,
    end_date: date,
    max_days: int = 30,
) -> Iterator[Tuple[date, date]]:
    """Chia khoảng [start_date, end_date] thành từng đoạn tối đa `max_days` ngày."""
    if start_date > end_date:
        raise ValueError(
            f"start_date ({start_date}) không được lớn hơn end_date ({end_date})."
        )
    if max_days < 1:
        raise ValueError("max_days phải lớn hơn hoặc bằng 1.")

    cursor = start_date
    step = timedelta(days=max_days - 1)
    while cursor <= end_date:
        chunk_end = min(cursor + step, end_date)
        yield cursor, chunk_end
        cursor = chunk_end + timedelta(days=1)


def _format_ssi_v3_date(d: date) -> str:
    """Định dạng ngày chuẩn của SSI API v3: YYYY/MM/DD."""
    return d.strftime("%Y/%m/%d")


def _parse_maybe_json(payload: Any) -> Any:
    """Giải mã chuỗi JSON nếu đầu vào là chuỗi JSON."""
    if isinstance(payload, str):
        stripped = payload.strip()
        if (stripped.startswith("{") and stripped.endswith("}")) or (
            stripped.startswith("[") and stripped.endswith("]")
        ):
            try:
                return json.loads(stripped)
            except json.JSONDecodeError:
                return payload
    return payload


def _normalize_ws_url(raw_url: str) -> str:
    """Chuẩn hóa URL WebSocket dữ liệu thị trường SSI v3 về `wss://stream.ssi.com.vn/ws/v3`."""
    cleaned = (raw_url or "").strip().rstrip("/")
    if not cleaned or any(h in cleaned.lower() for h in LEGACY_V2_HOSTS) or cleaned.startswith("http"):
        return DEFAULT_SSI_V3_WS_URL
    if cleaned.lower() == "wss://stream.ssi.com.vn":
        return DEFAULT_SSI_V3_WS_URL
    return cleaned


# ==============================================================================
# 2. ADAPTER CHÍNH CHO SSI FASTCONNECT API V3
# ==============================================================================


class SSIProvider(BaseMarketDataProvider):
    """
    Adapter thu thập và chuẩn hóa dữ liệu thị trường HOSE từ SSI FastConnect API v3.
    """

    def __init__(
        self,
        config: Optional[AppConfig] = None,
        rate_limit_rps: float = 2.0,
        max_retries: int = 3,
        page_size: int = 100,
        chunk_days: int = 30,
        request_timeout: float = 20.0,
    ) -> None:
        self._config: AppConfig = config or load_config()
        self._logger = setup_logging(logger_name="market_pulse.ssi", config=self._config)
        self._tz_name: str = self._config.timeframe.timezone_name
        self._rate_limiter = RateLimiter(rate_limit_rps)
        self._max_retries: int = max(1, int(max_retries))
        self._page_size: int = max(1, int(page_size))
        self._chunk_days: int = max(1, min(30, int(chunk_days)))
        self._timeout: float = float(request_timeout)
        self._verify_ssl: bool = bool(self._config.ssi.verify_ssl)

        if not self._config.ssi.consumer_id or not self._config.ssi.consumer_secret:
            raise ProviderAuthError(
                "Thiếu SSI_CONSUMER_ID (apiKey) hoặc SSI_CONSUMER_SECRET (apiSecret) trong `.env`."
            )

        rest_url = (self._config.ssi.rest_url or DEFAULT_SSI_V3_REST_URL).strip().rstrip("/")
        if any(host in rest_url.lower() for host in LEGACY_V2_HOSTS):
            rest_url = DEFAULT_SSI_V3_REST_URL

        ws_url = _normalize_ws_url(self._config.ssi.stream_url)
        if "/trading" in ws_url.lower():
            raise ProviderError(
                "Từ chối kết nối đường dẫn giao dịch `/trading`: hệ thống bắt buộc chạy Read-Only."
            )

        self._rest_base_url: str = rest_url
        self._ws_url: str = ws_url

        self._session = requests.Session()
        self._session.headers.update(
            {
                "Content-Type": "application/json",
                "Accept": "application/json",
                "Accept-Language": "vi",
                "User-Agent": "MarketPulse-HOSE-Academic/1.0 (Read-Only)",
            }
        )
        self._token_lock = threading.Lock()
        self._access_token: Optional[str] = None
        self._token_type: str = "Bearer"
        self._token_expires_at: float = 0.0

        self._stream_lock = threading.Lock()
        self._ws_app: Optional[websocket.WebSocketApp] = None
        self._stream_thread: Optional[threading.Thread] = None
        self._stop_event: Optional[threading.Event] = None
        self._stream_connected = threading.Event()

        self._logger.info(
            "Khởi tạo SSIProvider (API v3) thành công | api_key=%s | rest=%s | ws=%s | rate_limit=%.1f req/s",
            mask_secret(self._config.ssi.consumer_id),
            self._rest_base_url,
            self._ws_url,
            self._rate_limiter.requests_per_second,
        )

    @property
    def provider_name(self) -> str:
        return "ssi"

    # --------------------------------------------------------------------------
    # Xác thực SSI API v3 & Lớp gọi REST phòng thủ
    # --------------------------------------------------------------------------

    def _authenticate(self, force_refresh: bool = False) -> str:
        """Lấy hoặc tái sử dụng Bearer accessToken từ POST /api/v3/auth/token."""
        with self._token_lock:
            now_epoch = time.time()
            if (
                not force_refresh
                and self._access_token
                and now_epoch < (self._token_expires_at - 60.0)
            ):
                return self._access_token

            auth_url = f"{self._rest_base_url}/api/v3/auth/token"
            payload = {
                "apiKey": self._config.ssi.consumer_id,
                "apiSecret": self._config.ssi.consumer_secret,
            }

            try:
                resp = self._session.post(
                    auth_url,
                    json=payload,
                    timeout=self._timeout,
                    verify=self._verify_ssl,
                )
            except requests.RequestException as exc:
                raise ProviderConnectionError(
                    f"Không thể kết nối máy chủ xác thực SSI v3: {exc.__class__.__name__}"
                ) from exc

            if resp.status_code in (401, 403):
                raise ProviderAuthError(
                    "SSI API v3 từ chối xác thực (401/403). Vui lòng kiểm tra apiKey/apiSecret."
                )
            if resp.status_code == 429:
                raise ProviderRateLimitError("Vượt giới hạn tần suất khi gọi /api/v3/auth/token.")
            if not resp.ok:
                raise ProviderAuthError(
                    f"Xác thực SSI API v3 thất bại (HTTP {resp.status_code})."
                )

            try:
                data = resp.json()
            except ValueError as exc:
                raise ProviderConnectionError(
                    "Phản hồi từ /api/v3/auth/token không phải JSON hợp lệ."
                ) from exc

            token = _extract_first_key(data, ("accessToken", "access_token"))
            if not token or not isinstance(token, str):
                raise ProviderAuthError("Phản hồi SSI API v3 không chứa `accessToken`.")

            token_type = str(_extract_first_key(data, ("tokenType", "token_type")) or "Bearer").strip()
            expires_at_raw = _to_float(_extract_first_key(data, ("expiresAt", "expires_at")))
            expires_in_raw = _to_float(_extract_first_key(data, ("expiresIn", "expires_in")))

            if expires_at_raw and expires_at_raw > 1_000_000_000_000:
                expires_at = expires_at_raw / 1000.0
            elif expires_at_raw and expires_at_raw > 1_000_000_000:
                expires_at = expires_at_raw
            elif expires_in_raw:
                expires_at = now_epoch + expires_in_raw
            else:
                expires_at = now_epoch + 1800.0

            self._access_token = token.strip()
            self._token_type = token_type or "Bearer"
            self._token_expires_at = expires_at

            self._logger.info(
                "Đã nhận Bearer token từ SSI API v3 thành công (hiệu lực còn ~%d phút).",
                max(0, int((self._token_expires_at - now_epoch) // 60)),
            )
            return self._access_token

    def _respect_rate_limit_headers(self, headers: Any) -> None:
        """Giảm tốc chủ động nếu X-RATELIMIT-REMAINING tiến sát 0."""
        remaining = _to_int(headers.get("X-RATELIMIT-REMAINING"))
        if remaining is None or remaining > 1:
            return

        reset_raw = _to_float(headers.get("X-RATELIMIT-RESET"))
        sleep_sec = 1.0
        if reset_raw is not None:
            now_epoch = time.time()
            if reset_raw > 1_000_000_000_000:
                sleep_sec = max(0.5, min(10.0, (reset_raw / 1000.0) - now_epoch))
            elif reset_raw > 1_000_000_000:
                sleep_sec = max(0.5, min(10.0, reset_raw - now_epoch))
            elif 0 < reset_raw <= 15:
                sleep_sec = reset_raw

        self._logger.warning(
            "X-RATELIMIT-REMAINING=%s -> tạm chờ %.2fs để tuân thủ giới hạn tần suất.",
            remaining,
            sleep_sec,
        )
        time.sleep(sleep_sec)

    def _get_json(
        self,
        endpoint_path: str,
        params: Optional[Dict[str, Any]] = None,
        action_name: Optional[str] = None,
    ) -> Any:
        """Gửi yêu cầu GET tới SSI API v3 kèm Bearer token, rate limit và retry backoff."""
        label = action_name or endpoint_path
        url = f"{self._rest_base_url}{endpoint_path}"
        clean_params = {
            k: v for k, v in (params or {}).items() if v is not None and str(v) != ""
        }
        refreshed_once = False
        last_error: Optional[Exception] = None

        for attempt in range(1, self._max_retries + 1):
            token = self._authenticate(force_refresh=False)
            self._rate_limiter.acquire()

            try:
                resp = self._session.get(
                    url,
                    params=clean_params,
                    headers={"Authorization": f"{self._token_type} {token}"},
                    timeout=self._timeout,
                    verify=self._verify_ssl,
                )
            except requests.RequestException as exc:
                last_error = ProviderConnectionError(
                    f"Lỗi kết nối mạng tại `{label}`: {exc.__class__.__name__}"
                )
                if attempt < self._max_retries:
                    delay = (2 ** (attempt - 1)) + random.uniform(0.1, 0.4)
                    self._logger.warning(
                        "[%s] Lỗi mạng (%s), thử lại %d/%d sau %.2fs.",
                        label,
                        exc.__class__.__name__,
                        attempt,
                        self._max_retries,
                        delay,
                    )
                    time.sleep(delay)
                    continue
                raise last_error from exc

            self._respect_rate_limit_headers(resp.headers)

            if resp.status_code == 401 and not refreshed_once:
                refreshed_once = True
                self._logger.warning("[%s] HTTP 401 -> làm mới token SSI v3.", label)
                self._authenticate(force_refresh=True)
                continue

            if resp.status_code in (401, 403):
                raise ProviderAuthError(
                    f"SSI API v3 từ chối truy cập `{label}` (HTTP {resp.status_code})."
                )

            if resp.status_code == 429 or resp.status_code >= 500:
                last_error = (
                    ProviderRateLimitError(f"SSI API v3 giới hạn tần suất (429) tại `{label}`.")
                    if resp.status_code == 429
                    else ProviderConnectionError(
                        f"SSI API v3 lỗi máy chủ tạm thời (HTTP {resp.status_code}) tại `{label}`."
                    )
                )
                if attempt < self._max_retries:
                    delay = (2 ** (attempt - 1)) + random.uniform(0.2, 0.6)
                    self._logger.warning(
                        "[%s] HTTP %d -> thử lại %d/%d sau %.2fs.",
                        label,
                        resp.status_code,
                        attempt,
                        self._max_retries,
                        delay,
                    )
                    time.sleep(delay)
                    continue
                raise last_error

            if resp.status_code == 400:
                err_detail = self._extract_error_message(resp)
                raise ProviderError(
                    f"Tham số truy vấn không hợp lệ tại `{label}` (HTTP 400): {err_detail}"
                )

            if resp.status_code == 404:
                return []

            if not resp.ok:
                err_detail = self._extract_error_message(resp)
                raise ProviderError(
                    f"Lỗi không mong đợi tại `{label}` (HTTP {resp.status_code}): {err_detail}"
                )

            try:
                return resp.json()
            except ValueError as exc:
                raise ProviderConnectionError(
                    f"Phản hồi tại `{label}` không phải JSON hợp lệ."
                ) from exc

        raise last_error or ProviderError(f"Yêu cầu `{label}` thất bại sau {self._max_retries} lần thử.")

    @staticmethod
    def _extract_error_message(resp: requests.Response) -> str:
        try:
            body = resp.json()
            if isinstance(body, dict):
                msg = _extract_first_key(body, ("message", "error", "detail", "title"))
                if msg:
                    return str(msg)[:240]
        except ValueError:
            pass
        return (resp.text or "")[:240]

    def _paginate_securities_summary(
        self,
        params_base: Dict[str, Any],
        action_name: str,
        max_pages: int = 500,
    ) -> List[Dict[str, Any]]:
        """Tự động phân trang GET /api/v3/data/securitiesSummary."""
        collected: List[Dict[str, Any]] = []

        for page_index in range(1, max_pages + 1):
            req_params = dict(params_base)
            req_params["pageIndex"] = page_index
            req_params["pageSize"] = self._page_size

            payload = self._get_json(
                endpoint_path="/api/v3/data/securitiesSummary",
                params=req_params,
                action_name=f"{action_name}[page={page_index}]",
            )

            if isinstance(payload, list):
                batch = [row for row in payload if isinstance(row, dict)]
                collected.extend(batch)
                if len(batch) < self._page_size:
                    break
                continue

            if not isinstance(payload, dict):
                break

            raw_data = payload.get("data")
            batch = (
                [row for row in raw_data if isinstance(row, dict)]
                if isinstance(raw_data, list)
                else []
            )
            if not batch:
                break

            collected.extend(batch)

            pages_count = _to_int(payload.get("pagesCount"))
            items_count = _to_int(payload.get("itemsCount"))
            if pages_count is not None and page_index >= pages_count:
                break
            if items_count is not None and len(collected) >= items_count:
                break
            if len(batch) < self._page_size:
                break

        return collected

    # --------------------------------------------------------------------------
    # Ánh xạ REST SSI API v3 -> Canonical Schema (Mục 1.3)
    # --------------------------------------------------------------------------

    def _map_index_canonical(
        self,
        summary_row: Optional[Dict[str, Any]],
        index_summary_row: Optional[Dict[str, Any]],
        default_index_code: str,
        missing_counter: Dict[str, int],
    ) -> Dict[str, Any]:
        """Hợp nhất `securitiesSummary(index=...)` và `indexSummary` về `INDEX_CANONICAL_COLUMNS`."""
        s_row = summary_row or {}
        i_row = index_summary_row or {}

        raw_date = _extract_first_key(i_row, ("tradingDate", "TradingDate", "date")) or (
            _extract_first_key(s_row, ("tradingDate", "TradingDate", "date"))
        )
        trading_date = normalize_trading_date(raw_date)
        timestamp_vn = format_timestamp_vn(
            value=trading_date or raw_date,
            tz_name=self._tz_name,
            default_eod_time="15:00:00",
        )

        index_code = _normalize_index_code(
            _extract_first_key(i_row, ("index", "indexCode", "symbol"))
            or _extract_first_key(s_row, ("symbol", "index", "indexCode")),
            default=default_index_code,
        )

        index_value = _to_float(
            _extract_first_key(i_row, ("indexValue", "close"))
            or _extract_first_key(s_row, ("close", "indexValue"))
        )
        index_change = _to_float(
            _extract_first_key(i_row, ("indexChange", "priceChange"))
            or _extract_first_key(s_row, ("priceChange", "indexChange"))
        )
        index_ref = _to_float(
            _extract_first_key(i_row, ("priorIndexValue", "refIndex"))
            or _extract_first_key(s_row, ("refPrice", "priorClose"))
        )
        if index_ref is None and index_value is not None and index_change is not None:
            index_ref = round(index_value - index_change, 4)

        index_change_pct = _to_float(
            _extract_first_key(i_row, ("indexChangePercentage", "priceChangePercentage"))
            or _extract_first_key(s_row, ("priceChangePercentage", "indexChangePercentage"))
        )
        if index_change_pct is None and index_value is not None and index_ref:
            index_change_pct = round(((index_value - index_ref) / index_ref) * 100.0, 4)

        record = ensure_canonical_record(
            {
                "timestamp_vn": timestamp_vn,
                "trading_date": trading_date,
                "session_status": normalize_session_status(
                    _extract_first_key(i_row, ("tradingSession", "session"))
                    or _extract_first_key(s_row, ("tradingSession", "session")),
                    default="EOD",
                ),
                "data_source": self.provider_name,
                "index_code": index_code,
                "index_value": index_value,
                "index_open": _to_float(
                    _extract_first_key(s_row, ("open", "openIndex"))
                    or _extract_first_key(i_row, ("open", "openIndex"))
                ),
                "index_high": _to_float(
                    _extract_first_key(s_row, ("high", "highIndex"))
                    or _extract_first_key(i_row, ("high", "highIndex"))
                ),
                "index_low": _to_float(
                    _extract_first_key(s_row, ("low", "lowIndex"))
                    or _extract_first_key(i_row, ("low", "lowIndex"))
                ),
                "index_ref": index_ref,
                "index_change_pct": index_change_pct,
                "advancers_count": _to_int(
                    _extract_first_key(i_row, ("totalAdvanceStock", "advances", "advancers"))
                ),
                "decliners_count": _to_int(
                    _extract_first_key(i_row, ("totalDeclineStock", "declines", "decliners"))
                ),
                "unchanged_count": _to_int(
                    _extract_first_key(i_row, ("totalNoChangeStock", "noChanges", "unchanged"))
                ),
                "ceiling_count": _to_int(
                    _extract_first_key(i_row, ("totalCeilingStock", "ceilings"))
                ),
                "floor_count": _to_int(
                    _extract_first_key(i_row, ("totalFloorStock", "floors"))
                ),
                "total_matched_vol": _to_int(
                    _extract_first_key(i_row, ("totalMatch", "totalTrade"))
                    or _extract_first_key(s_row, ("totalMatch", "volume"))
                ),
                "total_matched_val": _to_float(
                    _extract_first_key(i_row, ("totalMatchValue", "totalTradeValue"))
                    or _extract_first_key(s_row, ("totalMatchValue", "value"))
                ),
                "total_putthrough_val": _to_float(
                    _extract_first_key(i_row, ("totalDealValue", "putThroughValue"))
                    or _extract_first_key(s_row, ("totalDealValue", "putThroughValue"))
                ),
            },
            INDEX_CANONICAL_COLUMNS,
        )

        for critical_col in (
            "trading_date",
            "index_value",
            "advancers_count",
            "decliners_count",
            "total_matched_val",
        ):
            if record[critical_col] is None:
                missing_counter[critical_col] = missing_counter.get(critical_col, 0) + 1

        return record

    def _map_stock_summary_row(
        self,
        raw: Dict[str, Any],
        default_exchange: str,
        missing_counter: Dict[str, int],
    ) -> Tuple[Dict[str, Any], Dict[str, Any]]:
        """Ánh xạ `data-securitiesSummary` sang `(stock_row, foreign_flow_row)`."""
        raw_date = _extract_first_key(raw, ("tradingDate", "TradingDate", "date"))
        trading_date = normalize_trading_date(raw_date)
        timestamp_vn = format_timestamp_vn(
            value=trading_date or raw_date,
            tz_name=self._tz_name,
            default_eod_time="15:00:00",
        )
        session_status = normalize_session_status(
            _extract_first_key(raw, ("tradingSession", "session")),
            default="EOD",
        )

        symbol = str(_extract_first_key(raw, ("symbol", "Symbol")) or "").strip().upper()
        exchange = str(
            _extract_first_key(raw, ("board", "exchange", "market")) or default_exchange
        ).strip().upper()

        close_price = _to_float(_extract_first_key(raw, ("close", "closePrice", "lastPrice")))
        price_change = _to_float(_extract_first_key(raw, ("priceChange", "change")))
        ref_price = _to_float(_extract_first_key(raw, ("refPrice", "referencePrice")))
        if ref_price is None and close_price is not None and price_change is not None:
            ref_price = round(close_price - price_change, 4)

        matched_vol = _to_int(_extract_first_key(raw, ("totalMatch", "volume", "totalMatchVol")))
        matched_val = _to_float(
            _extract_first_key(raw, ("totalMatchValue", "value", "totalMatchVal"))
        )

        stock_row = ensure_canonical_record(
            {
                "timestamp_vn": timestamp_vn,
                "trading_date": trading_date,
                "session_status": session_status,
                "data_source": self.provider_name,
                "symbol": symbol or None,
                "exchange": exchange or default_exchange,
                "ref_price": ref_price,
                "ceiling_price": _to_float(_extract_first_key(raw, ("ceiling", "ceilingPrice"))),
                "floor_price": _to_float(_extract_first_key(raw, ("floor", "floorPrice"))),
                "open_price": _to_float(_extract_first_key(raw, ("open", "openPrice"))),
                "high_price": _to_float(_extract_first_key(raw, ("high", "highPrice"))),
                "low_price": _to_float(_extract_first_key(raw, ("low", "lowPrice"))),
                "close_price": close_price,
                "matched_vol": matched_vol,
                "matched_val": matched_val,
                "best_bid_price_1": _to_float(
                    _extract_first_key(raw, ("bestBidPrice1", "bidPrice1"))
                ),
                "best_bid_vol_1": _to_int(
                    _extract_first_key(raw, ("bestBidVol1", "bidVol1"))
                ),
                "best_ask_price_1": _to_float(
                    _extract_first_key(raw, ("bestAskPrice1", "askPrice1"))
                ),
                "best_ask_vol_1": _to_int(
                    _extract_first_key(raw, ("bestAskVol1", "askVol1"))
                ),
            },
            STOCK_CANONICAL_COLUMNS,
        )

        foreign_buy_vol = _to_int(
            _extract_first_key(raw, ("totalForeignBuy", "totalBuyForeign", "foreignBuyVol"))
        )
        foreign_sell_vol = _to_int(
            _extract_first_key(raw, ("totalForeignSell", "totalSellForeign", "foreignSellVol"))
        )
        foreign_net_vol = _to_int(
            _extract_first_key(raw, ("netPurchasesForeignVolume", "foreignNetVol"))
        )
        if (
            foreign_net_vol is None
            and foreign_buy_vol is not None
            and foreign_sell_vol is not None
        ):
            foreign_net_vol = foreign_buy_vol - foreign_sell_vol

        foreign_buy_val = _to_float(
            _extract_first_key(
                raw, ("totalForeignBuyValue", "totalBuyForeignValue", "foreignBuyVal")
            )
        )
        foreign_sell_val = _to_float(
            _extract_first_key(
                raw, ("totalForeignSellValue", "totalSellForeignValue", "foreignSellVal")
            )
        )
        foreign_net_val = _to_float(
            _extract_first_key(raw, ("netPurchasesForeignValue", "foreignNetVal"))
        )
        if (
            foreign_net_val is None
            and foreign_buy_val is not None
            and foreign_sell_val is not None
        ):
            foreign_net_val = foreign_buy_val - foreign_sell_val

        foreign_room_remain = _to_int(
            _extract_first_key(raw, ("remainForeignRoom", "currentRoom", "foreignRoomRemain"))
        )

        inflow_advancers_val: Optional[float] = None
        outflow_decliners_val: Optional[float] = None
        if close_price is not None and ref_price is not None and matched_val is not None:
            if close_price > ref_price:
                inflow_advancers_val = matched_val
                outflow_decliners_val = 0.0
            elif close_price < ref_price:
                inflow_advancers_val = 0.0
                outflow_decliners_val = matched_val
            else:
                inflow_advancers_val = 0.0
                outflow_decliners_val = 0.0

        foreign_flow_row = ensure_canonical_record(
            {
                "timestamp_vn": timestamp_vn,
                "trading_date": trading_date,
                "session_status": session_status,
                "data_source": self.provider_name,
                "symbol": symbol or None,
                "foreign_buy_vol": foreign_buy_vol,
                "foreign_sell_vol": foreign_sell_vol,
                "foreign_net_vol": foreign_net_vol,
                "foreign_buy_val": foreign_buy_val,
                "foreign_sell_val": foreign_sell_val,
                "foreign_net_val": foreign_net_val,
                "foreign_room_remain": foreign_room_remain,
                "inflow_advancers_val": inflow_advancers_val,
                "outflow_decliners_val": outflow_decliners_val,
            },
            FOREIGN_FLOW_CANONICAL_COLUMNS,
        )

        for critical_col in ("trading_date", "symbol", "close_price", "matched_val"):
            if stock_row[critical_col] is None:
                missing_counter[critical_col] = missing_counter.get(critical_col, 0) + 1

        return stock_row, foreign_flow_row

    def _log_missing_summary(
        self, context_name: str, total_rows: int, missing_counter: Dict[str, int]
    ) -> None:
        if not missing_counter or total_rows == 0:
            return
        details = ", ".join(
            f"{col}={cnt}/{total_rows}" for col, cnt in sorted(missing_counter.items())
        )
        self._logger.warning(
            "[%s] Phát hiện trường Canonical bị thiếu/None sau ánh xạ (%s).",
            context_name,
            details,
        )

    # --------------------------------------------------------------------------
    # Triển khai các phương thức REST của BaseMarketDataProvider
    # --------------------------------------------------------------------------

    def health_check(self) -> Dict[str, Any]:
        """Kiểm tra xác thực token và kết nối REST SSI API v3."""
        started = time.perf_counter()
        checked_at = format_timestamp_vn(now_vn(self._tz_name), tz_name=self._tz_name)
        try:
            indices = self._get_json(
                endpoint_path="/api/v3/data/indexList",
                params={"board": "HOSE"},
                action_name="health_check.indexList(HOSE)",
            )
            latency_ms = round((time.perf_counter() - started) * 1000.0, 2)
            count = len(indices) if isinstance(indices, list) else 0
            return {
                "provider": self.provider_name,
                "api_version": "v3",
                "status": "ok",
                "checked_at_vn": checked_at,
                "latency_ms": latency_ms,
                "hose_indices_count": count,
                "message": "Xác thực Bearer token & kết nối SSI API v3 thành công.",
            }
        except ProviderError as exc:
            latency_ms = round((time.perf_counter() - started) * 1000.0, 2)
            return {
                "provider": self.provider_name,
                "api_version": "v3",
                "status": "error",
                "checked_at_vn": checked_at,
                "latency_ms": latency_ms,
                "hose_indices_count": 0,
                "message": str(exc),
            }

    def fetch_hose_securities(self) -> List[Dict[str, Any]]:
        """Lấy toàn bộ danh sách chứng khoán sàn HOSE qua GET /api/v3/data/securitiesByBoard."""
        payload = self._get_json(
            endpoint_path="/api/v3/data/securitiesByBoard",
            params={"board": "HOSE"},
            action_name="securitiesByBoard(HOSE)",
        )
        raw_rows = payload if isinstance(payload, list) else []

        seen: Set[str] = set()
        normalized: List[Dict[str, Any]] = []
        retrieved_at = format_timestamp_vn(now_vn(self._tz_name), tz_name=self._tz_name)

        for raw in raw_rows:
            if not isinstance(raw, dict):
                continue
            symbol = str(_extract_first_key(raw, ("symbol", "Symbol")) or "").strip().upper()
            if not symbol or symbol in seen:
                continue
            seen.add(symbol)
            normalized.append(
                {
                    "symbol": symbol,
                    "exchange": str(
                        _extract_first_key(raw, ("board", "exchange")) or "HOSE"
                    ).strip().upper(),
                    "stock_name": _extract_first_key(raw, ("symbolNameVi", "symbolNameEn")),
                    "stock_en_name": _extract_first_key(raw, ("symbolNameEn",)),
                    "icb_code": _extract_first_key(raw, ("icbCode",)),
                    "icb_name": _extract_first_key(raw, ("icbName",)),
                    "cw_underlying": _extract_first_key(raw, ("cwUnderlyingSymbol",)),
                    "listed_share": _to_int(_extract_first_key(raw, ("listedShare",))),
                    "data_source": self.provider_name,
                    "timestamp_vn": retrieved_at,
                }
            )

        normalized.sort(key=lambda item: item["symbol"])
        self._logger.info("Đã lấy %d mã chứng khoán sàn HOSE từ SSI API v3.", len(normalized))
        return normalized

    def fetch_index_summary_for_date(
        self,
        index_code: str,
        trading_date: Optional[date] = None,
    ) -> Optional[Dict[str, Any]]:
        """Lấy độ rộng & dòng tiền ngoại toàn chỉ số cho 1 ngày giao dịch."""
        params: Dict[str, Any] = {"index": index_code.strip().upper()}
        if trading_date is not None:
            params["tradingDate"] = _format_ssi_v3_date(trading_date)

        payload = self._get_json(
            endpoint_path="/api/v3/data/indexSummary",
            params=params,
            action_name=f"indexSummary({params['index']},{params.get('tradingDate', 'latest')})",
        )
        if isinstance(payload, list) and payload and isinstance(payload[0], dict):
            return payload[0]
        if isinstance(payload, dict) and payload:
            return payload
        return None

    def fetch_daily_index(
        self,
        index_code: str,
        start_date: date,
        end_date: date,
        enrich_breadth: bool = True,
    ) -> List[Dict[str, Any]]:
        """Kéo lịch sử chỉ số (VNINDEX) theo chunk <= 30 ngày và ghép độ rộng từ indexSummary."""
        target_index = index_code.strip().upper()
        summary_by_date: Dict[str, Dict[str, Any]] = {}

        for chunk_start, chunk_end in _iter_date_chunks(
            start_date, end_date, max_days=self._chunk_days
        ):
            from_str = _format_ssi_v3_date(chunk_start)
            to_str = _format_ssi_v3_date(chunk_end)
            rows = self._paginate_securities_summary(
                params_base={"index": target_index, "from": from_str, "to": to_str},
                action_name=f"securitiesSummary(index={target_index},{from_str}..{to_str})",
            )
            for row in rows:
                t_date = normalize_trading_date(
                    _extract_first_key(row, ("tradingDate", "TradingDate", "date"))
                )
                if t_date:
                    summary_by_date[t_date] = row

        missing_counter: Dict[str, int] = {}
        results: List[Dict[str, Any]] = []

        for t_date_str in sorted(summary_by_date.keys()):
            s_row = summary_by_date[t_date_str]
            i_row: Optional[Dict[str, Any]] = None
            if enrich_breadth:
                try:
                    i_row = self.fetch_index_summary_for_date(
                        index_code=target_index,
                        trading_date=date.fromisoformat(t_date_str),
                    )
                except ProviderError as exc:
                    self._logger.warning(
                        "Không lấy được indexSummary(%s, %s): %s",
                        target_index,
                        t_date_str,
                        exc,
                    )

            mapped = self._map_index_canonical(
                summary_row=s_row,
                index_summary_row=i_row,
                default_index_code=target_index,
                missing_counter=missing_counter,
            )
            results.append(mapped)

        self._log_missing_summary(
            f"daily_index:{target_index}", len(results), missing_counter
        )
        self._logger.info(
            "Đã kéo %d bản ghi chỉ số %s (%s -> %s, enrich_breadth=%s).",
            len(results),
            target_index,
            start_date.isoformat(),
            end_date.isoformat(),
            enrich_breadth,
        )
        return results

    def fetch_daily_stock_prices(
        self,
        start_date: date,
        end_date: date,
        symbols: Optional[List[str]] = None,
        exchange: str = "HOSE",
    ) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
        """Kéo dữ liệu giá và khối ngoại cuối ngày theo đoạn <= 30 ngày + phân trang."""
        target_exchange = exchange.strip().upper()
        if symbols:
            symbol_targets = [s.strip().upper() for s in symbols if s and s.strip()]
        else:
            hose_list = self.fetch_hose_securities()
            symbol_targets = [
                item["symbol"]
                for item in hose_list
                if item.get("exchange", "HOSE").upper() == target_exchange
            ]

        missing_counter: Dict[str, int] = {}
        stock_dedup: Dict[Tuple[str, str], Dict[str, Any]] = {}
        flow_dedup: Dict[Tuple[str, str], Dict[str, Any]] = {}

        for sym in symbol_targets:
            for chunk_start, chunk_end in _iter_date_chunks(
                start_date, end_date, max_days=self._chunk_days
            ):
                from_str = _format_ssi_v3_date(chunk_start)
                to_str = _format_ssi_v3_date(chunk_end)
                rows = self._paginate_securities_summary(
                    params_base={"symbol": sym, "from": from_str, "to": to_str},
                    action_name=f"securitiesSummary(symbol={sym},{from_str}..{to_str})",
                )
                for raw in rows:
                    stock_row, flow_row = self._map_stock_summary_row(
                        raw=raw,
                        default_exchange=target_exchange,
                        missing_counter=missing_counter,
                    )
                    key = (stock_row["trading_date"] or "", stock_row["symbol"] or sym)
                    stock_dedup[key] = stock_row
                    flow_dedup[key] = flow_row

        stock_results = sorted(
            stock_dedup.values(),
            key=lambda r: (r["trading_date"] or "", r["symbol"] or ""),
        )
        flow_results = sorted(
            flow_dedup.values(),
            key=lambda r: (r["trading_date"] or "", r["symbol"] or ""),
        )
        self._log_missing_summary(
            f"daily_stock_price:{target_exchange}", len(stock_results), missing_counter
        )
        self._logger.info(
            "Đã kéo %d bản ghi cổ phiếu & dòng tiền khối ngoại (%s -> %s).",
            len(stock_results),
            start_date.isoformat(),
            end_date.isoformat(),
        )
        return stock_results, flow_results

    def probe_raw_rest_samples(
        self,
        index_code: str = "VNINDEX",
        sample_symbol: str = "FPT",
        index_lookback_days: int = 7,
        stock_lookback_days: int = 5,
    ) -> Dict[str, Any]:
        """Thăm dò payload JSON thô của các endpoint REST SSI API v3 và đối chiếu Canonical."""
        today_vn = now_vn(self._tz_name).date()
        idx_start = today_vn - timedelta(days=max(1, index_lookback_days))
        stk_start = today_vn - timedelta(days=max(1, stock_lookback_days))

        sec_payload = self._get_json(
            endpoint_path="/api/v3/data/securitiesByBoard",
            params={"board": "HOSE"},
            action_name="probe.securitiesByBoard(HOSE)",
        )
        sec_rows = sec_payload if isinstance(sec_payload, list) else []

        idx_summary_rows = self._paginate_securities_summary(
            params_base={
                "index": index_code.upper(),
                "from": _format_ssi_v3_date(idx_start),
                "to": _format_ssi_v3_date(today_vn),
            },
            action_name=f"probe.securitiesSummary(index={index_code.upper()})",
        )
        latest_idx_summary = idx_summary_rows[-1] if idx_summary_rows else None
        latest_idx_date_str = (
            normalize_trading_date(latest_idx_summary.get("tradingDate"))
            if isinstance(latest_idx_summary, dict)
            else None
        )
        raw_index_breadth = self.fetch_index_summary_for_date(
            index_code=index_code.upper(),
            trading_date=date.fromisoformat(latest_idx_date_str) if latest_idx_date_str else None,
        )

        idx_missing: Dict[str, int] = {}
        idx_canonical = (
            self._map_index_canonical(
                summary_row=latest_idx_summary,
                index_summary_row=raw_index_breadth,
                default_index_code=index_code.upper(),
                missing_counter=idx_missing,
            )
            if (latest_idx_summary or raw_index_breadth)
            else None
        )

        stk_rows = self._paginate_securities_summary(
            params_base={
                "symbol": sample_symbol.upper(),
                "from": _format_ssi_v3_date(stk_start),
                "to": _format_ssi_v3_date(today_vn),
            },
            action_name=f"probe.securitiesSummary(symbol={sample_symbol.upper()})",
        )
        latest_stk_raw = stk_rows[-1] if stk_rows else None
        stk_missing: Dict[str, int] = {}
        stk_canonical: Optional[Dict[str, Any]] = None
        flow_canonical: Optional[Dict[str, Any]] = None
        if latest_stk_raw:
            stk_canonical, flow_canonical = self._map_stock_summary_row(
                latest_stk_raw, "HOSE", stk_missing
            )

        return {
            "probed_at_vn": format_timestamp_vn(now_vn(self._tz_name), tz_name=self._tz_name),
            "securities_by_board": {
                "record_count": len(sec_rows),
                "raw_keys": sorted(sec_rows[0].keys()) if sec_rows else [],
                "raw_sample": _sanitize_payload(sec_rows[0]) if sec_rows else None,
            },
            "daily_index": {
                "query_window": f"{idx_start.isoformat()} -> {today_vn.isoformat()}",
                "record_count": len(idx_summary_rows),
                "securities_summary_keys": (
                    sorted(latest_idx_summary.keys()) if isinstance(latest_idx_summary, dict) else []
                ),
                "securities_summary_raw_sample": _sanitize_payload(latest_idx_summary),
                "index_summary_keys": (
                    sorted(raw_index_breadth.keys()) if isinstance(raw_index_breadth, dict) else []
                ),
                "index_summary_raw_sample": _sanitize_payload(raw_index_breadth),
                "canonical_sample": idx_canonical,
                "missing_critical_fields": idx_missing,
            },
            "daily_stock_price": {
                "symbol": sample_symbol.upper(),
                "query_window": f"{stk_start.isoformat()} -> {today_vn.isoformat()}",
                "record_count": len(stk_rows),
                "raw_keys": sorted(latest_stk_raw.keys()) if isinstance(latest_stk_raw, dict) else [],
                "raw_sample": _sanitize_payload(latest_stk_raw),
                "canonical_stock_sample": stk_canonical,
                "canonical_foreign_flow_sample": flow_canonical,
                "missing_critical_fields": stk_missing,
            },
        }

    # --------------------------------------------------------------------------
    # Ánh xạ & vận hành WebSocket SSI API v3 (wss://stream.ssi.com.vn/ws/v3)
    # --------------------------------------------------------------------------

    def _normalize_ws_message(self, raw_message: Any) -> Dict[str, Any]:
        """
        Phân tích thông điệp WebSocket SSI v3 bám sát tên trường rút gọn trong tài liệu
        `Sub/Unsub Market Data`: indexsummary, trade.index, trade, quote, room, market.
        """
        received_at_vn = format_timestamp_vn(now_vn(self._tz_name), tz_name=self._tz_name)
        parsed = _parse_maybe_json(raw_message)

        event_type = "unknown"
        topic = ""
        payload_dict: Dict[str, Any] = {}

        if isinstance(parsed, dict):
            event_type = str(
                _extract_first_key(parsed, ("event", "type", "eventType", "method")) or "unknown"
            ).strip().lower()
            topic = str(_extract_first_key(parsed, ("topic",)) or "").strip()

            inner = _extract_first_key(parsed, ("data", "payload", "content"))
            inner_parsed = _parse_maybe_json(inner) if inner is not None else None
            if isinstance(inner_parsed, dict):
                payload_dict = inner_parsed
            else:
                payload_dict = parsed

        symbol_or_index = _extract_first_key(
            payload_dict, ("s", "symbol", "index", "indexCode", "b")
        )
        channel_label = topic or (
            f"{event_type}:{symbol_or_index}" if symbol_or_index else event_type
        )

        canonical_record: Optional[Dict[str, Any]] = None
        if payload_dict:
            if event_type == "indexsummary" or topic.lower().startswith("indexsummary.") or (
                "adv" in payload_dict and "dec" in payload_dict
            ):
                canonical_record = self._map_ws_indexsummary(payload_dict, received_at_vn)
            elif event_type == "trade.index" or topic.lower().startswith("trade.index."):
                canonical_record = self._map_ws_trade_index(payload_dict, received_at_vn)
            elif event_type == "room" or topic.lower().startswith("room.") or (
                "tr" in payload_dict and "cr" in payload_dict
            ):
                canonical_record = self._map_ws_room(payload_dict, received_at_vn)
            elif event_type == "quote" or topic.lower().startswith("quote.") or (
                "bids" in payload_dict or "asks" in payload_dict
            ):
                canonical_record = self._map_ws_quote(payload_dict, received_at_vn)
            elif event_type == "trade" or topic.lower().startswith("trade."):
                canonical_record = self._map_ws_trade(payload_dict, received_at_vn)
            elif event_type == "market" or topic.lower().startswith("market."):
                canonical_record = self._map_ws_market(payload_dict, received_at_vn)

        return {
            "channel": channel_label,
            "event_type": event_type,
            "received_at_vn": received_at_vn,
            "data_source": self.provider_name,
            "raw_payload": _sanitize_payload(parsed),
            "canonical_record": canonical_record,
        }

    def _map_ws_indexsummary(self, raw: Dict[str, Any], received_at_vn: str) -> Dict[str, Any]:
        """Ánh xạ `indexsummary` (s, b, ss, t, v, c, cr, adv, dec, nc, ce, fl, tmv, tmq, tvp)."""
        raw_t = _extract_first_key(raw, ("t", "tradingTime", "tradingDate"))
        trading_date = normalize_trading_date(raw_t) or received_at_vn[:10]
        timestamp_vn = format_timestamp_vn(
            value=raw_t or trading_date,
            tz_name=self._tz_name,
            default_eod_time=received_at_vn[11:19],
        )

        index_value = _to_float(_extract_first_key(raw, ("v", "indexValue")))
        index_change = _to_float(_extract_first_key(raw, ("c", "indexChange")))
        index_ref = (
            round(index_value - index_change, 4)
            if index_value is not None and index_change is not None
            else None
        )

        return ensure_canonical_record(
            {
                "timestamp_vn": timestamp_vn,
                "trading_date": trading_date,
                "session_status": normalize_session_status(
                    _extract_first_key(raw, ("ss", "tradingSession")),
                    default="CONTINUOUS",
                ),
                "data_source": self.provider_name,
                "index_code": _normalize_index_code(_extract_first_key(raw, ("s", "indexName"))),
                "index_value": index_value,
                "index_open": None,
                "index_high": None,
                "index_low": None,
                "index_ref": index_ref,
                "index_change_pct": _to_float(_extract_first_key(raw, ("cr", "indexRatioChange"))),
                "advancers_count": _to_int(_extract_first_key(raw, ("adv", "advances"))),
                "decliners_count": _to_int(_extract_first_key(raw, ("dec", "declines"))),
                "unchanged_count": _to_int(_extract_first_key(raw, ("nc", "noChange"))),
                "ceiling_count": _to_int(_extract_first_key(raw, ("ce", "ceilings"))),
                "floor_count": _to_int(_extract_first_key(raw, ("fl", "floors"))),
                "total_matched_vol": _to_int(_extract_first_key(raw, ("tmq", "totalMatchedQty"))),
                "total_matched_val": _to_float(_extract_first_key(raw, ("tmv", "totalMatchedValue"))),
                "total_putthrough_val": _to_float(_extract_first_key(raw, ("tvp", "totalValuePt"))),
            },
            INDEX_CANONICAL_COLUMNS,
        )

    def _map_ws_trade_index(self, raw: Dict[str, Any], received_at_vn: str) -> Dict[str, Any]:
        """Ánh xạ `trade.index` (s, t, p, q, o, h, l, v)."""
        raw_t = _extract_first_key(raw, ("t", "tradingTime"))
        trading_date = normalize_trading_date(raw_t) or received_at_vn[:10]
        timestamp_vn = format_timestamp_vn(
            value=raw_t or trading_date,
            tz_name=self._tz_name,
            default_eod_time=received_at_vn[11:19],
        )

        return ensure_canonical_record(
            {
                "timestamp_vn": timestamp_vn,
                "trading_date": trading_date,
                "session_status": "CONTINUOUS",
                "data_source": self.provider_name,
                "index_code": _normalize_index_code(_extract_first_key(raw, ("s", "symbol"))),
                "index_value": _to_float(_extract_first_key(raw, ("p", "c", "indexValue"))),
                "index_open": _nonzero_float(_extract_first_key(raw, ("o", "open"))),
                "index_high": _nonzero_float(_extract_first_key(raw, ("h", "high"))),
                "index_low": _nonzero_float(_extract_first_key(raw, ("l", "low"))),
                "index_ref": None,
                "index_change_pct": None,
                "advancers_count": None,
                "decliners_count": None,
                "unchanged_count": None,
                "ceiling_count": None,
                "floor_count": None,
                "total_matched_vol": _to_int(_extract_first_key(raw, ("v", "totalVol"))),
                "total_matched_val": None,
                "total_putthrough_val": None,
            },
            INDEX_CANONICAL_COLUMNS,
        )

    def _map_ws_trade(self, raw: Dict[str, Any], received_at_vn: str) -> Dict[str, Any]:
        """Ánh xạ `trade` (s, t, p, q, a, si, o, h, l, v) về `STOCK_CANONICAL_COLUMNS`."""
        raw_t = _extract_first_key(raw, ("t", "tradingTime"))
        trading_date = normalize_trading_date(raw_t) or received_at_vn[:10]
        timestamp_vn = format_timestamp_vn(
            value=raw_t or trading_date,
            tz_name=self._tz_name,
            default_eod_time=received_at_vn[11:19],
        )
        matched_vol = _to_int(_extract_first_key(raw, ("v", "totalVol")))
        avg_price = _nonzero_float(_extract_first_key(raw, ("a", "avgPrice")))
        matched_val = (
            round(avg_price * matched_vol, 2)
            if avg_price is not None and matched_vol is not None
            else None
        )

        return ensure_canonical_record(
            {
                "timestamp_vn": timestamp_vn,
                "trading_date": trading_date,
                "session_status": "CONTINUOUS",
                "data_source": self.provider_name,
                "symbol": str(_extract_first_key(raw, ("s", "symbol")) or "").strip().upper()
                or None,
                "exchange": "HOSE",
                "ref_price": None,
                "ceiling_price": None,
                "floor_price": None,
                "open_price": _nonzero_float(_extract_first_key(raw, ("o", "openPrice"))),
                "high_price": _nonzero_float(_extract_first_key(raw, ("h", "highPrice"))),
                "low_price": _nonzero_float(_extract_first_key(raw, ("l", "lowPrice"))),
                "close_price": _to_float(_extract_first_key(raw, ("p", "price"))),
                "matched_vol": matched_vol,
                "matched_val": matched_val,
                "best_bid_price_1": None,
                "best_bid_vol_1": None,
                "best_ask_price_1": None,
                "best_ask_vol_1": None,
            },
            STOCK_CANONICAL_COLUMNS,
        )

    def _map_ws_quote(self, raw: Dict[str, Any], received_at_vn: str) -> Dict[str, Any]:
        """Ánh xạ `quote` (s, t, bids: [[p,q],...], asks: [[p,q],...]) về `STOCK_CANONICAL_COLUMNS`."""
        raw_t = _extract_first_key(raw, ("t", "tradingTime"))
        trading_date = normalize_trading_date(raw_t) or received_at_vn[:10]
        timestamp_vn = format_timestamp_vn(
            value=raw_t or trading_date,
            tz_name=self._tz_name,
            default_eod_time=received_at_vn[11:19],
        )

        bids = raw.get("bids") if isinstance(raw.get("bids"), list) else []
        asks = raw.get("asks") if isinstance(raw.get("asks"), list) else []
        best_bid_p = _to_float(bids[0][0]) if bids and isinstance(bids[0], list) and len(bids[0]) >= 2 else None
        best_bid_v = _to_int(bids[0][1]) if bids and isinstance(bids[0], list) and len(bids[0]) >= 2 else None
        best_ask_p = _to_float(asks[0][0]) if asks and isinstance(asks[0], list) and len(asks[0]) >= 2 else None
        best_ask_v = _to_int(asks[0][1]) if asks and isinstance(asks[0], list) and len(asks[0]) >= 2 else None

        return ensure_canonical_record(
            {
                "timestamp_vn": timestamp_vn,
                "trading_date": trading_date,
                "session_status": "CONTINUOUS",
                "data_source": self.provider_name,
                "symbol": str(_extract_first_key(raw, ("s", "symbol")) or "").strip().upper()
                or None,
                "exchange": "HOSE",
                "ref_price": None,
                "ceiling_price": None,
                "floor_price": None,
                "open_price": None,
                "high_price": None,
                "low_price": None,
                "close_price": None,
                "matched_vol": None,
                "matched_val": None,
                "best_bid_price_1": best_bid_p,
                "best_bid_vol_1": best_bid_v,
                "best_ask_price_1": best_ask_p,
                "best_ask_vol_1": best_ask_v,
            },
            STOCK_CANONICAL_COLUMNS,
        )

    def _map_ws_room(self, raw: Dict[str, Any], received_at_vn: str) -> Dict[str, Any]:
        """Ánh xạ `room` (s, t, tr, cr, bq, bv, sq, sv) về `FOREIGN_FLOW_CANONICAL_COLUMNS`."""
        raw_t = _extract_first_key(raw, ("t", "tradingtime", "tradingTime"))
        trading_date = normalize_trading_date(raw_t) or received_at_vn[:10]
        timestamp_vn = format_timestamp_vn(
            value=raw_t or trading_date,
            tz_name=self._tz_name,
            default_eod_time=received_at_vn[11:19],
        )

        buy_vol = _to_int(_extract_first_key(raw, ("bq", "buyQuantity")))
        sell_vol = _to_int(_extract_first_key(raw, ("sq", "sellQuantity")))
        net_vol = buy_vol - sell_vol if buy_vol is not None and sell_vol is not None else None
        buy_val = _to_float(_extract_first_key(raw, ("bv", "buyValue")))
        sell_val = _to_float(_extract_first_key(raw, ("sv", "sellValue")))
        net_val = buy_val - sell_val if buy_val is not None and sell_val is not None else None

        return ensure_canonical_record(
            {
                "timestamp_vn": timestamp_vn,
                "trading_date": trading_date,
                "session_status": "CONTINUOUS",
                "data_source": self.provider_name,
                "symbol": str(_extract_first_key(raw, ("s", "symbol")) or "").strip().upper()
                or None,
                "foreign_buy_vol": buy_vol,
                "foreign_sell_vol": sell_vol,
                "foreign_net_vol": net_vol,
                "foreign_buy_val": buy_val,
                "foreign_sell_val": sell_val,
                "foreign_net_val": net_val,
                "foreign_room_remain": _to_int(_extract_first_key(raw, ("cr", "currentRoom"))),
                "inflow_advancers_val": None,
                "outflow_decliners_val": None,
            },
            FOREIGN_FLOW_CANONICAL_COLUMNS,
        )

    def _map_ws_market(self, raw: Dict[str, Any], received_at_vn: str) -> Dict[str, Any]:
        """Ánh xạ `market` (thông tin trần/sàn/tham chiếu đầu ngày hoặc cờ phiên ATO/LO/ATC)."""
        raw_t = _extract_first_key(raw, ("t", "tradingTime", "tradingDate"))
        trading_date = normalize_trading_date(raw_t) or received_at_vn[:10]
        timestamp_vn = format_timestamp_vn(
            value=raw_t or trading_date,
            tz_name=self._tz_name,
            default_eod_time=received_at_vn[11:19],
        )
        if "f" in raw and "s" not in raw:
            return {
                "timestamp_vn": timestamp_vn,
                "trading_date": trading_date,
                "exchange": str(raw.get("b") or "HOSE").strip().upper(),
                "session_status": normalize_session_status(raw.get("f"), default="CONTINUOUS"),
                "raw_flag": raw.get("f"),
                "data_source": self.provider_name,
            }

        return ensure_canonical_record(
            {
                "timestamp_vn": timestamp_vn,
                "trading_date": trading_date,
                "session_status": "CONTINUOUS",
                "data_source": self.provider_name,
                "symbol": str(_extract_first_key(raw, ("s", "symbol")) or "").strip().upper()
                or None,
                "exchange": str(_extract_first_key(raw, ("b", "board")) or "HOSE").strip().upper(),
                "ref_price": _to_float(_extract_first_key(raw, ("ref", "refPrice"))),
                "ceiling_price": _to_float(_extract_first_key(raw, ("ce", "ceilingPrice"))),
                "floor_price": _to_float(_extract_first_key(raw, ("fl", "floorPrice"))),
                "open_price": None,
                "high_price": None,
                "low_price": None,
                "close_price": None,
                "matched_vol": None,
                "matched_val": None,
                "best_bid_price_1": None,
                "best_bid_vol_1": None,
                "best_ask_price_1": None,
                "best_ask_vol_1": None,
            },
            STOCK_CANONICAL_COLUMNS,
        )

    def start_stream(
        self,
        channels: List[str],
        on_message: Callable[[Dict[str, Any]], None],
        on_error: Callable[[Exception], None],
        stop_event: Optional[threading.Event] = None,
    ) -> None:
        """
        Khởi chạy kết nối WebSocket SSI API v3 (`wss://stream.ssi.com.vn/ws/v3`) ở luồng nền.
        - Xác thực qua Header `Authorization: Bearer <token>` (giữ token không nằm trong URL).
        - Tự gửi SUBSCRIBE cho `channel="DATA"` và duy trì heartbeat định kỳ.
        - Dừng sạch qua `stop_event`, tự tái kết nối với exponential backoff.
        """
        clean_topics = [ch.strip() for ch in channels if ch and ch.strip()]
        if not clean_topics:
            raise ValueError("Danh sách topic WebSocket (`channels`) không được rỗng.")

        with self._stream_lock:
            if self._stream_thread and self._stream_thread.is_alive():
                raise ProviderConnectionError(
                    "Luồng SSI WebSocket đang chạy. Vui lòng gọi `stop_stream()` trước."
                )

            self._stop_event = stop_event or threading.Event()
            self._stream_thread = threading.Thread(
                target=self._ws_worker,
                args=(clean_topics, on_message, on_error, self._stop_event),
                name="ssi-v3-websocket",
                daemon=True,
            )
            self._stream_thread.start()

    def _ws_worker(
        self,
        topics: List[str],
        on_message: Callable[[Dict[str, Any]], None],
        on_error: Callable[[Exception], None],
        stop_event: threading.Event,
    ) -> None:
        """Vòng lặp duy trì WebSocket SSI v3, heartbeat và tái kết nối."""
        reconnect_attempt = 0

        while not stop_event.is_set():
            heartbeat_stop = threading.Event()
            self._stream_connected.clear()

            try:
                token = self._authenticate(force_refresh=(reconnect_attempt > 0))
            except ProviderError as exc:
                on_error(exc)
                reconnect_attempt += 1
                backoff = min(60.0, float(2 ** min(reconnect_attempt, 6)))
                stop_event.wait(timeout=backoff)
                continue

            def _heartbeat_loop(ws_conn: websocket.WebSocketApp) -> None:
                while not stop_event.is_set() and not heartbeat_stop.is_set():
                    if heartbeat_stop.wait(timeout=25.0):
                        break
                    if stop_event.is_set():
                        break
                    try:
                        ws_conn.send(json.dumps({"method": "PING", "channel": "HEARTBEAT"}))
                    except Exception:  # noqa: BLE001
                        break

            def _on_open(ws_conn: websocket.WebSocketApp) -> None:
                nonlocal reconnect_attempt
                reconnect_attempt = 0
                self._stream_connected.set()
                sub_payload = {
                    "method": "SUBSCRIBE",
                    "channel": "DATA",
                    "topics": topics,
                }
                ws_conn.send(json.dumps(sub_payload))
                self._logger.info(
                    "SSI WebSocket v3 đã mở kết nối (%s) & gửi SUBSCRIBE | topics=%s",
                    self._ws_url,
                    ", ".join(topics),
                )
                hb_thread = threading.Thread(
                    target=_heartbeat_loop,
                    args=(ws_conn,),
                    name="ssi-v3-heartbeat",
                    daemon=True,
                )
                hb_thread.start()

            def _on_ws_message(ws_conn: websocket.WebSocketApp, raw_msg: str) -> None:
                if stop_event.is_set():
                    return
                parsed = _parse_maybe_json(raw_msg)
                if isinstance(parsed, dict):
                    method_up = str(parsed.get("method", "")).upper()
                    event_lo = str(parsed.get("event", parsed.get("type", ""))).lower()
                    if method_up == "PING" or event_lo == "heartbeat":
                        try:
                            ws_conn.send(json.dumps({"method": "PONG", "channel": "HEARTBEAT"}))
                        except Exception:  # noqa: BLE001
                            pass
                        return
                try:
                    normalized = self._normalize_ws_message(raw_msg)
                    on_message(normalized)
                except Exception as exc:  # noqa: BLE001
                    self._logger.error(
                        "Lỗi chuẩn hóa thông điệp WebSocket SSI v3: %s",
                        exc.__class__.__name__,
                    )
                    on_error(ProviderError(f"Lỗi xử lý thông điệp WebSocket SSI v3: {exc}"))

            def _on_ws_error(_ws_conn: websocket.WebSocketApp, err: Any) -> None:
                exc = (
                    err
                    if isinstance(err, Exception)
                    else ProviderConnectionError(f"Lỗi WebSocket SSI v3: {err}")
                )
                self._logger.error("SSI WebSocket v3 báo lỗi: %s", exc)
                on_error(exc)

            def _on_ws_close(
                _ws_conn: websocket.WebSocketApp,
                close_status_code: Any,
                close_msg: Any,
            ) -> None:
                heartbeat_stop.set()
                self._stream_connected.clear()
                if stop_event.is_set():
                    self._logger.info("SSI WebSocket v3 đã đóng kết nối theo yêu cầu dừng.")
                else:
                    self._logger.warning(
                        "SSI WebSocket v3 bị ngắt kết nối (code=%s, reason=%s).",
                        close_status_code,
                        close_msg,
                    )

            ws_app = websocket.WebSocketApp(
                self._ws_url,
                header=[f"Authorization: {self._token_type} {token}"],
                on_open=_on_open,
                on_message=_on_ws_message,
                on_error=_on_ws_error,
                on_close=_on_ws_close,
            )

            with self._stream_lock:
                self._ws_app = ws_app

            try:
                ssl_opt = None if self._verify_ssl else {"cert_reqs": 0}
                ws_app.run_forever(ping_interval=0, sslopt=ssl_opt)
            except Exception as exc:  # noqa: BLE001
                self._logger.error("Ngoại lệ khi chạy SSI WebSocket v3: %s", exc)
                on_error(ProviderConnectionError(f"Mất kết nối WebSocket SSI v3: {exc}"))
            finally:
                heartbeat_stop.set()
                with self._stream_lock:
                    if self._ws_app is ws_app:
                        self._ws_app = None

            if stop_event.is_set():
                break

            reconnect_attempt += 1
            backoff_seconds = min(60.0, float(2 ** min(reconnect_attempt, 6))) + random.uniform(
                0.2, 0.8
            )
            self._logger.warning(
                "Tái kết nối SSI WebSocket v3 lần %d sau %.1f giây...",
                reconnect_attempt,
                backoff_seconds,
            )
            stop_event.wait(timeout=backoff_seconds)

    def stop_stream(self) -> None:
        """Dừng sạch kết nối WebSocket SSI v3 và giải phóng luồng nền."""
        with self._stream_lock:
            stop_ev = self._stop_event
            ws_app = self._ws_app
            thread = self._stream_thread

        if stop_ev is not None:
            stop_ev.set()

        if ws_app is not None:
            try:
                ws_app.close()
            except Exception as exc:  # noqa: BLE001
                self._logger.debug("Bỏ qua ngoại lệ nhẹ khi đóng WebSocket: %s", exc)

        if thread is not None and thread.is_alive() and thread is not threading.current_thread():
            thread.join(timeout=5.0)

        with self._stream_lock:
            self._ws_app = None
            self._stream_thread = None
            self._stream_connected.clear()