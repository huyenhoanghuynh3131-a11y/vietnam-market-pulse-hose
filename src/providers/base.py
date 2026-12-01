"""
Giao diện trừu tượng, ngoại lệ chuẩn, bộ giới hạn tần suất (RateLimiter)
và hàm tiện ích chuẩn hóa dữ liệu Canonical Schema cho tầng Provider.

Phạm vi Phần 2:
- Tách biệt hoàn toàn các tầng sau (SQLite, Finance, Analytics, Streamlit) khỏi
  cấu trúc riêng của từng API (SSI FastConnect Data hoặc VPBankS NEO API).
- Chuẩn hóa múi giờ Asia/Ho_Chi_Minh (UTC+7) và bộ cột Canonical Schema (Mục 1.3).
- Chế độ chỉ đọc (Read-Only), tuyệt đối không có chức năng đặt lệnh giao dịch.
"""

from __future__ import annotations

import threading
import time
from abc import ABC, abstractmethod
from datetime import date, datetime
from typing import Any, Callable, Dict, List, Optional, Tuple, Union

from src.config import get_timezone

# ==============================================================================
# 1. HỆ THỐNG NGOẠI LỆ CHUẨN CHO TẦNG PROVIDER
# ==============================================================================


class ProviderError(Exception):
    """Ngoại lệ gốc cho mọi lỗi phát sinh từ tầng kết nối API dữ liệu thị trường."""


class ProviderAuthError(ProviderError):
    """Lỗi xác thực (thiếu khóa, sai thông tin, hết hạn token JWT hoặc IP chưa duyệt)."""


class ProviderRateLimitError(ProviderError):
    """Lỗi vượt ngưỡng giới hạn tần suất gọi API (HTTP 429 hoặc throttling)."""


class ProviderConnectionError(ProviderError):
    """Lỗi mạng, timeout, mất kết nối WebSocket/Streaming hoặc lỗi máy chủ 5xx."""


class ProviderNotImplementedError(ProviderError):
    """Đánh dấu phương thức chưa triển khai do chờ tài liệu/cấp quyền API chính thức."""


# ==============================================================================
# 2. HẰNG SỐ LƯỢC ĐỒ DỮ LIỆU CHUẨN HÓA NỘI BỘ (CANONICAL SCHEMA - MỤC 1.3)
# ==============================================================================

VALID_SESSION_STATUSES: Tuple[str, ...] = (
    "ATO",
    "CONTINUOUS",
    "ATC",
    "CLOSED",
    "EOD",
)

VALID_DATA_SOURCES: Tuple[str, ...] = ("ssi", "neo")

INDEX_CANONICAL_COLUMNS: Tuple[str, ...] = (
    "timestamp_vn",
    "trading_date",
    "session_status",
    "data_source",
    "index_code",
    "index_value",
    "index_open",
    "index_high",
    "index_low",
    "index_ref",
    "index_change_pct",
    "advancers_count",
    "decliners_count",
    "unchanged_count",
    "ceiling_count",
    "floor_count",
    "total_matched_vol",
    "total_matched_val",
    "total_putthrough_val",
)

STOCK_CANONICAL_COLUMNS: Tuple[str, ...] = (
    "timestamp_vn",
    "trading_date",
    "session_status",
    "data_source",
    "symbol",
    "exchange",
    "ref_price",
    "ceiling_price",
    "floor_price",
    "open_price",
    "high_price",
    "low_price",
    "close_price",
    "matched_vol",
    "matched_val",
    "best_bid_price_1",
    "best_bid_vol_1",
    "best_ask_price_1",
    "best_ask_vol_1",
)

FOREIGN_FLOW_CANONICAL_COLUMNS: Tuple[str, ...] = (
    "timestamp_vn",
    "trading_date",
    "session_status",
    "data_source",
    "symbol",
    "foreign_buy_vol",
    "foreign_sell_vol",
    "foreign_net_vol",
    "foreign_buy_val",
    "foreign_sell_val",
    "foreign_net_val",
    "foreign_room_remain",
    "inflow_advancers_val",
    "outflow_decliners_val",
)


# ==============================================================================
# 3. BỘ GIỚI HẠN TẦN SUẤT AN TOÀN ĐA LUỒNG (THREAD-SAFE RATE LIMITER)
# ==============================================================================


class RateLimiter:
    """
    Kiểm soát tần suất gọi REST API an toàn đa luồng bằng khoảng cách tối thiểu
    giữa hai yêu cầu liên tiếp (1.0 / requests_per_second).
    """

    def __init__(self, requests_per_second: float) -> None:
        if requests_per_second <= 0:
            raise ValueError(
                f"requests_per_second phải lớn hơn 0, nhận được: {requests_per_second}"
            )
        self._requests_per_second: float = float(requests_per_second)
        self._min_interval: float = 1.0 / self._requests_per_second
        self._lock = threading.Lock()
        self._next_allowed_at: float = 0.0

    @property
    def requests_per_second(self) -> float:
        return self._requests_per_second

    def acquire(self) -> float:
        """
        Chờ đến lượt gửi yêu cầu hợp lệ tiếp theo.
        Trả về số giây thực tế đã chờ (0.0 nếu không phải chờ).
        """
        with self._lock:
            now = time.monotonic()
            wait_seconds = max(0.0, self._next_allowed_at - now)
            if wait_seconds > 0:
                time.sleep(wait_seconds)
                now = time.monotonic()
            self._next_allowed_at = now + self._min_interval
            return wait_seconds


# ==============================================================================
# 4. HÀM TIỆN ÍCH CHUẨN HÓA THỜI GIAN (UTC+7), NGÀY GIAO DỊCH & CỘT CHUẨN
# ==============================================================================


def now_vn(tz_name: str = "Asia/Ho_Chi_Minh") -> datetime:
    """Trả về thời điểm hiện tại gắn múi giờ Asia/Ho_Chi_Minh (UTC+7)."""
    return datetime.now(tz=get_timezone(tz_name))


def normalize_trading_date(raw_value: Any) -> Optional[str]:
    """
    Chuẩn hóa nhiều định dạng ngày (date, datetime, dd/MM/yyyy, yyyy-MM-dd,
    yyyy/MM/dd, yyyyMMdd) về chuỗi chuẩn YYYY-MM-DD.
    """
    if raw_value is None:
        return None
    if isinstance(raw_value, datetime):
        return raw_value.date().isoformat()
    if isinstance(raw_value, date):
        return raw_value.isoformat()

    text = str(raw_value).strip()
    if not text:
        return None

    if "T" in text:
        text = text.split("T", 1)[0].strip()
    elif " " in text:
        text = text.split(" ", 1)[0].strip()

    formats = ("%Y-%m-%d", "%d/%m/%Y", "%Y/%m/%d", "%d-%m-%Y", "%Y%m%d")
    for fmt in formats:
        try:
            return datetime.strptime(text, fmt).date().isoformat()
        except ValueError:
            continue

    return None


def format_timestamp_vn(
    value: Optional[Union[datetime, date, str]] = None,
    time_str: Optional[str] = None,
    tz_name: str = "Asia/Ho_Chi_Minh",
    default_eod_time: str = "15:00:00",
) -> str:
    """
    Chuẩn hóa mốc thời gian về chuỗi ISO-8601 theo múi giờ Asia/Ho_Chi_Minh
    dạng `YYYY-MM-DDTHH:MM:SS+07:00`.

    Lưu ý Python 3.11+: Chuỗi chỉ chứa ngày (vd: "2026-11-25") được tách riêng
    để ghép cùng `time_str` hoặc `default_eod_time` ("15:00:00") thay vì 00:00:00.
    """
    tz = get_timezone(tz_name)

    if value is None:
        return now_vn(tz_name).isoformat(timespec="seconds")

    if isinstance(value, datetime):
        dt = value.replace(tzinfo=tz) if value.tzinfo is None else value.astimezone(tz)
        return dt.isoformat(timespec="seconds")

    if isinstance(value, date):
        hhmmss = _normalize_hhmmss(time_str) or default_eod_time
        dt = datetime.strptime(f"{value.isoformat()} {hhmmss}", "%Y-%m-%d %H:%M:%S")
        return dt.replace(tzinfo=tz).isoformat(timespec="seconds")

    raw_text = str(value).strip()
    if not raw_text:
        return now_vn(tz_name).isoformat(timespec="seconds")

    # Chỉ dùng datetime.fromisoformat khi chuỗi thực sự chứa thành phần giờ (có 'T' hoặc ':')
    if ("T" in raw_text or ":" in raw_text) and len(raw_text) >= 13:
        try:
            iso_candidate = raw_text.replace("Z", "+00:00").replace("/", "-")
            parsed = datetime.fromisoformat(iso_candidate)
            if parsed.tzinfo is None:
                parsed = parsed.replace(tzinfo=tz)
            else:
                parsed = parsed.astimezone(tz)
            return parsed.isoformat(timespec="seconds")
        except ValueError:
            pass

    # Tách ngày và giờ (hỗ trợ cả "2026/11/27 14:30:55" và chuỗi chỉ có ngày "2026-11-25")
    date_part = normalize_trading_date(raw_text)
    if date_part is not None:
        extracted_time = time_str
        if not extracted_time and " " in raw_text:
            extracted_time = raw_text.split(" ", 1)[1].strip()
        hhmmss = _normalize_hhmmss(extracted_time) or default_eod_time
        dt = datetime.strptime(f"{date_part} {hhmmss}", "%Y-%m-%d %H:%M:%S")
        return dt.replace(tzinfo=tz).isoformat(timespec="seconds")

    # Trường hợp chỉ truyền chuỗi giờ (ví dụ "10:15:30") -> gắn ngày hiện tại giờ VN
    only_time = _normalize_hhmmss(raw_text)
    if only_time is not None:
        today_str = now_vn(tz_name).date().isoformat()
        dt = datetime.strptime(f"{today_str} {only_time}", "%Y-%m-%d %H:%M:%S")
        return dt.replace(tzinfo=tz).isoformat(timespec="seconds")

    return now_vn(tz_name).isoformat(timespec="seconds")


def _normalize_hhmmss(raw_time: Optional[str]) -> Optional[str]:
    """Chuẩn hóa chuỗi giờ về dạng HH:MM:SS (hỗ trợ HH:MM:SS, HH:MM, HHMMSS)."""
    if raw_time is None:
        return None
    text = str(raw_time).strip()
    if not text:
        return None

    if "." in text:
        text = text.split(".", 1)[0].strip()

    for fmt in ("%H:%M:%S", "%H:%M", "%H%M%S"):
        try:
            return datetime.strptime(text, fmt).strftime("%H:%M:%S")
        except ValueError:
            continue
    return None


def normalize_session_status(raw_status: Any, default: str = "EOD") -> str:
    """
    Ánh xạ mã trạng thái phiên từ các nguồn API khác nhau về tập chuẩn:
    {ATO, CONTINUOUS, ATC, CLOSED, EOD}.
    """
    fallback = default if default in VALID_SESSION_STATUSES else "EOD"
    if raw_status is None:
        return fallback

    code = str(raw_status).strip().upper()
    if not code:
        return fallback

    if code in VALID_SESSION_STATUSES:
        return code

    mapping = {
        "O": "ATO",
        "OPEN": "ATO",
        "PREOPEN": "ATO",
        "LO": "CONTINUOUS",
        "CONT": "CONTINUOUS",
        "INTERMISSION": "CLOSED",
        "BREAK": "CLOSED",
        "LUNCH": "CLOSED",
        "C": "CONTINUOUS",
        "CLOSE": "ATC",
        "K": "CLOSED",
        "PT": "CLOSED",
        "END": "CLOSED",
        "E": "EOD",
    }
    return mapping.get(code, fallback)


def ensure_canonical_record(
    record: Dict[str, Any],
    columns: Tuple[str, ...],
) -> Dict[str, Any]:
    """
    Đảm bảo bản ghi trả ra có đầy đủ và đúng thứ tự các cột Canonical Schema.
    Các cột chưa có giá trị được gán None tường minh.
    """
    return {col: record.get(col, None) for col in columns}


# ==============================================================================
# 5. LỚP TRỪU TƯỢNG CHUẨN CHO MỌI NGUỒN DỮ LIỆU THỊ TRƯỜNG
# ==============================================================================


class BaseMarketDataProvider(ABC):
    """
    Giao diện chuẩn chung cho tầng Thu thập & Adapter nguồn dữ liệu thị trường.
    Mọi provider (SSI FastConnect Data, VPBankS NEO API) bắt buộc cài đặt đầy đủ
    các phương thức dưới đây ở chế độ chỉ đọc (Read-Only).
    """

    @property
    @abstractmethod
    def provider_name(self) -> str:
        """Tên định danh nguồn dữ liệu chuẩn ('ssi' hoặc 'neo')."""

    @abstractmethod
    def health_check(self) -> Dict[str, Any]:
        """Kiểm tra khả năng xác thực và kết nối cơ bản tới API nguồn."""

    @abstractmethod
    def fetch_hose_securities(self) -> List[Dict[str, Any]]:
        """Lấy danh sách toàn bộ mã chứng khoán niêm yết trên sàn HOSE."""

    @abstractmethod
    def fetch_daily_index(
        self,
        index_code: str,
        start_date: date,
        end_date: date,
    ) -> List[Dict[str, Any]]:
        """Lấy dữ liệu chỉ số cuối ngày (vd: VNINDEX) theo `INDEX_CANONICAL_COLUMNS`."""

    @abstractmethod
    def fetch_daily_stock_prices(
        self,
        start_date: date,
        end_date: date,
        symbols: Optional[List[str]] = None,
        exchange: str = "HOSE",
    ) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
        """Lấy dữ liệu giá và khối ngoại cuối ngày theo Canonical Schema."""

    @abstractmethod
    def start_stream(
        self,
        channels: List[str],
        on_message: Callable[[Dict[str, Any]], None],
        on_error: Callable[[Exception], None],
        stop_event: Optional[threading.Event] = None,
    ) -> None:
        """Khởi chạy luồng dữ liệu thời gian thực (WebSocket/Streaming) ở luồng nền."""

    @abstractmethod
    def stop_stream(self) -> None:
        """Dừng sạch luồng dữ liệu thời gian thực và giải phóng kết nối."""