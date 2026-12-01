"""
Tầng làm sạch, chuẩn hóa và kiểm soát chất lượng dữ liệu (Pure Functions).

Thiết kế thuần hàm (không gọi mạng, không phụ thuộc SQLite) giúp dễ dàng kiểm thử
tự động bằng Pytest ở Phần 6 và bảo đảm tính tái lập hoàn toàn.

Quy tắc kiểm soát chất lượng:
- Mọi mốc thời gian đều chuẩn hóa về `Asia/Ho_Chi_Minh (UTC+7)` ISO-8601.
- Phân biệt rõ NULL hợp lệ theo kênh (vd: ceiling/floor/bid-ask ở REST lịch sử,
  open/high/low ở `indexsummary` WebSocket) với dữ liệu lỗi (giá/KL âm, high < low,
  thiếu khóa chính hoặc giá trị cốt lõi).
- Ghi nhận đầy đủ số lượng bản ghi nhận, hợp lệ, loại bỏ, lý do loại bỏ và trùng lặp
  thông qua `CleaningReport`.
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Sequence, Set, Tuple

from src.providers.base import (
    FOREIGN_FLOW_CANONICAL_COLUMNS,
    INDEX_CANONICAL_COLUMNS,
    STOCK_CANONICAL_COLUMNS,
    ensure_canonical_record,
    format_timestamp_vn,
    normalize_session_status,
    normalize_trading_date as _base_normalize_trading_date,
    now_vn,
)

# ==============================================================================
# 1. HẰNG SỐ PHÂN LOẠI CỔ PHIẾU HOSE & RỔ 30 MÃ TRỤ ĐẠI DIỆN (VN30)
# ==============================================================================

# 30 mã cổ phiếu vốn hóa & thanh khoản đại diện sàn HOSE (đối chiếu giao với
# danh sách niêm yết hiện hành khi chạy; ghi chú giới hạn survivorship bias trong báo cáo).
DEFAULT_CORE_30_SYMBOLS: Tuple[str, ...] = (
    "ACB",
    "BCM",
    "BID",
    "BVH",
    "CTG",
    "FPT",
    "GAS",
    "GVR",
    "HDB",
    "HPG",
    "LPB",
    "MBB",
    "MSN",
    "MWG",
    "PLX",
    "SAB",
    "SHB",
    "SSB",
    "SSI",
    "STB",
    "TCB",
    "TPB",
    "VCB",
    "VHM",
    "VIB",
    "VIC",
    "VJC",
    "VNM",
    "VPB",
    "VRE",
)

# Top 10 mã thanh khoản đầu bảng mặc định cho luồng ghi WebSocket 5–10 phiên
DEFAULT_STREAM_TOP10_SYMBOLS: Tuple[str, ...] = (
    "FPT",
    "VCB",
    "HPG",
    "VHM",
    "TCB",
    "MBB",
    "MWG",
    "SSI",
    "VNM",
    "ACB",
)

NON_COMMON_NAME_KEYWORDS: Tuple[str, ...] = (
    "ETF",
    "QUỸ",
    "QUY ",
    "FUND",
    "CHỨNG QUYỀN",
    "CHUNG QUYEN",
    "COVERED WARRANT",
    "WARRANT",
    "TRÁI PHIẾU",
    "TRAI PHIEU",
    "BOND",
)


# ==============================================================================
# 2. BÁO CÁO CHẤT LƯỢNG LÀM SẠCH (CLEANING REPORT)
# ==============================================================================


@dataclass
class CleaningReport:
    """Thống kê minh bạch kết quả kiểm soát chất lượng một lô dữ liệu."""

    received: int = 0
    valid: int = 0
    dropped: int = 0
    duplicates_removed: int = 0
    drop_reasons: Dict[str, int] = field(default_factory=dict)

    def add_drop(self, reason: str) -> None:
        self.dropped += 1
        self.drop_reasons[reason] = self.drop_reasons.get(reason, 0) + 1

    def merge(self, other: "CleaningReport") -> None:
        self.received += other.received
        self.valid += other.valid
        self.dropped += other.dropped
        self.duplicates_removed += other.duplicates_removed
        for reason, count in other.drop_reasons.items():
            self.drop_reasons[reason] = self.drop_reasons.get(reason, 0) + count

    def to_dict(self) -> Dict[str, Any]:
        return {
            "received": self.received,
            "valid": self.valid,
            "dropped": self.dropped,
            "duplicates_removed": self.duplicates_removed,
            "drop_reasons": dict(sorted(self.drop_reasons.items())),
        }


# ==============================================================================
# 3. HÀM CHUẨN HÓA THỜI GIAN (UTC+7) & KIỂU SỐ AN TOÀN
# ==============================================================================


def normalize_trading_date(value: Any) -> str:
    """
    Chuẩn hóa ngày giao dịch về chuỗi `YYYY-MM-DD`.
    Trả về chuỗi rỗng `""` nếu giá trị không thể phân tích thành ngày hợp lệ.
    """
    parsed = _base_normalize_trading_date(value)
    return parsed if parsed is not None else ""


def normalize_timestamp_vn(
    value: Any,
    time_str: Optional[str] = None,
    default_eod_time: str = "15:00:00",
    tz_name: str = "Asia/Ho_Chi_Minh",
) -> str:
    """
    Chuẩn hóa mọi mốc thời gian về ISO-8601 theo múi giờ `Asia/Ho_Chi_Minh (UTC+7)`
    dạng `YYYY-MM-DDTHH:MM:SS+07:00`.
    """
    return format_timestamp_vn(
        value=value,
        time_str=time_str,
        tz_name=tz_name,
        default_eod_time=default_eod_time,
    )


def _safe_float(value: Any) -> Optional[float]:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return float(value)
    text = str(value).strip().replace(",", "")
    if not text or text.lower() in {"none", "null", "nan", "na", "n/a", "-", "--"}:
        return None
    try:
        return float(text)
    except ValueError:
        return None


def _safe_int(value: Any) -> Optional[int]:
    parsed = _safe_float(value)
    if parsed is None:
        return None
    return int(round(parsed))


def _normalize_data_source(raw: Any, default: str = "ssi") -> str:
    val = str(raw or default).strip().lower()
    return val if val in {"ssi", "neo"} else default


def _clean_text(value: Any) -> Optional[str]:
    if value is None:
        return None
    text = str(value).strip()
    return text if text else None


# ==============================================================================
# 4. PHÂN LOẠI DANH MỤC CHỨNG KHOÁN HOSE (CỔ PHIẾU THƯỜNG & CORE 30)
# ==============================================================================


def classify_hose_securities(
    raw_securities: Sequence[Dict[str, Any]],
    core_30_symbols: Optional[Set[str]] = None,
) -> Tuple[List[Dict[str, Any]], CleaningReport]:
    """
    Làm sạch danh sách chứng khoán HOSE và gắn cờ:
    - `is_common_stock = 1`: mã 3 chữ cái thuần ASCII (`len==3`, `isalpha`),
      không có `cw_underlying`, tên không thuộc ETF/Quỹ/Chứng quyền/Trái phiếu.
      Nếu đa số mã trong danh sách có `icb_code`, ưu tiên dùng `icb_code` để loại
      trừ các mã không thuộc cổ phiếu phổ thông.
    - `is_core_30 = 1`: giao giữa cổ phiếu thường HOSE và tập `core_30_symbols`.
    """
    report = CleaningReport(received=len(raw_securities))
    core_set = {
        s.strip().upper()
        for s in (core_30_symbols if core_30_symbols is not None else DEFAULT_CORE_30_SYMBOLS)
        if s and s.strip()
    }
    now_ts = normalize_timestamp_vn(now_vn())

    # Đánh giá tỷ lệ có icb_code trên nhóm mã 3 ký tự để áp dụng quy tắc ưu tiên an toàn
    three_char_rows = [
        r
        for r in raw_securities
        if isinstance(r, dict)
        and len(str(r.get("symbol") or "").strip()) == 3
        and str(r.get("symbol") or "").strip().isascii()
        and str(r.get("symbol") or "").strip().isalpha()
    ]
    with_icb_count = sum(1 for r in three_char_rows if _clean_text(r.get("icb_code")))
    enforce_icb_priority = bool(
        three_char_rows and (with_icb_count / len(three_char_rows)) >= 0.70
    )

    dedup_map: Dict[str, Dict[str, Any]] = {}

    for raw in raw_securities:
        if not isinstance(raw, dict):
            report.add_drop("invalid_row_type")
            continue

        symbol = str(raw.get("symbol") or "").strip().upper()
        if not symbol:
            report.add_drop("missing_symbol")
            continue

        exchange = str(raw.get("exchange") or "HOSE").strip().upper()
        stock_name = _clean_text(raw.get("stock_name"))
        stock_en_name = _clean_text(raw.get("stock_en_name"))
        icb_code = _clean_text(raw.get("icb_code"))
        icb_name = _clean_text(raw.get("icb_name"))
        cw_underlying = _clean_text(raw.get("cw_underlying"))
        listed_share = _safe_int(raw.get("listed_share"))
        if listed_share is not None and listed_share < 0:
            listed_share = None

        combined_name = f"{stock_name or ''} {stock_en_name or ''} {icb_name or ''}".upper()
        has_non_common_keyword = any(kw in combined_name for kw in NON_COMMON_NAME_KEYWORDS)

        is_structural_common = (
            exchange == "HOSE"
            and len(symbol) == 3
            and symbol.isascii()
            and symbol.isalpha()
            and cw_underlying is None
            and not has_non_common_keyword
        )
        if is_structural_common and enforce_icb_priority and icb_code is None:
            is_common = 0
        else:
            is_common = 1 if is_structural_common else 0

        is_core_30 = 1 if (is_common == 1 and symbol in core_set) else 0
        updated_at = (
            normalize_timestamp_vn(raw.get("timestamp_vn"))
            if raw.get("timestamp_vn")
            else now_ts
        )

        record = {
            "symbol": symbol,
            "exchange": exchange,
            "stock_name": stock_name,
            "stock_en_name": stock_en_name,
            "icb_code": icb_code,
            "icb_name": icb_name,
            "cw_underlying": cw_underlying,
            "listed_share": listed_share,
            "is_common_stock": is_common,
            "is_core_30": is_core_30,
            "data_source": _normalize_data_source(raw.get("data_source")),
            "updated_at_vn": updated_at,
        }

        if symbol in dedup_map:
            report.duplicates_removed += 1
        dedup_map[symbol] = record

    cleaned = [dedup_map[k] for k in sorted(dedup_map.keys())]
    report.valid = len(cleaned)
    return cleaned, report


# ==============================================================================
# 5. LÀM SẠCH 3 BẢNG LỊCH SỬ NGÀY (INDEX, STOCK, FOREIGN FLOW)
# ==============================================================================


def clean_index_records(
    raw_rows: Sequence[Dict[str, Any]],
) -> Tuple[List[Dict[str, Any]], CleaningReport]:
    """
    Làm sạch bản ghi chỉ số ngày (`index_daily`) theo `INDEX_CANONICAL_COLUMNS`.
    - Bắt buộc: `index_code`, `trading_date`, `index_value > 0`.
    - Kiểm tra hợp lý: `index_high >= index_low` (khi cả hai khác None),
      không âm cho giá, độ rộng và thanh khoản.
    - Khử trùng lặp theo `(index_code, trading_date, data_source)` giữ bản ghi mới nhất.
    """
    report = CleaningReport(received=len(raw_rows))
    dedup_map: Dict[Tuple[str, str, str], Dict[str, Any]] = {}

    for raw in raw_rows:
        if not isinstance(raw, dict):
            report.add_drop("invalid_row_type")
            continue

        index_code = str(raw.get("index_code") or "").strip().upper()
        if not index_code:
            report.add_drop("missing_index_code")
            continue

        trading_date = normalize_trading_date(raw.get("trading_date"))
        if not trading_date:
            report.add_drop("invalid_trading_date")
            continue

        index_value = _safe_float(raw.get("index_value"))
        if index_value is None or index_value <= 0:
            report.add_drop("invalid_index_value")
            continue

        index_open = _safe_float(raw.get("index_open"))
        index_high = _safe_float(raw.get("index_high"))
        index_low = _safe_float(raw.get("index_low"))
        index_ref = _safe_float(raw.get("index_ref"))
        index_change_pct = _safe_float(raw.get("index_change_pct"))

        if any(
            v is not None and v < 0
            for v in (index_open, index_high, index_low, index_ref)
        ):
            report.add_drop("negative_index_price")
            continue

        if index_high is not None and index_low is not None and index_high < index_low:
            report.add_drop("high_lt_low")
            continue

        advancers = _safe_int(raw.get("advancers_count"))
        decliners = _safe_int(raw.get("decliners_count"))
        unchanged = _safe_int(raw.get("unchanged_count"))
        ceiling = _safe_int(raw.get("ceiling_count"))
        floor = _safe_int(raw.get("floor_count"))
        total_vol = _safe_int(raw.get("total_matched_vol"))
        total_val = _safe_float(raw.get("total_matched_val"))
        total_pt_val = _safe_float(raw.get("total_putthrough_val"))

        if any(
            v is not None and v < 0
            for v in (
                advancers,
                decliners,
                unchanged,
                ceiling,
                floor,
                total_vol,
                total_val,
                total_pt_val,
            )
        ):
            report.add_drop("negative_breadth_or_liquidity")
            continue

        if index_change_pct is None and index_ref and index_ref > 0:
            index_change_pct = round(((index_value - index_ref) / index_ref) * 100.0, 4)

        data_source = _normalize_data_source(raw.get("data_source"))
        timestamp_vn = normalize_timestamp_vn(
            raw.get("timestamp_vn") or trading_date,
            default_eod_time="15:00:00",
        )
        session_status = normalize_session_status(raw.get("session_status"), default="EOD")

        cleaned_row = ensure_canonical_record(
            {
                "timestamp_vn": timestamp_vn,
                "trading_date": trading_date,
                "session_status": session_status,
                "data_source": data_source,
                "index_code": index_code,
                "index_value": index_value,
                "index_open": index_open,
                "index_high": index_high,
                "index_low": index_low,
                "index_ref": index_ref,
                "index_change_pct": index_change_pct,
                "advancers_count": advancers,
                "decliners_count": decliners,
                "unchanged_count": unchanged,
                "ceiling_count": ceiling,
                "floor_count": floor,
                "total_matched_vol": total_vol,
                "total_matched_val": total_val,
                "total_putthrough_val": total_pt_val,
            },
            INDEX_CANONICAL_COLUMNS,
        )

        key = (index_code, trading_date, data_source)
        if key in dedup_map:
            report.duplicates_removed += 1
            if cleaned_row["timestamp_vn"] >= dedup_map[key]["timestamp_vn"]:
                dedup_map[key] = cleaned_row
        else:
            dedup_map[key] = cleaned_row

    cleaned = sorted(
        dedup_map.values(),
        key=lambda r: (r["trading_date"], r["index_code"], r["data_source"]),
    )
    report.valid = len(cleaned)
    return cleaned, report


def clean_stock_records(
    raw_rows: Sequence[Dict[str, Any]],
) -> Tuple[List[Dict[str, Any]], CleaningReport]:
    """
    Làm sạch bản ghi cổ phiếu ngày (`stock_daily`) theo `STOCK_CANONICAL_COLUMNS`.
    - Bắt buộc: `symbol`, `trading_date`, `close_price > 0`.
    - Cho phép `ceiling_price`, `floor_price`, `best_bid_*`, `best_ask_*` là `None`
      (NULL hợp lệ trên REST lịch sử SSI).
    - Kiểm tra `high >= low >= 0`, `matched_vol >= 0`, `matched_val >= 0`.
    - Khử trùng lặp theo `(symbol, trading_date, data_source)` giữ bản ghi mới nhất.
    """
    report = CleaningReport(received=len(raw_rows))
    dedup_map: Dict[Tuple[str, str, str], Dict[str, Any]] = {}

    for raw in raw_rows:
        if not isinstance(raw, dict):
            report.add_drop("invalid_row_type")
            continue

        symbol = str(raw.get("symbol") or "").strip().upper()
        if not symbol:
            report.add_drop("missing_symbol")
            continue

        trading_date = normalize_trading_date(raw.get("trading_date"))
        if not trading_date:
            report.add_drop("invalid_trading_date")
            continue

        close_price = _safe_float(raw.get("close_price"))
        if close_price is None or close_price <= 0:
            report.add_drop("invalid_close_price")
            continue

        ref_price = _safe_float(raw.get("ref_price"))
        ceiling_price = _safe_float(raw.get("ceiling_price"))
        floor_price = _safe_float(raw.get("floor_price"))
        open_price = _safe_float(raw.get("open_price"))
        high_price = _safe_float(raw.get("high_price"))
        low_price = _safe_float(raw.get("low_price"))
        matched_vol = _safe_int(raw.get("matched_vol"))
        matched_val = _safe_float(raw.get("matched_val"))
        best_bid_p = _safe_float(raw.get("best_bid_price_1"))
        best_bid_v = _safe_int(raw.get("best_bid_vol_1"))
        best_ask_p = _safe_float(raw.get("best_ask_price_1"))
        best_ask_v = _safe_int(raw.get("best_ask_vol_1"))

        if any(
            v is not None and v < 0
            for v in (
                ref_price,
                ceiling_price,
                floor_price,
                open_price,
                high_price,
                low_price,
                best_bid_p,
                best_ask_p,
            )
        ):
            report.add_drop("negative_price")
            continue

        if high_price is not None and low_price is not None and high_price < low_price:
            report.add_drop("high_lt_low")
            continue

        if any(
            v is not None and v < 0
            for v in (matched_vol, matched_val, best_bid_v, best_ask_v)
        ):
            report.add_drop("negative_volume_or_value")
            continue

        exchange = str(raw.get("exchange") or "HOSE").strip().upper()
        data_source = _normalize_data_source(raw.get("data_source"))
        timestamp_vn = normalize_timestamp_vn(
            raw.get("timestamp_vn") or trading_date,
            default_eod_time="15:00:00",
        )
        session_status = normalize_session_status(raw.get("session_status"), default="EOD")

        cleaned_row = ensure_canonical_record(
            {
                "timestamp_vn": timestamp_vn,
                "trading_date": trading_date,
                "session_status": session_status,
                "data_source": data_source,
                "symbol": symbol,
                "exchange": exchange,
                "ref_price": ref_price,
                "ceiling_price": ceiling_price,
                "floor_price": floor_price,
                "open_price": open_price,
                "high_price": high_price,
                "low_price": low_price,
                "close_price": close_price,
                "matched_vol": matched_vol,
                "matched_val": matched_val,
                "best_bid_price_1": best_bid_p,
                "best_bid_vol_1": best_bid_v,
                "best_ask_price_1": best_ask_p,
                "best_ask_vol_1": best_ask_v,
            },
            STOCK_CANONICAL_COLUMNS,
        )

        key = (symbol, trading_date, data_source)
        if key in dedup_map:
            report.duplicates_removed += 1
            if cleaned_row["timestamp_vn"] >= dedup_map[key]["timestamp_vn"]:
                dedup_map[key] = cleaned_row
        else:
            dedup_map[key] = cleaned_row

    cleaned = sorted(
        dedup_map.values(),
        key=lambda r: (r["trading_date"], r["symbol"], r["data_source"]),
    )
    report.valid = len(cleaned)
    return cleaned, report


def clean_foreign_flow_records(
    raw_rows: Sequence[Dict[str, Any]],
) -> Tuple[List[Dict[str, Any]], CleaningReport]:
    """
    Làm sạch bản ghi dòng tiền & khối ngoại ngày (`foreign_flow_daily`).
    - Bắt buộc: `symbol`, `trading_date`.
    - Tự tính lại `foreign_net_vol` / `foreign_net_val` nếu bị thiếu nhưng có đủ buy & sell.
    - Kiểm tra không âm cho chiều mua/bán, room còn lại, inflow/outflow (cho phép âm ở cột ròng `net`).
    - Khử trùng lặp theo `(symbol, trading_date, data_source)` giữ bản ghi mới nhất.
    """
    report = CleaningReport(received=len(raw_rows))
    dedup_map: Dict[Tuple[str, str, str], Dict[str, Any]] = {}

    for raw in raw_rows:
        if not isinstance(raw, dict):
            report.add_drop("invalid_row_type")
            continue

        symbol = str(raw.get("symbol") or "").strip().upper()
        if not symbol:
            report.add_drop("missing_symbol")
            continue

        trading_date = normalize_trading_date(raw.get("trading_date"))
        if not trading_date:
            report.add_drop("invalid_trading_date")
            continue

        buy_vol = _safe_int(raw.get("foreign_buy_vol"))
        sell_vol = _safe_int(raw.get("foreign_sell_vol"))
        net_vol = _safe_int(raw.get("foreign_net_vol"))
        buy_val = _safe_float(raw.get("foreign_buy_val"))
        sell_val = _safe_float(raw.get("foreign_sell_val"))
        net_val = _safe_float(raw.get("foreign_net_val"))
        room_remain = _safe_int(raw.get("foreign_room_remain"))
        inflow_val = _safe_float(raw.get("inflow_advancers_val"))
        outflow_val = _safe_float(raw.get("outflow_decliners_val"))

        if any(
            v is not None and v < 0
            for v in (
                buy_vol,
                sell_vol,
                buy_val,
                sell_val,
                room_remain,
                inflow_val,
                outflow_val,
            )
        ):
            report.add_drop("negative_foreign_or_flow_metric")
            continue

        if net_vol is None and buy_vol is not None and sell_vol is not None:
            net_vol = buy_vol - sell_vol
        if net_val is None and buy_val is not None and sell_val is not None:
            net_val = round(buy_val - sell_val, 2)

        data_source = _normalize_data_source(raw.get("data_source"))
        timestamp_vn = normalize_timestamp_vn(
            raw.get("timestamp_vn") or trading_date,
            default_eod_time="15:00:00",
        )
        session_status = normalize_session_status(raw.get("session_status"), default="EOD")

        cleaned_row = ensure_canonical_record(
            {
                "timestamp_vn": timestamp_vn,
                "trading_date": trading_date,
                "session_status": session_status,
                "data_source": data_source,
                "symbol": symbol,
                "foreign_buy_vol": buy_vol,
                "foreign_sell_vol": sell_vol,
                "foreign_net_vol": net_vol,
                "foreign_buy_val": buy_val,
                "foreign_sell_val": sell_val,
                "foreign_net_val": net_val,
                "foreign_room_remain": room_remain,
                "inflow_advancers_val": inflow_val,
                "outflow_decliners_val": outflow_val,
            },
            FOREIGN_FLOW_CANONICAL_COLUMNS,
        )

        key = (symbol, trading_date, data_source)
        if key in dedup_map:
            report.duplicates_removed += 1
            if cleaned_row["timestamp_vn"] >= dedup_map[key]["timestamp_vn"]:
                dedup_map[key] = cleaned_row
        else:
            dedup_map[key] = cleaned_row

    cleaned = sorted(
        dedup_map.values(),
        key=lambda r: (r["trading_date"], r["symbol"], r["data_source"]),
    )
    report.valid = len(cleaned)
    return cleaned, report


# ==============================================================================
# 6. CHUẨN HÓA THÔNG ĐIỆP LUỒNG WEBSOCKET -> BẢNG INTRADAY_STREAM_EVENTS
# ==============================================================================


def _classify_stream_event_type(
    topic: str, canonical: Dict[str, Any]
) -> str:
    """Phân loại thông điệp luồng thành: index_summary | stock_trade | stock_quote | foreign_room | other."""
    topic_lo = topic.lower()
    if (
        topic_lo.startswith(("indexsummary.", "trade.index."))
        or "index_code" in canonical
        or canonical.get("index_value") is not None
    ):
        return "index_summary"
    if topic_lo.startswith("room.") or (
        "foreign_room_remain" in canonical or "foreign_buy_vol" in canonical
    ):
        return "foreign_room"
    if topic_lo.startswith("quote."):
        return "stock_quote"
    if topic_lo.startswith("trade."):
        return "stock_trade"
    if canonical.get("best_bid_price_1") is not None or canonical.get("best_ask_price_1") is not None:
        return "stock_quote"
    if canonical.get("close_price") is not None:
        return "stock_trade"
    return "other"


def _compute_stream_payload_hash(record_core: Dict[str, Any]) -> str:
    """
    Tạo mã băm SHA-256 rút gọn (16 ký tự hex) từ các trường dữ liệu cốt lõi
    (không bao gồm `received_at_vn`) để loại bỏ thông điệp trùng y hệt trong cùng 1 giây,
    nhưng vẫn giữ nguyên mọi cập nhật thay đổi khối lượng/giá sổ lệnh.
    """
    serialized = json.dumps(record_core, sort_keys=True, ensure_ascii=False, default=str)
    return hashlib.sha256(serialized.encode("utf-8")).hexdigest()[:16]


def clean_stream_message(msg: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    """
    Chuẩn hóa 1 thông điệp từ callback `on_message(msg)` của tầng Provider về bản ghi
    hợp lệ cho bảng `intraday_stream_events`.
    Trả về `None` với thông điệp điều khiển (`subscribe`, `heartbeat`, `canonical_record=None`)
    hoặc thông điệp lỗi dữ liệu cơ bản.
    """
    if not isinstance(msg, dict):
        return None

    canonical = msg.get("canonical_record")
    if not isinstance(canonical, dict) or not canonical:
        return None

    raw_payload = msg.get("raw_payload")
    topic = str(
        msg.get("channel")
        or (raw_payload.get("topic") if isinstance(raw_payload, dict) else "")
        or msg.get("event_type")
        or ""
    ).strip()

    topic_lo = topic.lower()
    if not topic or topic_lo in {"subscribe", "unsubscribe", "heartbeat", "ping", "pong"}:
        return None

    event_type = _classify_stream_event_type(topic, canonical)

    received_at_vn = normalize_timestamp_vn(
        msg.get("received_at_vn") or now_vn(),
        default_eod_time=now_vn().strftime("%H:%M:%S"),
    )
    timestamp_vn = normalize_timestamp_vn(
        canonical.get("timestamp_vn") or received_at_vn,
        default_eod_time=received_at_vn[11:19],
    )
    trading_date = (
        normalize_trading_date(canonical.get("trading_date"))
        or normalize_trading_date(timestamp_vn)
    )
    if not trading_date:
        return None

    session_status = normalize_session_status(
        canonical.get("session_status"), default="CONTINUOUS"
    )
    data_source = _normalize_data_source(
        canonical.get("data_source") or msg.get("data_source")
    )

    symbol_or_index = _clean_text(
        canonical.get("index_code") or canonical.get("symbol")
    )
    if symbol_or_index:
        symbol_or_index = symbol_or_index.upper()

    index_value = _safe_float(canonical.get("index_value"))
    index_change_pct = _safe_float(canonical.get("index_change_pct"))
    advancers_count = _safe_int(canonical.get("advancers_count"))
    decliners_count = _safe_int(canonical.get("decliners_count"))
    unchanged_count = _safe_int(canonical.get("unchanged_count"))
    ceiling_count = _safe_int(canonical.get("ceiling_count"))
    floor_count = _safe_int(canonical.get("floor_count"))
    total_matched_vol = _safe_int(canonical.get("total_matched_vol"))
    total_matched_val = _safe_float(canonical.get("total_matched_val"))
    total_putthrough_val = _safe_float(canonical.get("total_putthrough_val"))

    close_price = _safe_float(canonical.get("close_price"))
    matched_vol = _safe_int(canonical.get("matched_vol"))
    matched_val = _safe_float(canonical.get("matched_val"))
    best_bid_price_1 = _safe_float(canonical.get("best_bid_price_1"))
    best_bid_vol_1 = _safe_int(canonical.get("best_bid_vol_1"))
    best_ask_price_1 = _safe_float(canonical.get("best_ask_price_1"))
    best_ask_vol_1 = _safe_int(canonical.get("best_ask_vol_1"))

    foreign_buy_vol = _safe_int(canonical.get("foreign_buy_vol"))
    foreign_sell_vol = _safe_int(canonical.get("foreign_sell_vol"))
    foreign_net_vol = _safe_int(canonical.get("foreign_net_vol"))
    foreign_buy_val = _safe_float(canonical.get("foreign_buy_val"))
    foreign_sell_val = _safe_float(canonical.get("foreign_sell_val"))
    foreign_net_val = _safe_float(canonical.get("foreign_net_val"))
    foreign_room_remain = _safe_int(canonical.get("foreign_room_remain"))

    # Tự bổ sung giá trị ròng nếu có đủ mua & bán
    if foreign_net_vol is None and foreign_buy_vol is not None and foreign_sell_vol is not None:
        foreign_net_vol = foreign_buy_vol - foreign_sell_vol
    if foreign_net_val is None and foreign_buy_val is not None and foreign_sell_val is not None:
        foreign_net_val = round(foreign_buy_val - foreign_sell_val, 2)

    # Kiểm tra các giá trị bắt buộc không âm
    non_negative_checks = (
        index_value,
        advancers_count,
        decliners_count,
        unchanged_count,
        ceiling_count,
        floor_count,
        total_matched_vol,
        total_matched_val,
        total_putthrough_val,
        close_price,
        matched_vol,
        matched_val,
        best_bid_price_1,
        best_bid_vol_1,
        best_ask_price_1,
        best_ask_vol_1,
        foreign_buy_vol,
        foreign_sell_vol,
        foreign_buy_val,
        foreign_sell_val,
        foreign_room_remain,
    )
    if any(v is not None and v < 0 for v in non_negative_checks):
        return None

    if event_type == "index_summary" and (index_value is None or index_value <= 0):
        return None
    if event_type == "stock_trade" and (close_price is None or close_price <= 0):
        return None

    core_for_hash = {
        "timestamp_vn": timestamp_vn,
        "trading_date": trading_date,
        "session_status": session_status,
        "data_source": data_source,
        "topic": topic,
        "event_type": event_type,
        "symbol_or_index": symbol_or_index,
        "index_value": index_value,
        "index_change_pct": index_change_pct,
        "advancers_count": advancers_count,
        "decliners_count": decliners_count,
        "unchanged_count": unchanged_count,
        "ceiling_count": ceiling_count,
        "floor_count": floor_count,
        "total_matched_vol": total_matched_vol,
        "total_matched_val": total_matched_val,
        "total_putthrough_val": total_putthrough_val,
        "close_price": close_price,
        "matched_vol": matched_vol,
        "matched_val": matched_val,
        "best_bid_price_1": best_bid_price_1,
        "best_bid_vol_1": best_bid_vol_1,
        "best_ask_price_1": best_ask_price_1,
        "best_ask_vol_1": best_ask_vol_1,
        "foreign_buy_vol": foreign_buy_vol,
        "foreign_sell_vol": foreign_sell_vol,
        "foreign_net_vol": foreign_net_vol,
        "foreign_buy_val": foreign_buy_val,
        "foreign_sell_val": foreign_sell_val,
        "foreign_net_val": foreign_net_val,
        "foreign_room_remain": foreign_room_remain,
    }
    payload_hash = _compute_stream_payload_hash(core_for_hash)

    return {
        "received_at_vn": received_at_vn,
        **core_for_hash,
        "payload_hash": payload_hash,
    }