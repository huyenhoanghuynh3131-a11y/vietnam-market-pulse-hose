"""
Kiểm thử đơn vị cho tầng Làm sạch & Chuẩn hóa dữ liệu (`src/data/cleaner.py`).
Chạy 100% offline, không gọi mạng và không đụng vào SQLite thật.
"""

from __future__ import annotations

from datetime import date, datetime

import pytest

from src.data.cleaner import (
    classify_hose_securities,
    clean_foreign_flow_records,
    clean_index_records,
    clean_stock_records,
    clean_stream_message,
    normalize_timestamp_vn,
    normalize_trading_date,
)


def test_normalize_trading_date_multiple_formats() -> None:
    """Chuẩn hóa đúng nhiều định dạng ngày khác nhau về YYYY-MM-DD."""
    assert normalize_trading_date("2026-11-27") == "2026-11-27"
    assert normalize_trading_date("2026/11/27 14:30:05") == "2026-11-27"
    assert normalize_trading_date("27/11/2026") == "2026-11-27"
    assert normalize_trading_date(date(2026, 11, 27)) == "2026-11-27"
    assert normalize_trading_date(datetime(2026, 11, 27, 9, 15, 0)) == "2026-11-27"
    assert normalize_trading_date("khong-hop-le") == ""


def test_normalize_timestamp_vn_enforces_utc_plus_7() -> None:
    """Mọi mốc thời gian đều gắn offset +07:00 và giữ đúng giờ EOD 15:00:00 khi chỉ có ngày."""
    ts_eod = normalize_timestamp_vn("2026-11-27")
    assert ts_eod == "2026-11-27T15:00:00+07:00"

    ts_intraday = normalize_timestamp_vn("2026/11/27 14:23:21")
    assert ts_intraday == "2026-11-27T14:23:21+07:00"

    ts_utc = normalize_timestamp_vn("2026-11-27T07:00:00Z")
    assert ts_utc.endswith("+07:00")
    assert ts_utc == "2026-11-27T14:00:00+07:00"


def test_classify_hose_securities_separates_common_and_core30() -> None:
    """Tách đúng cổ phiếu thường HOSE khỏi CW/ETF và gắn đúng cờ is_core_30."""
    raw = [
        {
            "symbol": "FPT",
            "exchange": "HOSE",
            "stock_name": "CTCP FPT",
            "icb_code": "9537",
            "icb_name": "Phần mềm",
            "cw_underlying": None,
            "data_source": "ssi",
        },
        {
            "symbol": "AAA",
            "exchange": "HOSE",
            "stock_name": "CTCP Nhựa An Phát Xanh",
            "icb_code": "1353",
            "icb_name": "Hóa chất",
            "cw_underlying": None,
            "data_source": "ssi",
        },
        {
            "symbol": "CACB2515",
            "exchange": "HOSE",
            "stock_name": "Chứng quyền ACB",
            "icb_code": None,
            "cw_underlying": "ACB",
            "data_source": "ssi",
        },
        {
            "symbol": "E1VFVN30",
            "exchange": "HOSE",
            "stock_name": "Quỹ ETF DCVFMVN30",
            "icb_code": None,
            "cw_underlying": None,
            "data_source": "ssi",
        },
    ]

    cleaned, report = classify_hose_securities(raw, core_30_symbols={"FPT", "VCB"})
    by_sym = {row["symbol"]: row for row in cleaned}

    assert report.received == 4
    assert report.valid == 4
    assert by_sym["FPT"]["is_common_stock"] == 1
    assert by_sym["FPT"]["is_core_30"] == 1
    assert by_sym["AAA"]["is_common_stock"] == 1
    assert by_sym["AAA"]["is_core_30"] == 0
    assert by_sym["CACB2515"]["is_common_stock"] == 0
    assert by_sym["E1VFVN30"]["is_common_stock"] == 0


def test_clean_index_records_drops_negative_and_invalid_high_low() -> None:
    """Loại bỏ bản ghi giá âm (tái hiện 8 phiên lỗi nguồn 2025) và lỗi high < low."""
    raw = [
        {
            "index_code": "VNINDEX",
            "trading_date": "2025-03-10",
            "index_value": 1300.0,
            "index_open": -5.0,  # Lỗi giá âm
            "index_high": 1310.0,
            "index_low": 1295.0,
            "data_source": "ssi",
        },
        {
            "index_code": "VNINDEX",
            "trading_date": "2025-03-11",
            "index_value": -100.0,  # index_value <= 0
            "data_source": "ssi",
        },
        {
            "index_code": "VNINDEX",
            "trading_date": "2025-03-12",
            "index_value": 1305.0,
            "index_high": 1290.0,
            "index_low": 1310.0,  # high < low
            "data_source": "ssi",
        },
        {
            "index_code": "VNINDEX",
            "trading_date": "2025-03-13",
            "index_value": 1312.5,
            "index_open": 1306.0,
            "index_high": 1315.0,
            "index_low": 1304.0,
            "index_ref": 1305.0,
            "advancers_count": 210,
            "decliners_count": 120,
            "data_source": "ssi",
        },
    ]

    cleaned, report = clean_index_records(raw)
    assert report.received == 4
    assert report.valid == 1
    assert report.dropped == 3
    assert report.drop_reasons.get("negative_index_price") == 1
    assert report.drop_reasons.get("invalid_index_value") == 1
    assert report.drop_reasons.get("high_lt_low") == 1
    assert cleaned[0]["trading_date"] == "2025-03-13"


def test_clean_index_records_deduplicates_keeping_latest_timestamp() -> None:
    """Khử trùng lặp theo (index_code, trading_date, data_source) và giữ bản ghi mới nhất."""
    raw = [
        {
            "index_code": "VNINDEX",
            "trading_date": "2026-11-27",
            "timestamp_vn": "2026-11-27T14:30:00+07:00",
            "index_value": 1650.0,
            "data_source": "ssi",
        },
        {
            "index_code": "VNINDEX",
            "trading_date": "2026-11-27",
            "timestamp_vn": "2026-11-27T15:00:00+07:00",
            "index_value": 1653.9,
            "data_source": "ssi",
        },
    ]
    cleaned, report = clean_index_records(raw)
    assert report.valid == 1
    assert report.duplicates_removed == 1
    assert cleaned[0]["index_value"] == pytest.approx(1653.9)


def test_clean_stock_records_allows_channel_nulls_and_drops_invalid() -> None:
    """Cho phép ceiling/floor/bid/ask là None (NULL hợp lệ REST), loại bỏ close <= 0 hoặc vol < 0."""
    raw = [
        {
            "symbol": "FPT",
            "trading_date": "2026-11-27",
            "close_price": 45000.0,
            "ceiling_price": None,
            "floor_price": None,
            "best_bid_price_1": None,
            "matched_vol": 9_300_000,
            "matched_val": 420_000_000_000.0,
            "data_source": "ssi",
        },
        {
            "symbol": "VCB",
            "trading_date": "2026-11-27",
            "close_price": 0.0,  # Không hợp lệ
            "data_source": "ssi",
        },
        {
            "symbol": "HPG",
            "trading_date": "2026-11-27",
            "close_price": 27000.0,
            "matched_vol": -100,  # Khối lượng âm
            "data_source": "ssi",
        },
    ]
    cleaned, report = clean_stock_records(raw)
    assert report.valid == 1
    assert report.dropped == 2
    assert cleaned[0]["symbol"] == "FPT"
    assert cleaned[0]["ceiling_price"] is None


def test_clean_foreign_flow_records_computes_missing_net_values() -> None:
    """Tự tính lại foreign_net_vol và foreign_net_val khi bị thiếu nhưng có đủ buy & sell."""
    raw = [
        {
            "symbol": "FPT",
            "trading_date": "2026-11-27",
            "foreign_buy_vol": 2_500_000,
            "foreign_sell_vol": 2_000_000,
            "foreign_net_vol": None,
            "foreign_buy_val": 115_000_000_000.0,
            "foreign_sell_val": 90_000_000_000.0,
            "foreign_net_val": None,
            "data_source": "ssi",
        }
    ]
    cleaned, report = clean_foreign_flow_records(raw)
    assert report.valid == 1
    assert cleaned[0]["foreign_net_vol"] == 500_000
    assert cleaned[0]["foreign_net_val"] == pytest.approx(25_000_000_000.0)


def test_clean_stream_message_skips_subscribe_and_hashes_quote_changes() -> None:
    """Bỏ qua gói subscribe; sinh payload_hash giống nhau khi y hệt và khác nhau khi đổi khối lượng."""
    sub_msg = {
        "channel": "subscribe",
        "event_type": "subscribe",
        "received_at_vn": "2026-11-27T14:23:19+07:00",
        "data_source": "ssi",
        "canonical_record": None,
    }
    assert clean_stream_message(sub_msg) is None

    quote_msg_1 = {
        "channel": "quote.FPT",
        "event_type": "quote",
        "received_at_vn": "2026-11-27T14:23:21+07:00",
        "data_source": "ssi",
        "canonical_record": {
            "timestamp_vn": "2026-11-27T14:23:21+07:00",
            "trading_date": "2026-11-27",
            "session_status": "CONTINUOUS",
            "data_source": "ssi",
            "symbol": "FPT",
            "best_bid_price_1": 44900.0,
            "best_bid_vol_1": 24300,
            "best_ask_price_1": 44950.0,
            "best_ask_vol_1": 4800,
        },
    }
    quote_msg_1_dup = {
        **quote_msg_1,
        "received_at_vn": "2026-11-27T14:23:22+07:00",  # khác received_at nhưng cùng nội dung
    }
    quote_msg_2_changed = {
        **quote_msg_1,
        "canonical_record": {
            **quote_msg_1["canonical_record"],
            "best_bid_vol_1": 25000,  # đổi khối lượng dư mua trong cùng 1 giây
        },
    }

    ev1 = clean_stream_message(quote_msg_1)
    ev1_dup = clean_stream_message(quote_msg_1_dup)
    ev2 = clean_stream_message(quote_msg_2_changed)

    assert ev1 is not None and ev1_dup is not None and ev2 is not None
    assert ev1["event_type"] == "stock_quote"
    assert ev1["payload_hash"] == ev1_dup["payload_hash"]
    assert ev1["payload_hash"] != ev2["payload_hash"]