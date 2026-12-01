"""
Kiểm thử độ bền hệ thống, SQLite WAL, bảo mật cấu hình, khung chờ NEO API
và xử lý lỗi kết nối ở tầng giao diện (`src/app/data_loader.py`).
Chạy 100% offline, dùng `tmp_path` và `monkeypatch`.
"""

from __future__ import annotations

from pathlib import Path

import pandas as pd
import pytest

from src.app.data_loader import check_live_api_connection
from src.config import get_safe_config_summary, load_config, mask_secret
from src.data.database import MarketDatabase
from src.finance.breadth import compute_breadth_indicators
from src.finance.cashflow import (
    compute_core30_cashflow_daily,
    compute_sector_cashflow_snapshot,
    compute_stock_leaders_snapshot,
)
from src.finance.liquidity import compute_liquidity_indicators
from src.finance.volatility import compute_volatility_indicators
from src.providers.base import ProviderConnectionError, ProviderNotImplementedError
from src.providers.neo_provider import NEOProvider


def test_sqlite_database_init_wal_and_six_tables(tmp_path: Path) -> None:
    """MarketDatabase khởi tạo đủ 6 bảng trên tmp_path và bật chế độ WAL."""
    db_file = tmp_path / "test_market_pulse.db"
    db = MarketDatabase(db_path=db_file, auto_init=True)

    with db.connect() as conn:
        journal = conn.execute("PRAGMA journal_mode;").fetchone()[0]
        tables = {
            r[0]
            for r in conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%';"
            ).fetchall()
        }

    assert str(journal).lower() == "wal"
    assert {
        "securities_master",
        "index_daily",
        "stock_daily",
        "foreign_flow_daily",
        "intraday_stream_events",
        "ingestion_runs",
    }.issubset(tables)


def test_sqlite_upsert_index_daily_is_idempotent(tmp_path: Path) -> None:
    """Chạy upsert_index_daily 2 lần cùng khóa không tạo bản ghi trùng lặp."""
    db = MarketDatabase(db_path=tmp_path / "idempotent.db", auto_init=True)
    row = {
        "timestamp_vn": "2026-11-27T15:00:00+07:00",
        "trading_date": "2026-11-27",
        "session_status": "EOD",
        "data_source": "ssi",
        "index_code": "VNINDEX",
        "index_value": 1653.9,
        "index_open": 1635.0,
        "index_high": 1656.0,
        "index_low": 1630.0,
        "index_ref": 1629.68,
        "index_change_pct": 1.49,
        "advancers_count": 208,
        "decliners_count": 83,
        "unchanged_count": 55,
        "ceiling_count": 6,
        "floor_count": 10,
        "total_matched_vol": 400_000_000,
        "total_matched_val": 9_195_000_000_000.0,
        "total_putthrough_val": 2_000_000_000_000.0,
    }
    db.upsert_index_daily([row])
    db.upsert_index_daily([row])

    df = db.query_dataframe("SELECT * FROM index_daily;")
    assert len(df) == 1
    assert df.loc[0, "index_value"] == pytest.approx(1653.9)


def test_sqlite_stream_batch_deduplicates_identical_payload_hash(tmp_path: Path) -> None:
    """insert_stream_events_batch bỏ qua gói tin trùng payload_hash trong cùng 1 giây."""
    db = MarketDatabase(db_path=tmp_path / "stream.db", auto_init=True)
    ev = {
        "received_at_vn": "2026-11-27T14:23:21+07:00",
        "timestamp_vn": "2026-11-27T14:23:21+07:00",
        "trading_date": "2026-11-27",
        "session_status": "CONTINUOUS",
        "data_source": "ssi",
        "topic": "quote.FPT",
        "event_type": "stock_quote",
        "symbol_or_index": "FPT",
        "best_bid_price_1": 44900.0,
        "best_bid_vol_1": 24300,
        "payload_hash": "abcd1234efgh5678",
    }
    inserted_1, dup_1 = db.insert_stream_events_batch([ev, ev])
    inserted_2, dup_2 = db.insert_stream_events_batch([ev])

    assert inserted_1 == 1
    assert dup_1 == 1
    assert inserted_2 == 0
    assert dup_2 == 1


def test_security_mask_secret_and_safe_config_summary(monkeypatch: pytest.MonkeyPatch) -> None:
    """mask_secret và get_safe_config_summary tuyệt đối không lộ chuỗi bí mật thô."""
    fake_secret = "SUPER_SECRET_TEST_KEY_987654321"
    masked = mask_secret(fake_secret)
    assert fake_secret not in masked
    assert masked.endswith("4321")

    monkeypatch.setenv("SSI_CONSUMER_SECRET", fake_secret)
    cfg = load_config()
    safe_summary = str(get_safe_config_summary(config=cfg))
    assert fake_secret not in safe_summary


def test_neo_provider_raises_not_implemented_error() -> None:
    """Khung chờ NEOProvider ném đúng ProviderNotImplementedError kèm hướng dẫn."""
    provider = NEOProvider()
    with pytest.raises(ProviderNotImplementedError) as exc_info:
        provider.health_check()
    assert "NEO" in str(exc_info.value).upper()


def test_data_loader_check_live_api_connection_handles_network_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """check_live_api_connection() bắt lỗi mạng êm và trả dict trạng thái API_ERROR."""
    def _raise_conn_error(*args, **kwargs):
        raise ProviderConnectionError("Giả lập mất kết nối mạng / timeout")

    monkeypatch.setattr("src.app.data_loader.create_market_provider", _raise_conn_error)
    res = check_live_api_connection()

    assert isinstance(res, dict)
    assert res["status"] == "error"
    assert res["mode"] == "API_ERROR"
    assert "timeout" in res["message"].lower() or "kết nối" in res["message"].lower()


def test_finance_functions_handle_empty_dataframes_gracefully() -> None:
    """Toàn bộ hàm thuần ở src/finance/ không bị crash khi nhận DataFrame rỗng."""
    empty_df = pd.DataFrame()

    b_out = compute_breadth_indicators(empty_df)
    l_out = compute_liquidity_indicators(empty_df)
    v_out = compute_volatility_indicators(empty_df)
    c_out = compute_core30_cashflow_daily(empty_df, empty_df, empty_df)
    s_out = compute_sector_cashflow_snapshot(empty_df, empty_df, empty_df, "2026-11-27")
    leaders_out = compute_stock_leaders_snapshot(empty_df, empty_df, empty_df, "2026-11-27")

    assert b_out.empty
    assert l_out.empty
    assert v_out.empty
    assert c_out.empty
    assert s_out.empty
    assert all(df.empty for df in leaders_out.values())