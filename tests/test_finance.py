"""
Kiểm thử đơn vị cho 4 Trụ cột Tài chính (`src/finance/`).
Toàn bộ kiểm thử chạy trên dữ liệu tổng hợp (synthetic DataFrames), 100% offline.
"""

from __future__ import annotations

import math

import numpy as np
import pandas as pd
import pytest

from src.finance.breadth import compute_breadth_indicators
from src.finance.cashflow import (
    compute_core30_cashflow_daily,
    compute_sector_cashflow_snapshot,
    compute_stock_leaders_snapshot,
)
from src.finance.liquidity import compute_liquidity_indicators
from src.finance.volatility import (
    compute_clean_daily_return_pct,
    compute_volatility_indicators,
)


def _make_sample_index_df(n: int = 30) -> pd.DataFrame:
    dates = pd.date_range("2026-01-02", periods=n, freq="B").strftime("%Y-%m-%d").tolist()
    vals = [1200.0 + i * 2.5 + (3.0 if i % 2 == 0 else -1.5) for i in range(n)]
    refs = [1198.0] + vals[:-1]
    pcts = [round(((v / r) - 1.0) * 100.0, 4) for v, r in zip(vals, refs)]
    return pd.DataFrame(
        {
            "trading_date": dates,
            "index_value": vals,
            "index_ref": refs,
            "index_open": [r * 1.001 for r in refs],
            "index_high": [max(v, r) * 1.006 for v, r in zip(vals, refs)],
            "index_low": [min(v, r) * 0.994 for v, r in zip(vals, refs)],
            "index_change_pct": pcts,
            "advancers_count": [210 if p >= 0 else 110 for p in pcts],
            "decliners_count": [120 if p >= 0 else 220 for p in pcts],
            "unchanged_count": [50] * n,
            "ceiling_count": [5 if p >= 0 else 1 for p in pcts],
            "floor_count": [1 if p >= 0 else 6 for p in pcts],
            "total_matched_vol": [500_000_000 + i * 5_000_000 for i in range(n)],
            "total_matched_val": [12_000_000_000_000.0 + i * 100_000_000_000.0 for i in range(n)],
            "total_putthrough_val": [2_000_000_000_000.0] * n,
        }
    )


def test_breadth_indicators_and_divergence_detection() -> None:
    """Kiểm tra advance_ratio, ad_net, ad_breadth_pct, ad_line và 3 nhãn phân kỳ."""
    df = pd.DataFrame(
        {
            "trading_date": ["2026-11-23", "2026-11-24", "2026-11-25"],
            "index_change_pct": [0.80, -0.60, 0.50],
            "advancers_count": [100, 240, 220],
            "decliners_count": [220, 100, 120],
            "unchanged_count": [40, 40, 40],
            "ceiling_count": [2, 8, 6],
            "floor_count": [10, 1, 2],
        }
    )
    out = compute_breadth_indicators(df)

    # Phiên 1: tăng +0.8% nhưng 100 tăng / 220 giảm -> Xanh vỏ đỏ lòng
    assert out.loc[0, "breadth_divergence"] == "GREEN_OUTSIDE_RED_INSIDE"
    assert out.loc[0, "ad_net"] == -120
    assert out.loc[0, "ad_breadth_pct"] == pytest.approx(-120 / 320)
    assert out.loc[0, "advance_ratio"] == pytest.approx(100 / 360)

    # Phiên 2: giảm -0.6% nhưng 240 tăng / 100 giảm -> Đỏ vỏ xanh lòng
    assert out.loc[1, "breadth_divergence"] == "RED_OUTSIDE_GREEN_INSIDE"

    # Phiên 3: tăng +0.5% và 220 tăng / 120 giảm -> Đồng thuận
    assert out.loc[2, "breadth_divergence"] == "ALIGNED"
    assert out.loc[2, "ad_line"] == pytest.approx(-120 + 140 + 100)


def test_breadth_handles_zero_active_stocks_without_crash() -> None:
    """Không crash chia cho 0 khi total_active_stocks == 0."""
    df = pd.DataFrame(
        {
            "trading_date": ["2026-11-27"],
            "index_change_pct": [0.0],
            "advancers_count": [0],
            "decliners_count": [0],
            "unchanged_count": [0],
            "ceiling_count": [0],
            "floor_count": [0],
        }
    )
    out = compute_breadth_indicators(df)
    assert len(out) == 1
    assert pd.isna(out.loc[0, "advance_ratio"])
    assert pd.isna(out.loc[0, "ad_breadth_pct"])


def test_liquidity_indicators_and_signed_direction_monotonicity() -> None:
    """Kiểm tra thanh khoản tương đối và tính đơn điệu dấu của signed_liquidity_signal."""
    df = _make_sample_index_df(25)
    # Phiên 23: tăng mạnh kèm thanh khoản gấp đôi
    df.loc[23, "index_change_pct"] = 2.0
    df.loc[23, "advancers_count"] = 280
    df.loc[23, "decliners_count"] = 60
    df.loc[23, "total_matched_val"] = 26_000_000_000_000.0

    # Phiên 24: giảm mạnh kèm thanh khoản gấp đôi (phân phối/bán tháo)
    df.loc[24, "index_change_pct"] = -2.5
    df.loc[24, "advancers_count"] = 50
    df.loc[24, "decliners_count"] = 290
    df.loc[24, "total_matched_val"] = 26_000_000_000_000.0

    out = compute_liquidity_indicators(compute_breadth_indicators(df), ma_window=20)
    assert out.loc[23, "relative_liquidity_val"] > 1.5
    assert out.loc[23, "log_rel_liquidity"] > 0
    assert 0.0 < out.loc[23, "putthrough_share"] < 1.0
    assert out.loc[23, "signed_liquidity_signal"] > 0
    assert out.loc[24, "signed_liquidity_signal"] < 0


def test_liquidity_rejects_invalid_ma_window() -> None:
    """Ném ValueError khi ma_window < 5."""
    df = _make_sample_index_df(10)
    with pytest.raises(ValueError):
        compute_liquidity_indicators(df, ma_window=3)


def test_volatility_clean_return_fixes_decimal_scaled_source() -> None:
    """Tự động chuẩn hóa index_change_pct lưu dạng thập phân (giai đoạn 2023-2024)."""
    df = pd.DataFrame(
        {
            "trading_date": ["2024-05-02", "2024-05-03"],
            "index_value": [1210.0, 1222.1],
            "index_ref": [1200.0, 1210.0],
            # Dạng thập phân 0.01 thay vì 1.00%
            "index_change_pct": [0.0083, 0.0100],
        }
    )
    clean_ret = compute_clean_daily_return_pct(df)
    assert clean_ret.iloc[1] == pytest.approx(1.0, abs=0.05)


def test_volatility_indicators_metrics_non_negative() -> None:
    """Kiểm tra realized_vol_20d >= 0, intraday_range_pct và volatility_stress_raw."""
    df = _make_sample_index_df(30)
    out = compute_volatility_indicators(df, vol_window=20)
    tail_row = out.iloc[-1]

    assert pd.notna(tail_row["log_return"])
    assert tail_row["intraday_range_pct"] > 0
    assert tail_row["realized_vol_20d"] >= 0
    assert tail_row["volatility_stress_raw"] > 0


def test_core30_cashflow_balance_and_foreign_streak() -> None:
    """Kiểm tra money_flow_balance trong [-1, 1], core30_foreign_net_ratio và foreign_net_streak."""
    index_df = pd.DataFrame(
        {
            "trading_date": ["2026-11-24", "2026-11-25", "2026-11-26"],
            "total_matched_val": [10_000e9, 10_000e9, 10_000e9],
        }
    )
    stock_df = pd.DataFrame(
        {
            "trading_date": ["2026-11-24", "2026-11-24", "2026-11-25", "2026-11-26"],
            "symbol": ["FPT", "VCB", "FPT", "FPT"],
            "close_price": [46000.0, 90000.0, 44000.0, 43000.0],
            "ref_price": [45000.0, 91000.0, 46000.0, 44000.0],
            "matched_val": [300e9, 100e9, 400e9, 500e9],
        }
    )
    foreign_df = pd.DataFrame(
        {
            "trading_date": ["2026-11-24", "2026-11-24", "2026-11-25", "2026-11-26"],
            "symbol": ["FPT", "VCB", "FPT", "FPT"],
            "foreign_buy_val": [100e9, 50e9, 20e9, 10e9],
            "foreign_sell_val": [40e9, 30e9, 120e9, 110e9],
            "foreign_net_val": [60e9, 20e9, -100e9, -100e9],
            "inflow_advancers_val": [300e9, 0.0, 0.0, 0.0],
            "outflow_decliners_val": [0.0, 100e9, 400e9, 500e9],
        }
    )
    out = compute_core30_cashflow_daily(index_df, stock_df, foreign_df)

    # Phiên 1: inflow 300, outflow 100 -> balance = +0.5; ngoại ròng +80 tỷ -> streak +1
    assert out.loc[0, "money_flow_balance"] == pytest.approx(0.5)
    assert -1.0 <= out.loc[0, "money_flow_balance"] <= 1.0
    assert out.loc[0, "core30_foreign_net_ratio"] == pytest.approx(80e9 / 10_000e9)
    assert out.loc[0, "foreign_net_streak"] == 1

    # Phiên 2 & 3: bán ròng liên tiếp -> streak -1 rồi -2
    assert out.loc[1, "foreign_net_streak"] == -1
    assert out.loc[2, "foreign_net_streak"] == -2


def test_sector_snapshot_and_stock_leaders_snapshots() -> None:
    """Kiểm tra gom nhóm ngành ICB và trả đủ 4 bảng Top cổ phiếu dẫn dắt."""
    dates = pd.date_range("2026-11-10", periods=10, freq="B").strftime("%Y-%m-%d").tolist()
    target_date = dates[-1]

    stock_rows = []
    for d in dates:
        for sym, close_p, ref_p, vol in (
            ("VCB", 92000.0, 90000.0, 2_000_000 if d != target_date else 6_000_000),
            ("FPT", 46000.0, 45000.0, 3_000_000 if d != target_date else 5_000_000),
            ("HPG", 26000.0, 27000.0, 4_000_000),
        ):
            stock_rows.append(
                {
                    "trading_date": d,
                    "symbol": sym,
                    "close_price": close_p,
                    "ref_price": ref_p,
                    "matched_vol": vol,
                    "matched_val": close_p * vol,
                }
            )

    stock_df = pd.DataFrame(stock_rows)
    foreign_df = pd.DataFrame(
        {
            "trading_date": [target_date] * 3,
            "symbol": ["VCB", "FPT", "HPG"],
            "foreign_net_val": [120e9, 80e9, -90e9],
            "inflow_advancers_val": [552e9, 230e9, 0.0],
            "outflow_decliners_val": [0.0, 0.0, 104e9],
        }
    )
    sec_df = pd.DataFrame(
        {
            "symbol": ["VCB", "FPT", "HPG"],
            "stock_name": ["Vietcombank", "FPT Corp", "Hòa Phát"],
            "icb_name": ["Ngân hàng", "Phần mềm", "Thép"],
            "is_common_stock": [1, 1, 1],
        }
    )

    sector_df = compute_sector_cashflow_snapshot(stock_df, foreign_df, sec_df, target_date)
    assert set(sector_df["icb_name"]) == {"Ngân hàng", "Phần mềm", "Thép"}

    leaders = compute_stock_leaders_snapshot(stock_df, foreign_df, sec_df, target_date, top_n=5)
    assert set(leaders.keys()) == {
        "top_value",
        "top_volume_spike",
        "top_foreign_buy",
        "top_foreign_sell",
    }
    assert leaders["top_foreign_buy"].iloc[0]["symbol"] == "VCB"
    assert leaders["top_foreign_sell"].iloc[0]["symbol"] == "HPG"