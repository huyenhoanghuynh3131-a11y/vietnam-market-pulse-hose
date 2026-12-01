"""
Kiểm thử đơn vị cho tầng Phân tích, Hiệu chuẩn No Look-Ahead, Chấm điểm & Cảnh báo
(`src/analytics/`). Chạy 100% offline.
"""

from __future__ import annotations

import numpy as np
import pandas as pd
import pytest

from src.analytics.alerts import evaluate_daily_alerts
from src.analytics.calibration import (
    BaselineCalibration,
    MetricStats,
    fit_baseline_calibration,
    zscore_to_score_0_100,
)
from src.analytics.market_pulse import (
    PILLAR_WEIGHTS,
    classify_market_regime,
    generate_market_narrative,
    score_daily_market_pulse,
)


def _build_synthetic_features(
    n_base: int = 60,
    n_oos: int = 10,
    oos_multiplier: float = 1.0,
) -> pd.DataFrame:
    base_dates = pd.date_range("2024-01-02", periods=n_base, freq="B").strftime("%Y-%m-%d").tolist()
    oos_dates = pd.date_range("2026-11-02", periods=n_oos, freq="B").strftime("%Y-%m-%d").tolist()
    all_dates = base_dates + oos_dates
    total = len(all_dates)

    rng = np.random.default_rng(seed=42)
    ad_b = rng.normal(0.0, 0.3, size=total)
    rel_liq = np.clip(rng.normal(1.0, 0.2, size=total), 0.3, 2.5)
    log_liq = np.log(rel_liq)
    signed_liq = rng.normal(0.0, 0.35, size=total)
    vol_stress = np.clip(rng.normal(1.1, 0.3, size=total), 0.3, 3.0)
    intraday_rng = np.clip(rng.normal(1.2, 0.4, size=total), 0.3, 4.0)
    rvol_20d = np.clip(rng.normal(15.0, 4.0, size=total), 5.0, 40.0)
    mf_bal = np.clip(rng.normal(0.05, 0.4, size=total), -1.0, 1.0)
    fn_ratio = rng.normal(-0.01, 0.03, size=total)
    ceil_cnt = rng.integers(0, 12, size=total).astype(float)
    flr_cnt = rng.integers(0, 6, size=total).astype(float)

    # Biến đổi mạnh phần ngoài mẫu (OOS) để kiểm chứng tính bất biến No Look-Ahead
    if oos_multiplier != 1.0:
        ad_b[n_base:] = ad_b[n_base:] * oos_multiplier
        rel_liq[n_base:] = rel_liq[n_base:] * oos_multiplier
        vol_stress[n_base:] = vol_stress[n_base:] * oos_multiplier
        rvol_20d[n_base:] = rvol_20d[n_base:] * oos_multiplier

    return pd.DataFrame(
        {
            "trading_date": all_dates,
            "index_value": np.linspace(1200.0, 1650.0, total),
            "daily_return_pct": rng.normal(0.05, 0.8, size=total),
            "advancers_count": np.full(total, 180.0),
            "decliners_count": np.full(total, 140.0),
            "total_matched_val": np.full(total, 12_000e9),
            "ad_breadth_pct": ad_b,
            "relative_liquidity_val": rel_liq,
            "log_rel_liquidity": log_liq,
            "signed_liquidity_signal": signed_liq,
            "volatility_stress_raw": vol_stress,
            "intraday_range_pct": intraday_rng,
            "realized_vol_20d": rvol_20d,
            "money_flow_balance": mf_bal,
            "core30_foreign_net_ratio": fn_ratio,
            "core30_foreign_net_val": fn_ratio * 12_000e9,
            "ceiling_count": ceil_cnt,
            "floor_count": flr_cnt,
        }
    )


def test_fit_baseline_calibration_no_lookahead_bias() -> None:
    """Thay đổi cực đoan dữ liệu OOS không làm thay đổi mean/std/p90 của BaselineCalibration."""
    df_normal = _build_synthetic_features(n_base=60, n_oos=10, oos_multiplier=1.0)
    df_extreme_oos = _build_synthetic_features(n_base=60, n_oos=10, oos_multiplier=100.0)

    cal1 = fit_baseline_calibration(df_normal, "2024-01-01", "2024-12-31")
    cal2 = fit_baseline_calibration(df_extreme_oos, "2024-01-01", "2024-12-31")

    assert cal1.baseline_sessions == 60
    assert cal2.baseline_sessions == 60
    for metric in ("ad_breadth_pct", "relative_liquidity_val", "volatility_stress_raw", "realized_vol_20d"):
        assert cal1.metrics[metric].mean == pytest.approx(cal2.metrics[metric].mean)
        assert cal1.metrics[metric].std == pytest.approx(cal2.metrics[metric].std)
        assert cal1.metrics[metric].p90 == pytest.approx(cal2.metrics[metric].p90)


def test_zscore_to_score_0_100_properties() -> None:
    """Kiểm tra z=0 -> 50.0, tính đơn điệu thuận/nghịch và giới hạn [0, 100]."""
    assert zscore_to_score_0_100(0.0, invert=False) == pytest.approx(50.0)
    assert zscore_to_score_0_100(0.0, invert=True) == pytest.approx(50.0)

    assert zscore_to_score_0_100(1.5, invert=False) > zscore_to_score_0_100(0.5, invert=False)
    assert zscore_to_score_0_100(1.5, invert=True) < zscore_to_score_0_100(0.5, invert=True)

    high_clip = zscore_to_score_0_100(99.0, invert=False, clip_z=3.0)
    low_clip = zscore_to_score_0_100(-99.0, invert=False, clip_z=3.0)
    assert 0.0 <= low_clip < 1.0
    assert 99.0 < high_clip <= 100.0


def test_classify_market_regime_all_five_buckets_and_nan() -> None:
    """Kiểm tra đủ 5 ngưỡng phân loại trạng thái thị trường và trường hợp NaN."""
    assert classify_market_regime(80.0)[0] == "RISK_ON_STRONG"
    assert classify_market_regime(65.0)[0] == "CONSTRUCTIVE"
    assert classify_market_regime(50.0)[0] == "NEUTRAL"
    assert classify_market_regime(30.0)[0] == "CAUTIOUS"
    assert classify_market_regime(10.0)[0] == "RISK_OFF_STRESS"
    assert classify_market_regime(float("nan"))[0] == "NEUTRAL"


def test_pillar_weights_sum_to_one() -> None:
    """Tổng trọng số 4 trụ cột bắt buộc bằng 1.0."""
    assert sum(PILLAR_WEIGHTS.values()) == pytest.approx(1.0)


def test_score_daily_market_pulse_bounds_and_sample_split() -> None:
    """Điểm tổng hợp nằm trong [0, 100] và gắn đúng sample_split (BASELINE_3Y vs OUT_OF_SAMPLE)."""
    df = _build_synthetic_features(n_base=60, n_oos=10)
    cal = fit_baseline_calibration(df, "2024-01-01", "2024-12-31")
    scored = score_daily_market_pulse(df, cal)

    assert len(scored) == 70
    assert (scored["market_pulse_score"] >= 0.0).all()
    assert (scored["market_pulse_score"] <= 100.0).all()
    assert (scored.iloc[:60]["sample_split"] == "BASELINE_3Y").all()
    assert (scored.iloc[60:]["sample_split"] == "OUT_OF_SAMPLE").all()


def test_evaluate_daily_alerts_triggers_expected_codes() -> None:
    """Kích hoạt đúng cảnh báo phân kỳ, bán tháo thanh khoản cao, sốc biến động và mã sàn cực đại."""
    cal = BaselineCalibration(
        baseline_start_date="2023-11-01",
        baseline_end_date="2026-11-01",
        baseline_sessions=700,
        fitted_at_vn="2026-11-27T15:00:00+07:00",
        metrics={
            "relative_liquidity_val": MetricStats(1.0, 0.25, 0.65, 0.72, 0.85, 0.98, 1.15, 1.35, 1.48, 700),
            "intraday_range_pct": MetricStats(1.3, 0.8, 0.5, 0.6, 0.8, 1.1, 1.6, 2.3, 2.9, 700),
            "realized_vol_20d": MetricStats(16.0, 7.0, 8.0, 9.0, 11.0, 14.5, 20.0, 25.5, 30.0, 700),
            "core30_foreign_net_ratio": MetricStats(-0.02, 0.04, -0.08, -0.06, -0.04, -0.015, 0.0, 0.02, 0.03, 700),
            "floor_count": MetricStats(2.0, 8.0, 0.0, 0.0, 0.0, 0.0, 2.0, 5.0, 8.0, 700),
            "ceiling_count": MetricStats(4.0, 5.0, 0.0, 0.0, 1.0, 2.0, 5.0, 11.0, 15.0, 700),
        },
    )
    stress_row = {
        "daily_return_pct": -2.8,
        "ad_breadth_pct": -0.75,
        "advance_ratio": 0.12,
        "breadth_divergence": "ALIGNED",
        "relative_liquidity_val": 1.60,
        "intraday_range_pct": 3.40,
        "realized_vol_20d": 28.0,
        "core30_foreign_net_ratio": -0.09,
        "core30_foreign_net_val": -900e9,
        "foreign_net_streak": -6,
        "floor_count": 18,
        "ceiling_count": 1,
    }
    alerts = evaluate_daily_alerts(stress_row, cal)
    codes = {a.code for a in alerts}

    assert "LIQUIDITY_SURGE_DISTRIBUTION" in codes
    assert "VOLATILITY_SHOCK" in codes
    assert "FOREIGN_HEAVY_SELLING" in codes
    assert "FOREIGN_SELL_STREAK" in codes
    assert "EXTREME_FLOOR_PANIC" in codes


def test_evaluate_daily_alerts_detects_green_outside_red_inside() -> None:
    """Kích hoạt đúng cảnh báo phân kỳ 'Xanh vỏ đỏ lòng'."""
    cal = BaselineCalibration("2023-11-01", "2026-11-01", 700, "2026-11-27T15:00:00+07:00", {})
    row = {
        "daily_return_pct": 0.65,
        "ad_breadth_pct": -0.35,
        "advance_ratio": 0.30,
        "breadth_divergence": "GREEN_OUTSIDE_RED_INSIDE",
    }
    alerts = evaluate_daily_alerts(row, cal)
    assert any(a.code == "BREADTH_GREEN_OUTSIDE_RED_INSIDE" for a in alerts)


def test_generate_market_narrative_contains_numbers_and_disclaimer() -> None:
    """Đoạn diễn giải định lượng phải chứa số liệu thật và tuyên bố học thuật (không khuyến nghị)."""
    row = {
        "trading_date": "2026-11-27",
        "index_value": 1653.90,
        "daily_return_pct": 1.49,
        "market_pulse_score": 81.8,
        "regime_label_vi": "Hưng phấn / Mở rộng mạnh",
        "advancers_count": 208,
        "decliners_count": 83,
        "breadth_score": 94.0,
        "total_matched_val": 9_195e9,
        "relative_liquidity_val": 0.82,
        "realized_vol_20d": 19.5,
        "volatility_stability_score": 39.0,
        "core30_foreign_net_val": 568.3e9,
    }
    narrative = generate_market_narrative(row, [])
    assert "2026-11-27" in narrative
    assert "1,653.90" in narrative
    assert "81.8/100" in narrative
    assert "học thuật" in narrative.lower()
    assert "không" in narrative.lower()