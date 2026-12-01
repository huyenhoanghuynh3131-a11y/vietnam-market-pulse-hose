"""
Bộ chấm điểm tổng hợp Nhịp thị trường Việt Nam (Market Pulse Regime Engine).

Thiết kế minh bạch & kiểm chứng được:
- 4 trụ cột với trọng số công khai:
    * Độ rộng thị trường (breadth)           : 30%
    * Thanh khoản xác nhận (liquidity)       : 25%
    * Ổn định biến động (volatility)         : 20%
    * Dòng tiền & Khối ngoại (cashflow)      : 25%
- Điểm mỗi trụ cột chuẩn hóa về thang [0, 100] thông qua Z-score trên tập nền 3 năm
  (No Look-Ahead Bias) và hàm phân phối chuẩn tắc (CDF).
- Phân loại 5 trạng thái thị trường rõ ràng, sinh giải thích định lượng bằng quy tắc
  xác định (không dùng LLM) và luôn gắn tuyên bố học thuật.
"""

from __future__ import annotations

import math
from typing import Any, Dict, List, Mapping, Optional, Tuple

import pandas as pd

from src.analytics.alerts import MarketAlert, evaluate_daily_alerts
from src.analytics.calibration import BaselineCalibration, zscore_to_score_0_100

PILLAR_WEIGHTS: Dict[str, float] = {
    "breadth": 0.30,
    "liquidity": 0.25,
    "volatility": 0.20,
    "cashflow": 0.25,
}
assert abs(sum(PILLAR_WEIGHTS.values()) - 1.0) < 1e-9, "Tổng trọng số 4 trụ cột phải bằng 1.0"

REGIME_DEFINITIONS: Tuple[Tuple[float, str, str, str], ...] = (
    (75.0, "RISK_ON_STRONG", "Hưng phấn / Mở rộng mạnh", "#16A34A"),
    (60.0, "CONSTRUCTIVE", "Tích cực", "#22C55E"),
    (40.0, "NEUTRAL", "Trung tính / Giằng co", "#EAB308"),
    (25.0, "CAUTIOUS", "Thận trọng", "#F97316"),
    (0.0, "RISK_OFF_STRESS", "Rủi ro cao / Phòng thủ", "#DC2626"),
)

ACADEMIC_DISCLAIMER_VI: str = (
    "Lưu ý: Đây là công cụ phân tích định lượng phục vụ mục đích học thuật, "
    "không cấu thành khuyến nghị mua, bán hoặc nắm giữ chứng khoán."
)


def _is_finite(val: Any) -> bool:
    if val is None:
        return False
    try:
        f_val = float(val)
    except (TypeError, ValueError):
        return False
    return not (math.isnan(f_val) or math.isinf(f_val))


def classify_market_regime(score: Any) -> Tuple[str, str, str]:
    """Ánh xạ điểm Nhịp thị trường [0, 100] về bộ `(regime_code, regime_label_vi, regime_color)`."""
    if not _is_finite(score):
        return "NEUTRAL", "Trung tính / Giằng co", "#EAB308"
    val = float(score)
    for lower_bound, code, label_vi, color in REGIME_DEFINITIONS:
        if val >= lower_bound:
            return code, label_vi, color
    return "RISK_OFF_STRESS", "Rủi ro cao / Phòng thủ", "#DC2626"


def _compute_weighted_pulse(
    breadth_score: float,
    liquidity_confirm_score: float,
    volatility_stability_score: float,
    cashflow_score: float,
) -> float:
    """
    Tính điểm tổng hợp có trọng số trên các trụ cột có dữ liệu hợp lệ
    (tự chuẩn hóa lại tổng trọng số khi thiếu 1 trụ cột do warm-up hoặc lỗi nguồn độ rộng).
    """
    pairs = (
        ("breadth", breadth_score),
        ("liquidity", liquidity_confirm_score),
        ("volatility", volatility_stability_score),
        ("cashflow", cashflow_score),
    )
    weighted_sum = 0.0
    active_weight = 0.0
    for key, val in pairs:
        if _is_finite(val):
            w = PILLAR_WEIGHTS[key]
            weighted_sum += w * float(val)
            active_weight += w
    if active_weight <= 0.0:
        return float("nan")
    return round(weighted_sum / active_weight, 2)


def score_daily_market_pulse(
    features_df: pd.DataFrame,
    calibration: BaselineCalibration,
) -> pd.DataFrame:
    """
    Chấm điểm Nhịp thị trường cho toàn bộ chuỗi ngày (gồm cả `BASELINE_3Y` và `OUT_OF_SAMPLE`)
    sử dụng bộ tham số đóng băng từ `calibration`.
    """
    df = features_df.copy()
    if "trading_date" in df.columns:
        df = df.sort_values("trading_date").reset_index(drop=True)

    if df.empty:
        return df

    breadth_scores: List[float] = []
    liq_intensity_scores: List[float] = []
    liq_confirm_scores: List[float] = []
    vol_stability_scores: List[float] = []
    cashflow_scores: List[float] = []
    pulse_scores: List[float] = []
    regime_codes: List[str] = []
    regime_labels: List[str] = []
    regime_colors: List[str] = []
    sample_splits: List[str] = []

    b_start = calibration.baseline_start_date
    b_end = calibration.baseline_end_date

    for _, row in df.iterrows():
        # 1. Độ rộng thị trường (30%)
        z_breadth = calibration.compute_zscore("ad_breadth_pct", row.get("ad_breadth_pct"))
        s_breadth = (
            zscore_to_score_0_100(z_breadth, invert=False)
            if z_breadth is not None
            else float("nan")
        )

        # 2. Thanh khoản: cường độ thuần & thanh khoản xác nhận theo chiều (25%)
        z_liq_int = calibration.compute_zscore("log_rel_liquidity", row.get("log_rel_liquidity"))
        s_liq_int = (
            zscore_to_score_0_100(z_liq_int, invert=False)
            if z_liq_int is not None
            else float("nan")
        )

        z_liq_conf = calibration.compute_zscore(
            "signed_liquidity_signal", row.get("signed_liquidity_signal")
        )
        s_liq_conf = (
            zscore_to_score_0_100(z_liq_conf, invert=False)
            if z_liq_conf is not None
            else float("nan")
        )

        # 3. Ổn định biến động (20%, cực tính ngược: biến động thấp -> điểm cao)
        z_vol = calibration.compute_zscore(
            "volatility_stress_raw", row.get("volatility_stress_raw")
        )
        s_vol = (
            zscore_to_score_0_100(z_vol, invert=True)
            if z_vol is not None
            else float("nan")
        )

        # 4. Dòng tiền & Khối ngoại (25%: 70% money_flow_balance + 30% core30_foreign_net_ratio)
        z_mf = calibration.compute_zscore("money_flow_balance", row.get("money_flow_balance"))
        z_fn = calibration.compute_zscore(
            "core30_foreign_net_ratio", row.get("core30_foreign_net_ratio")
        )
        if z_mf is not None and z_fn is not None:
            z_cf: Optional[float] = 0.70 * z_mf + 0.30 * z_fn
        elif z_mf is not None:
            z_cf = z_mf
        elif z_fn is not None:
            z_cf = z_fn
        else:
            z_cf = None
        s_cf = (
            zscore_to_score_0_100(z_cf, invert=False)
            if z_cf is not None
            else float("nan")
        )

        pulse = _compute_weighted_pulse(s_breadth, s_liq_conf, s_vol, s_cf)
        r_code, r_label, r_color = classify_market_regime(pulse)

        t_date = str(row.get("trading_date") or "")
        if b_start <= t_date <= b_end:
            split_tag = "BASELINE_3Y"
        elif t_date > b_end:
            split_tag = "OUT_OF_SAMPLE"
        else:
            split_tag = "PRE_BASELINE"

        breadth_scores.append(s_breadth)
        liq_intensity_scores.append(s_liq_int)
        liq_confirm_scores.append(s_liq_conf)
        vol_stability_scores.append(s_vol)
        cashflow_scores.append(s_cf)
        pulse_scores.append(pulse)
        regime_codes.append(r_code)
        regime_labels.append(r_label)
        regime_colors.append(r_color)
        sample_splits.append(split_tag)

    df["breadth_score"] = breadth_scores
    df["liquidity_intensity_score"] = liq_intensity_scores
    df["liquidity_confirm_score"] = liq_confirm_scores
    df["volatility_stability_score"] = vol_stability_scores
    df["cashflow_score"] = cashflow_scores
    df["market_pulse_score"] = pulse_scores
    df["market_pulse_ma5"] = (
        pd.Series(pulse_scores, index=df.index).rolling(window=5, min_periods=1).mean().round(2)
    )
    df["regime_code"] = regime_codes
    df["regime_label_vi"] = regime_labels
    df["regime_color"] = regime_colors
    df["sample_split"] = sample_splits

    return df


def generate_market_narrative(
    row: Mapping[str, Any],
    alerts: List[MarketAlert],
) -> str:
    """
    Sinh đoạn diễn giải tiếng Việt hoàn toàn định lượng dựa trên số liệu thật của phiên
    (xác định, không dùng LLM) kèm tuyên bố giới hạn học thuật.
    """
    t_date = str(row.get("trading_date") or "N/A")
    idx_val = row.get("index_value")
    idx_chg = row.get("daily_return_pct")
    if not _is_finite(idx_chg):
        idx_chg = row.get("index_change_pct")

    pulse = row.get("market_pulse_score")
    regime_vi = str(row.get("regime_label_vi") or "Trung tính / Giằng co")
    adv = row.get("advancers_count")
    dec = row.get("decliners_count")
    rel_liq = row.get("relative_liquidity_val")
    matched_val = row.get("total_matched_val")
    rvol_20d = row.get("realized_vol_20d")
    fn_val = row.get("core30_foreign_net_val")

    parts: List[str] = []

    if _is_finite(idx_val) and _is_finite(idx_chg) and _is_finite(pulse):
        parts.append(
            f"Phiên {t_date}, VN-Index đạt {float(idx_val):,.2f} điểm ({float(idx_chg):+.2f}%), "
            f"chỉ số Nhịp thị trường đạt {float(pulse):.1f}/100 — trạng thái \"{regime_vi}\"."
        )
    elif _is_finite(pulse):
        parts.append(
            f"Tại ngày {t_date}, chỉ số Nhịp thị trường đạt {float(pulse):.1f}/100 "
            f"— trạng thái \"{regime_vi}\"."
        )

    if _is_finite(adv) and _is_finite(dec) and _is_finite(row.get("breadth_score")):
        parts.append(
            f"Độ rộng toàn sàn HOSE ghi nhận {int(round(float(adv)))} mã tăng so với "
            f"{int(round(float(dec)))} mã giảm (điểm độ rộng {float(row['breadth_score']):.1f}/100)."
        )

    if _is_finite(matched_val) and _is_finite(rel_liq):
        parts.append(
            f"Thanh khoản khớp lệnh đạt {float(matched_val) / 1e9:,.0f} tỷ VNĐ, "
            f"tương đương {float(rel_liq):.2f}x trung bình 20 phiên."
        )
    elif _is_finite(matched_val):
        parts.append(f"Thanh khoản khớp lệnh lũy kế đạt {float(matched_val) / 1e9:,.0f} tỷ VNĐ.")

    if _is_finite(rvol_20d) and _is_finite(row.get("volatility_stability_score")):
        parts.append(
            f"Độ biến động thực hiện 20 phiên ở mức {float(rvol_20d):.1f}%/năm "
            f"(điểm ổn định {float(row['volatility_stability_score']):.1f}/100)."
        )

    if _is_finite(fn_val):
        direction_vi = "mua ròng" if float(fn_val) >= 0 else "bán ròng"
        parts.append(
            f"Trên rổ Core 30, khối ngoại {direction_vi} {abs(float(fn_val)) / 1e9:,.1f} tỷ VNĐ."
        )

    if alerts:
        top_titles = "; ".join(a.title for a in alerts[:2])
        parts.append(f"Tín hiệu đáng chú ý ({len(alerts)} cảnh báo): {top_titles}.")
    else:
        parts.append("Không ghi nhận cảnh báo bất thường vượt ngưỡng phân vị lịch sử 3 năm.")

    parts.append(ACADEMIC_DISCLAIMER_VI)
    return " ".join(parts)


def score_intraday_snapshot(
    latest_stream_index: Mapping[str, Any],
    latest_stream_foreign: Optional[pd.DataFrame],
    recent_daily_df: pd.DataFrame,
    calibration: BaselineCalibration,
) -> Dict[str, Any]:
    """
    Tính nhanh trạng thái Nhịp thị trường cho bản ghi WebSocket `index_summary` mới nhất
    trong phiên (đồng bộ công thức `signed_liquidity_signal` với tầng ngày).
    """
    limitations: List[str] = [
        "Thanh khoản trong phiên là giá trị khớp lệnh lũy kế tính đến thời điểm cập nhật "
        "(chưa hoàn tất phiên EOD) khi so sánh với đường MA20 cuối ngày.",
        "Luồng WebSocket indexsummary không trả giá cao nhất/thấp nhất nội phiên; "
        "Trụ cột Biến động sử dụng độ biến động thực hiện 20 phiên gần nhất làm đại diện.",
    ]

    adv = latest_stream_index.get("advancers_count")
    dec = latest_stream_index.get("decliners_count")
    unc = latest_stream_index.get("unchanged_count") or 0
    ceil = latest_stream_index.get("ceiling_count") or 0
    flr = latest_stream_index.get("floor_count") or 0
    idx_val = latest_stream_index.get("index_value")
    idx_chg = latest_stream_index.get("index_change_pct")
    tmv = latest_stream_index.get("total_matched_val")

    ad_breadth_pct: Optional[float] = None
    advance_ratio: Optional[float] = None
    if _is_finite(adv) and _is_finite(dec):
        adv_f, dec_f = float(adv), float(dec)
        unc_f = float(unc) if _is_finite(unc) else 0.0
        if (adv_f + dec_f) > 0:
            ad_breadth_pct = (adv_f - dec_f) / (adv_f + dec_f)
        if (adv_f + dec_f + unc_f) > 0:
            advance_ratio = adv_f / (adv_f + dec_f + unc_f)

    breadth_divergence = "ALIGNED"
    if _is_finite(idx_chg) and ad_breadth_pct is not None and advance_ratio is not None:
        if float(idx_chg) >= 0.30 and (ad_breadth_pct <= -0.15 or advance_ratio < 0.40):
            breadth_divergence = "GREEN_OUTSIDE_RED_INSIDE"
        elif float(idx_chg) <= -0.30 and (ad_breadth_pct >= 0.15 or advance_ratio > 0.55):
            breadth_divergence = "RED_OUTSIDE_GREEN_INSIDE"

    ma20_val: Optional[float] = None
    latest_rvol_20d: Optional[float] = None
    if recent_daily_df is not None and not recent_daily_df.empty:
        tail_sorted = recent_daily_df.sort_values("trading_date")
        if "matched_val_ma20" in tail_sorted.columns:
            valid_ma = tail_sorted["matched_val_ma20"].dropna()
            if not valid_ma.empty:
                ma20_val = float(valid_ma.iloc[-1])
        elif "total_matched_val" in tail_sorted.columns:
            valid_v = pd.to_numeric(tail_sorted["total_matched_val"], errors="coerce").dropna()
            if not valid_v.empty:
                ma20_val = float(valid_v.tail(20).mean())

        if "realized_vol_20d" in tail_sorted.columns:
            valid_rv = tail_sorted["realized_vol_20d"].dropna()
            if not valid_rv.empty:
                latest_rvol_20d = float(valid_rv.iloc[-1])

    rel_liq: Optional[float] = None
    log_rel_liq: Optional[float] = None
    signed_liq: Optional[float] = None
    if _is_finite(tmv) and ma20_val and ma20_val > 0 and float(tmv) > 0:
        rel_liq = float(tmv) / ma20_val
        log_rel_liq = math.log(rel_liq)
        liq_pos = math.log1p(rel_liq)
        if _is_finite(idx_chg) and ad_breadth_pct is not None:
            dir_raw = 0.6 * float(idx_chg) + 0.4 * ad_breadth_pct
            signed_liq = math.tanh(1.2 * dir_raw) * liq_pos
        elif _is_finite(idx_chg):
            signed_liq = math.tanh(1.2 * float(idx_chg)) * liq_pos

    vol_stress_proxy: Optional[float] = (
        latest_rvol_20d / math.sqrt(252.0) if latest_rvol_20d is not None else None
    )

    live_foreign_net_val: Optional[float] = None
    live_foreign_ratio: Optional[float] = None
    if latest_stream_foreign is not None and not latest_stream_foreign.empty:
        fn_series = pd.to_numeric(
            latest_stream_foreign.get("foreign_net_val"), errors="coerce"
        ).dropna()
        if not fn_series.empty:
            live_foreign_net_val = float(fn_series.sum())
            if _is_finite(tmv) and float(tmv) > 0:
                live_foreign_ratio = live_foreign_net_val / float(tmv)
    else:
        limitations.append(
            "Chưa đủ bản ghi WebSocket foreign_room trong phiên; Trụ cột Dòng tiền sử dụng "
            "tín hiệu độ rộng nội phiên làm đại diện tạm thời."
        )

    z_b = calibration.compute_zscore("ad_breadth_pct", ad_breadth_pct)
    s_breadth = zscore_to_score_0_100(z_b, invert=False) if z_b is not None else float("nan")

    z_li = calibration.compute_zscore("log_rel_liquidity", log_rel_liq)
    s_liq_int = zscore_to_score_0_100(z_li, invert=False) if z_li is not None else float("nan")

    z_lc = calibration.compute_zscore("signed_liquidity_signal", signed_liq)
    s_liq_conf = zscore_to_score_0_100(z_lc, invert=False) if z_lc is not None else float("nan")

    z_v = calibration.compute_zscore("volatility_stress_raw", vol_stress_proxy)
    s_vol = zscore_to_score_0_100(z_v, invert=True) if z_v is not None else float("nan")

    z_fn = calibration.compute_zscore("core30_foreign_net_ratio", live_foreign_ratio)
    if z_fn is not None and z_b is not None:
        s_cf = zscore_to_score_0_100(0.70 * z_b + 0.30 * z_fn, invert=False)
    elif z_fn is not None:
        s_cf = zscore_to_score_0_100(z_fn, invert=False)
    elif z_b is not None:
        s_cf = s_breadth
    else:
        s_cf = float("nan")

    pulse = _compute_weighted_pulse(s_breadth, s_liq_conf, s_vol, s_cf)
    r_code, r_label, r_color = classify_market_regime(pulse)

    snapshot_row: Dict[str, Any] = {
        "timestamp_vn": latest_stream_index.get("timestamp_vn"),
        "trading_date": latest_stream_index.get("trading_date"),
        "session_status": latest_stream_index.get("session_status"),
        "data_source": latest_stream_index.get("data_source"),
        "index_code": latest_stream_index.get("symbol_or_index") or "VNINDEX",
        "index_value": idx_val,
        "index_change_pct": idx_chg,
        "daily_return_pct": idx_chg,
        "advancers_count": adv,
        "decliners_count": dec,
        "unchanged_count": unc,
        "ceiling_count": ceil,
        "floor_count": flr,
        "advance_ratio": advance_ratio,
        "ad_breadth_pct": ad_breadth_pct,
        "breadth_divergence": breadth_divergence,
        "total_matched_val": tmv,
        "matched_val_ma20": ma20_val,
        "relative_liquidity_val": rel_liq,
        "realized_vol_20d": latest_rvol_20d,
        "core30_foreign_net_val": live_foreign_net_val,
        "core30_foreign_net_ratio": live_foreign_ratio,
        "breadth_score": s_breadth,
        "liquidity_intensity_score": s_liq_int,
        "liquidity_confirm_score": s_liq_conf,
        "volatility_stability_score": s_vol,
        "cashflow_score": s_cf,
        "market_pulse_score": pulse,
        "regime_code": r_code,
        "regime_label_vi": r_label,
        "regime_color": r_color,
    }

    alerts = evaluate_daily_alerts(snapshot_row, calibration)
    narrative = generate_market_narrative(snapshot_row, alerts)

    return {
        "snapshot": snapshot_row,
        "alerts": [a.to_dict() for a in alerts],
        "narrative": narrative,
        "intraday_limitations": limitations,
    }