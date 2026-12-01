"""
Bộ sinh cảnh báo định lượng dựa trên phân vị lịch sử 3 năm (BaselineCalibration).

Mọi ngưỡng cảnh báo đều trích xuất trực tiếp từ `BaselineCalibration` (p10, p90, p95)
hoặc quy tắc tài chính định nghĩa tường minh — không đặt ngưỡng cảm tính.
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Any, Dict, List, Mapping, Optional

from src.analytics.calibration import BaselineCalibration

SEVERITY_ORDER: Dict[str, int] = {"HIGH": 0, "MEDIUM": 1, "INFO": 2}


@dataclass(frozen=True)
class MarketAlert:
    """Một cảnh báo định lượng có truy vết ngưỡng thống kê gốc."""

    code: str
    severity: str  # "HIGH" | "MEDIUM" | "INFO"
    pillar: str
    title: str
    detail: str
    metric_value: Optional[float]
    threshold_ref: str

    def to_dict(self) -> Dict[str, Any]:
        return {
            "code": self.code,
            "severity": self.severity,
            "pillar": self.pillar,
            "title": self.title,
            "detail": self.detail,
            "metric_value": self.metric_value,
            "threshold_ref": self.threshold_ref,
        }


def _to_finite_float(value: Any) -> Optional[float]:
    if value is None:
        return None
    try:
        f_val = float(value)
    except (TypeError, ValueError):
        return None
    if math.isnan(f_val) or math.isinf(f_val):
        return None
    return f_val


def evaluate_daily_alerts(
    row: Mapping[str, Any],
    calibration: BaselineCalibration,
) -> List[MarketAlert]:
    """
    Đánh giá 6 nhóm cảnh báo định lượng cho 1 phiên giao dịch (hoặc snapshot trong phiên).
    """
    alerts: List[MarketAlert] = []

    idx_chg = _to_finite_float(row.get("daily_return_pct"))
    if idx_chg is None:
        idx_chg = _to_finite_float(row.get("index_change_pct"))
    ad_breadth = _to_finite_float(row.get("ad_breadth_pct"))
    adv_ratio = _to_finite_float(row.get("advance_ratio"))

    # ------------------------------------------------------------------
    # Nhóm 1: Phân kỳ độ rộng ("Xanh vỏ đỏ lòng" / "Đỏ vỏ xanh lòng")
    # ------------------------------------------------------------------
    div_label = str(row.get("breadth_divergence") or "ALIGNED").strip().upper()
    if div_label == "GREEN_OUTSIDE_RED_INSIDE":
        alerts.append(
            MarketAlert(
                code="BREADTH_GREEN_OUTSIDE_RED_INSIDE",
                severity="HIGH",
                pillar="breadth",
                title="Phân kỳ tiêu cực: Xanh vỏ đỏ lòng",
                detail=(
                    f"VN-Index tăng {idx_chg:+.2f}% nhưng độ rộng A–D âm ({ad_breadth:+.2f}, "
                    f"tỷ trọng mã tăng {adv_ratio * 100:.1f}%): điểm số bị kéo bởi nhóm trụ "
                    "trong khi phần lớn cổ phiếu HOSE giảm giá."
                    if idx_chg is not None and ad_breadth is not None and adv_ratio is not None
                    else "Chỉ số tăng điểm nhưng độ rộng toàn sàn suy yếu rõ rệt."
                ),
                metric_value=round(ad_breadth, 4) if ad_breadth is not None else None,
                threshold_ref="index_change_pct >= +0.30% & (ad_breadth_pct <= -0.15 | advance_ratio < 0.40)",
            )
        )
    elif div_label == "RED_OUTSIDE_GREEN_INSIDE":
        alerts.append(
            MarketAlert(
                code="BREADTH_RED_OUTSIDE_GREEN_INSIDE",
                severity="MEDIUM",
                pillar="breadth",
                title="Phân kỳ tích cực: Đỏ vỏ xanh lòng",
                detail=(
                    f"VN-Index giảm {idx_chg:+.2f}% nhưng độ rộng A–D dương ({ad_breadth:+.2f}, "
                    f"tỷ trọng mã tăng {adv_ratio * 100:.1f}%): áp lực giảm tập trung ở một số trụ "
                    "trong khi đa số cổ phiếu vẫn giữ sắc xanh."
                    if idx_chg is not None and ad_breadth is not None and adv_ratio is not None
                    else "Chỉ số giảm điểm nhưng số lượng mã tăng áp đảo toàn sàn."
                ),
                metric_value=round(ad_breadth, 4) if ad_breadth is not None else None,
                threshold_ref="index_change_pct <= -0.30% & (ad_breadth_pct >= +0.15 | advance_ratio > 0.55)",
            )
        )

    # ------------------------------------------------------------------
    # Nhóm 2 & 3: Thanh khoản đột biến (>= p90) & Cạn kiệt thanh khoản (<= p10)
    # ------------------------------------------------------------------
    rel_liq = _to_finite_float(row.get("relative_liquidity_val"))
    liq_stats = calibration.get_metric("relative_liquidity_val")
    if rel_liq is not None and liq_stats is not None:
        if rel_liq >= liq_stats.p90:
            if idx_chg is not None and idx_chg < 0:
                alerts.append(
                    MarketAlert(
                        code="LIQUIDITY_SURGE_DISTRIBUTION",
                        severity="HIGH",
                        pillar="liquidity",
                        title="Thanh khoản đột biến kèm giảm điểm (Áp lực phân phối)",
                        detail=(
                            f"GTGD khớp lệnh gấp {rel_liq:.2f}x MA20 (vượt phân vị 90% nền 3 năm = "
                            f"{liq_stats.p90:.2f}x) trong khi VN-Index giảm {idx_chg:+.2f}%."
                        ),
                        metric_value=round(rel_liq, 4),
                        threshold_ref=f"relative_liquidity_val >= p90 ({liq_stats.p90:.2f}x) & return < 0",
                    )
                )
            else:
                chg_text = f"{idx_chg:+.2f}%" if idx_chg is not None else "tích cực"
                alerts.append(
                    MarketAlert(
                        code="LIQUIDITY_SURGE_BULLISH",
                        severity="INFO",
                        pillar="liquidity",
                        title="Bùng nổ thanh khoản xác nhận cầu đẩy giá",
                        detail=(
                            f"GTGD khớp lệnh gấp {rel_liq:.2f}x MA20 (vượt p90 = {liq_stats.p90:.2f}x) "
                            f"đồng thuận với diễn biến chỉ số ({chg_text})."
                        ),
                        metric_value=round(rel_liq, 4),
                        threshold_ref=f"relative_liquidity_val >= p90 ({liq_stats.p90:.2f}x) & return >= 0",
                    )
                )
        elif rel_liq <= liq_stats.p10:
            alerts.append(
                MarketAlert(
                    code="LIQUIDITY_DRY_UP",
                    severity="MEDIUM",
                    pillar="liquidity",
                    title="Cạn kiệt thanh khoản toàn sàn",
                    detail=(
                        f"GTGD khớp lệnh chỉ bằng {rel_liq:.2f}x MA20 (thấp hơn phân vị 10% "
                        f"nền 3 năm = {liq_stats.p10:.2f}x), phản ánh tâm lý thận trọng/chờ đợi."
                    ),
                    metric_value=round(rel_liq, 4),
                    threshold_ref=f"relative_liquidity_val <= p10 ({liq_stats.p10:.2f}x)",
                )
            )

    # ------------------------------------------------------------------
    # Nhóm 4: Sốc biến động (intraday_range_pct >= p90 hoặc realized_vol_20d >= p90)
    # ------------------------------------------------------------------
    intraday_rng = _to_finite_float(row.get("intraday_range_pct"))
    rvol_20d = _to_finite_float(row.get("realized_vol_20d"))
    rng_stats = calibration.get_metric("intraday_range_pct")
    rvol_stats = calibration.get_metric("realized_vol_20d")

    rng_breach = (
        intraday_rng is not None and rng_stats is not None and intraday_rng >= rng_stats.p90
    )
    rvol_breach = (
        rvol_20d is not None and rvol_stats is not None and rvol_20d >= rvol_stats.p90
    )
    if rng_breach or rvol_breach:
        parts: List[str] = []
        refs: List[str] = []
        is_extreme = False
        if rng_breach and rng_stats is not None and intraday_rng is not None:
            parts.append(f"biên độ nội phiên {intraday_rng:.2f}% (p90={rng_stats.p90:.2f}%)")
            refs.append(f"intraday_range_pct >= p90 ({rng_stats.p90:.2f}%)")
            if intraday_rng >= rng_stats.p95:
                is_extreme = True
        if rvol_breach and rvol_stats is not None and rvol_20d is not None:
            parts.append(f"biến động 20 phiên {rvol_20d:.2f}%/năm (p90={rvol_stats.p90:.2f}%)")
            refs.append(f"realized_vol_20d >= p90 ({rvol_stats.p90:.2f}%)")
            if rvol_20d >= rvol_stats.p95:
                is_extreme = True

        alerts.append(
            MarketAlert(
                code="VOLATILITY_SHOCK",
                severity="HIGH" if (is_extreme or (rng_breach and rvol_breach)) else "MEDIUM",
                pillar="volatility",
                title="Cảnh báo sốc biến động chỉ số VN-Index",
                detail="Mức rung lắc vượt ngưỡng cao lịch sử 3 năm: " + "; ".join(parts) + ".",
                metric_value=round(intraday_rng if rng_breach else rvol_20d, 4),  # type: ignore[arg-type]
                threshold_ref=" | ".join(refs),
            )
        )

    # ------------------------------------------------------------------
    # Nhóm 5: Áp lực khối ngoại bất thường (<= p10, >= p90, hoặc chuỗi >= 5 phiên)
    # ------------------------------------------------------------------
    fn_ratio = _to_finite_float(row.get("core30_foreign_net_ratio"))
    fn_val = _to_finite_float(row.get("core30_foreign_net_val"))
    fn_streak = _to_finite_float(row.get("foreign_net_streak"))
    fn_stats = calibration.get_metric("core30_foreign_net_ratio")

    if fn_ratio is not None and fn_stats is not None:
        val_bil = f" ({fn_val / 1e9:+,.1f} tỷ VNĐ)" if fn_val is not None else ""
        if fn_ratio <= fn_stats.p10:
            alerts.append(
                MarketAlert(
                    code="FOREIGN_HEAVY_SELLING",
                    severity="HIGH",
                    pillar="cashflow",
                    title="Khối ngoại bán ròng mạnh bất thường (rổ Core 30)",
                    detail=(
                        f"Tỷ trọng bán ròng khối ngoại đạt {fn_ratio * 100:.2f}% GTGD toàn sàn"
                        f"{val_bil}, thấp hơn ngưỡng p10 nền 3 năm ({fn_stats.p10 * 100:.2f}%)."
                    ),
                    metric_value=round(fn_ratio, 6),
                    threshold_ref=f"core30_foreign_net_ratio <= p10 ({fn_stats.p10 * 100:.2f}%)",
                )
            )
        elif fn_ratio >= fn_stats.p90:
            alerts.append(
                MarketAlert(
                    code="FOREIGN_HEAVY_BUYING",
                    severity="INFO",
                    pillar="cashflow",
                    title="Khối ngoại mua ròng mạnh bất thường (rổ Core 30)",
                    detail=(
                        f"Tỷ trọng mua ròng khối ngoại đạt {fn_ratio * 100:+.2f}% GTGD toàn sàn"
                        f"{val_bil}, vượt ngưỡng p90 nền 3 năm ({fn_stats.p90 * 100:+.2f}%)."
                    ),
                    metric_value=round(fn_ratio, 6),
                    threshold_ref=f"core30_foreign_net_ratio >= p90 ({fn_stats.p90 * 100:+.2f}%)",
                )
            )

    if fn_streak is not None and abs(fn_streak) >= 5:
        streak_int = int(round(fn_streak))
        if streak_int <= -5:
            alerts.append(
                MarketAlert(
                    code="FOREIGN_SELL_STREAK",
                    severity="MEDIUM",
                    pillar="cashflow",
                    title=f"Chuỗi khối ngoại bán ròng {abs(streak_int)} phiên liên tiếp",
                    detail=(
                        f"Khối ngoại đã duy trì bán ròng rổ Core 30 trong {abs(streak_int)} phiên "
                        "liên tiếp, tạo áp lực cung bền bỉ lên nhóm cổ phiếu trụ."
                    ),
                    metric_value=float(streak_int),
                    threshold_ref="foreign_net_streak <= -5 phiên",
                )
            )
        else:
            alerts.append(
                MarketAlert(
                    code="FOREIGN_BUY_STREAK",
                    severity="INFO",
                    pillar="cashflow",
                    title=f"Chuỗi khối ngoại mua ròng {streak_int} phiên liên tiếp",
                    detail=(
                        f"Khối ngoại duy trì mua ròng rổ Core 30 suốt {streak_int} phiên liên tiếp, "
                        "củng cố lực đỡ cho nhóm vốn hóa lớn."
                    ),
                    metric_value=float(streak_int),
                    threshold_ref="foreign_net_streak >= +5 phiên",
                )
            )

    # ------------------------------------------------------------------
    # Nhóm 6: Cực trị mã trần / mã sàn toàn sàn (>= p95)
    # ------------------------------------------------------------------
    floor_cnt = _to_finite_float(row.get("floor_count"))
    ceil_cnt = _to_finite_float(row.get("ceiling_count"))
    flr_stats = calibration.get_metric("floor_count")
    ceil_stats = calibration.get_metric("ceiling_count")

    if (
        floor_cnt is not None
        and flr_stats is not None
        and floor_cnt > 0
        and floor_cnt >= flr_stats.p95
    ):
        alerts.append(
            MarketAlert(
                code="EXTREME_FLOOR_PANIC",
                severity="HIGH",
                pillar="breadth",
                title="Cảnh báo hoảng loạn: Số mã giảm sàn cực đại",
                detail=(
                    f"Toàn sàn HOSE ghi nhận {int(round(floor_cnt))} mã giảm kịch sàn, "
                    f"vượt ngưỡng phân vị 95% nền 3 năm ({flr_stats.p95:.1f} mã)."
                ),
                metric_value=floor_cnt,
                threshold_ref=f"floor_count >= p95 ({flr_stats.p95:.1f} mã)",
            )
        )

    if (
        ceil_cnt is not None
        and ceil_stats is not None
        and ceil_cnt > 0
        and ceil_cnt >= ceil_stats.p95
    ):
        alerts.append(
            MarketAlert(
                code="EXTREME_CEILING_EUPHORIA",
                severity="MEDIUM",
                pillar="breadth",
                title="Hưng phấn lan tỏa cực độ: Số mã tăng trần vượt ngưỡng p95",
                detail=(
                    f"Toàn sàn HOSE có {int(round(ceil_cnt))} mã tăng kịch trần, "
                    f"vượt ngưỡng phân vị 95% nền 3 năm ({ceil_stats.p95:.1f} mã)."
                ),
                metric_value=ceil_cnt,
                threshold_ref=f"ceiling_count >= p95 ({ceil_stats.p95:.1f} mã)",
            )
        )

    alerts.sort(key=lambda a: (SEVERITY_ORDER.get(a.severity, 9), a.code))
    return alerts