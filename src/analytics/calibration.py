"""
Hiệu chuẩn thống kê trên tập nền cố định 3 năm (Baseline Calibration — No Look-Ahead Bias).

Nguyên tắc thống kê bắt buộc:
- Mọi tham số chuẩn hóa (`mean`, `std`, phân vị `p05..p95`) CHỈ được ước lượng trên
  khoảng nền cố định `2023-11-01 <= trading_date <= 2026-11-01`.
- Tập nối tiếp (`>= 2026-11-02`) và dữ liệu WebSocket trong phiên đều được chấm điểm
  ngoài mẫu (out-of-sample) bằng đúng bộ tham số này để tránh rò rỉ dữ liệu tương lai.
- Dùng trực tiếp `math.erf` chuẩn của Python để tính hàm phân phối chuẩn tắc (CDF),
  không cần cài thêm `scipy`.
"""

from __future__ import annotations

import json
import math
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, Optional, Sequence, Tuple

import numpy as np
import pandas as pd

from src.providers.base import format_timestamp_vn, now_vn

CALIBRATED_METRICS: Tuple[str, ...] = (
    "ad_breadth_pct",
    "log_rel_liquidity",
    "relative_liquidity_val",
    "signed_liquidity_signal",
    "volatility_stress_raw",
    "intraday_range_pct",
    "realized_vol_20d",
    "money_flow_balance",
    "core30_foreign_net_ratio",
    "ceiling_count",
    "floor_count",
)


@dataclass(frozen=True)
class MetricStats:
    """Tập tham số thống kê mô tả và phân vị cho một chỉ báo trên tập nền 3 năm."""

    mean: float
    std: float
    p05: float
    p10: float
    p25: float
    p50: float
    p75: float
    p90: float
    p95: float
    count: int

    def to_dict(self) -> Dict[str, Any]:
        return {
            "mean": round(self.mean, 6),
            "std": round(self.std, 6),
            "p05": round(self.p05, 6),
            "p10": round(self.p10, 6),
            "p25": round(self.p25, 6),
            "p50": round(self.p50, 6),
            "p75": round(self.p75, 6),
            "p90": round(self.p90, 6),
            "p95": round(self.p95, 6),
            "count": int(self.count),
        }

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "MetricStats":
        return cls(
            mean=float(data["mean"]),
            std=float(data["std"]),
            p05=float(data["p05"]),
            p10=float(data["p10"]),
            p25=float(data["p25"]),
            p50=float(data["p50"]),
            p75=float(data["p75"]),
            p90=float(data["p90"]),
            p95=float(data["p95"]),
            count=int(data["count"]),
        )


@dataclass
class BaselineCalibration:
    """Bộ tham số hiệu chuẩn đóng băng trên cửa sổ nền 3 năm (`2023-11-01..2026-11-01`)."""

    baseline_start_date: str
    baseline_end_date: str
    baseline_sessions: int
    fitted_at_vn: str
    metrics: Dict[str, MetricStats] = field(default_factory=dict)

    def get_metric(self, name: str) -> Optional[MetricStats]:
        return self.metrics.get(name)

    def compute_zscore(self, metric_name: str, value: Any) -> Optional[float]:
        """Tính Z-score an toàn của một quan sát so với phân phối tập nền 3 năm."""
        if value is None or pd.isna(value):
            return None
        stats = self.metrics.get(metric_name)
        if stats is None or stats.count < 2:
            return None
        val_f = float(value)
        if math.isnan(val_f) or math.isinf(val_f):
            return None
        if stats.std <= 1e-12:
            return 0.0
        return (val_f - stats.mean) / stats.std

    def to_dict(self) -> Dict[str, Any]:
        return {
            "baseline_start_date": self.baseline_start_date,
            "baseline_end_date": self.baseline_end_date,
            "baseline_sessions": int(self.baseline_sessions),
            "fitted_at_vn": self.fitted_at_vn,
            "no_lookahead_policy": (
                "Mọi tham số trung bình, độ lệch chuẩn và phân vị chỉ ước lượng trong "
                f"[{self.baseline_start_date}, {self.baseline_end_date}]."
            ),
            "metrics": {name: stats.to_dict() for name, stats in self.metrics.items()},
        }

    @classmethod
    def from_dict(cls, payload: Dict[str, Any]) -> "BaselineCalibration":
        metrics = {
            name: MetricStats.from_dict(m_dict)
            for name, m_dict in payload.get("metrics", {}).items()
        }
        return cls(
            baseline_start_date=str(payload["baseline_start_date"]),
            baseline_end_date=str(payload["baseline_end_date"]),
            baseline_sessions=int(payload["baseline_sessions"]),
            fitted_at_vn=str(payload.get("fitted_at_vn", "")),
            metrics=metrics,
        )

    def save_json(self, output_path: Path) -> Path:
        """Lưu tham số hiệu chuẩn ra tệp JSON UTF-8 phục vụ kiểm chứng & tái lập."""
        path = Path(output_path)
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("w", encoding="utf-8") as fh:
            json.dump(self.to_dict(), fh, ensure_ascii=False, indent=2)
        return path

    @classmethod
    def load_json(cls, input_path: Path) -> "BaselineCalibration":
        """Đọc bộ tham số hiệu chuẩn từ tệp JSON đã lưu."""
        with Path(input_path).open("r", encoding="utf-8") as fh:
            payload = json.load(fh)
        return cls.from_dict(payload)


def zscore_to_score_0_100(
    z: float,
    invert: bool = False,
    clip_z: float = 3.0,
) -> float:
    """
    Chuyển đổi Z-score sang thang điểm [0, 100] bằng hàm phân phối chuẩn tắc (CDF):
      `score = 0.5 * (1 + erf(z_eff / sqrt(2))) * 100.0`

    - `invert=True` dùng cho chỉ báo cực tính ngược (vd: biến động càng thấp điểm càng cao).
    - `clip_z=3.0` chặn ngoại lai cực đoan (tương ứng dải ~[0.13, 99.87]).
    """
    if z is None or math.isnan(float(z)) or math.isinf(float(z)):
        return float("nan")
    z_eff = -float(z) if invert else float(z)
    z_clipped = max(-abs(clip_z), min(abs(clip_z), z_eff))
    cdf = 0.5 * (1.0 + math.erf(z_clipped / math.sqrt(2.0)))
    return round(cdf * 100.0, 2)


def fit_baseline_calibration(
    features_df: pd.DataFrame,
    start_date: str,
    end_date: str,
    metric_names: Sequence[str] = CALIBRATED_METRICS,
) -> BaselineCalibration:
    """
    Ước lượng bộ tham số thống kê trên đúng tập nền cố định `[start_date, end_date]`.
    Không bao giờ sử dụng các phiên sau `end_date` (No Look-Ahead Bias).
    """
    if "trading_date" not in features_df.columns:
        raise ValueError("features_df bắt buộc phải có cột `trading_date`.")

    dates_str = features_df["trading_date"].astype(str)
    mask = (dates_str >= str(start_date)) & (dates_str <= str(end_date))
    baseline_df = features_df.loc[mask].copy()

    if baseline_df.empty:
        raise ValueError(
            f"Không tìm thấy dữ liệu nào trong cửa sổ nền [{start_date} .. {end_date}]."
        )

    metrics_dict: Dict[str, MetricStats] = {}
    for col in metric_names:
        if col not in baseline_df.columns:
            continue
        series = (
            pd.to_numeric(baseline_df[col], errors="coerce")
            .replace([np.inf, -np.inf], np.nan)
            .dropna()
        )
        if series.empty:
            continue

        arr = series.to_numpy(dtype="float64")
        std_val = float(np.std(arr, ddof=1)) if len(arr) > 1 else 0.0
        q05, q10, q25, q50, q75, q90, q95 = np.percentile(
            arr, [5, 10, 25, 50, 75, 90, 95]
        )
        metrics_dict[col] = MetricStats(
            mean=float(np.mean(arr)),
            std=std_val,
            p05=float(q05),
            p10=float(q10),
            p25=float(q25),
            p50=float(q50),
            p75=float(q75),
            p90=float(q90),
            p95=float(q95),
            count=int(len(arr)),
        )

    return BaselineCalibration(
        baseline_start_date=str(start_date),
        baseline_end_date=str(end_date),
        baseline_sessions=int(baseline_df["trading_date"].nunique()),
        fitted_at_vn=format_timestamp_vn(now_vn()),
        metrics=metrics_dict,
    )