"""
Trụ cột 1: Độ rộng thị trường toàn sàn HOSE (Market Breadth — Pure Functions).

Chức năng:
- Định lượng sức khỏe nội tại của toàn sàn HOSE thông qua tỷ trọng mã tăng/giảm,
  hiệu số Advance–Decline (A–D), đường A–D tích lũy và cực trị trần/sàn.
- Kiểm soát chất lượng độ rộng nguồn: tự động nhận diện các phiên bị thiếu trường
  `totalAdvanceStock` từ API nguồn (`advancers_count == 0` trong khi `decliners_count >= 30`
  và chỉ số không sập kịch biên độ) để tránh làm lệch đường nền thống kê.
- Phát hiện hiện tượng phân kỳ chỉ số ("Xanh vỏ đỏ lòng" / "Đỏ vỏ xanh lòng").
"""

from __future__ import annotations

import numpy as np
import pandas as pd


def _safe_divide(numerator: pd.Series, denominator: pd.Series) -> pd.Series:
    """Phép chia an toàn trên Series: mẫu số <= 0 hoặc NaN trả về NaN."""
    denom = denominator.where(denominator > 0, np.nan)
    result = numerator / denom
    return result.replace([np.inf, -np.inf], np.nan)


def compute_breadth_indicators(index_df: pd.DataFrame) -> pd.DataFrame:
    """
    Tính bộ chỉ báo Độ rộng thị trường (Trụ cột 1) từ DataFrame `index_daily`.

    Các cột bổ sung:
      - `breadth_data_valid`: Cờ bool đánh dấu bản ghi có dữ liệu độ rộng hợp lệ.
      - `total_active_stocks`: Tổng số mã tham gia giao dịch (tăng + giảm + đứng giá).
      - `advance_ratio`: Tỷ trọng mã tăng trong tổng mã hoạt động, thuộc [0, 1].
      - `ad_net`: Hiệu số A–D (`advancers_count - decliners_count`).
      - `ad_breadth_pct`: Tín hiệu cốt lõi Trụ cột 1 = `(A - D) / (A + D)`, thuộc [-1, 1].
      - `ad_line`: Đường Advance–Decline tích lũy theo thời gian trên các phiên hợp lệ.
      - `ad_breadth_ma5`: Trung bình trượt 5 phiên của `ad_breadth_pct`.
      - `ceiling_ratio`, `floor_ratio`, `extreme_net_pct`: Tỷ trọng cực trị trần/sàn.
      - `breadth_divergence`: Nhãn phân kỳ (`GREEN_OUTSIDE_RED_INSIDE`,
        `RED_OUTSIDE_GREEN_INSIDE`, `ALIGNED`).
    """
    df = index_df.copy()
    if "trading_date" in df.columns:
        df = df.sort_values("trading_date").reset_index(drop=True)

    output_cols = [
        "breadth_data_valid",
        "total_active_stocks",
        "advance_ratio",
        "ad_net",
        "ad_breadth_pct",
        "ad_line",
        "ad_breadth_ma5",
        "ceiling_ratio",
        "floor_ratio",
        "extreme_net_pct",
        "breadth_divergence",
    ]
    if df.empty:
        for col in output_cols:
            if col == "breadth_divergence":
                df[col] = pd.Series(dtype="object")
            elif col == "breadth_data_valid":
                df[col] = pd.Series(dtype="bool")
            else:
                df[col] = pd.Series(dtype="float64")
        return df

    adv = pd.to_numeric(df.get("advancers_count"), errors="coerce")
    dec = pd.to_numeric(df.get("decliners_count"), errors="coerce")
    unc = pd.to_numeric(df.get("unchanged_count"), errors="coerce").fillna(0.0)
    ceil = pd.to_numeric(df.get("ceiling_count"), errors="coerce").fillna(0.0)
    flr = pd.to_numeric(df.get("floor_count"), errors="coerce").fillna(0.0)
    idx_chg = pd.to_numeric(df.get("index_change_pct"), errors="coerce")

    # Loại trừ các phiên nguồn API trả thiếu totalAdvanceStock (= 0) trong giai đoạn 2023-2024
    # (trên sàn ~395 mã, adv=0 khi dec>=30 và VN-Index không giảm sâu <= -6% là lỗi thiếu dữ liệu nguồn)
    suspicious_zero_adv = (
        (adv == 0) & (dec >= 30) & (idx_chg.isna() | (idx_chg > -6.0))
    )
    valid_breadth = adv.notna() & dec.notna() & (~suspicious_zero_adv)

    total_active = (adv + dec + unc).where(valid_breadth, np.nan)
    ad_sum = (adv + dec).where(valid_breadth, np.nan)
    ad_net = (adv - dec).where(valid_breadth, np.nan)

    advance_ratio = _safe_divide(adv, total_active).where(valid_breadth, np.nan)
    ad_breadth_pct = _safe_divide(ad_net, ad_sum).where(valid_breadth, np.nan)
    ad_line = ad_net.fillna(0.0).cumsum().where(valid_breadth, np.nan)
    ad_breadth_ma5 = (
        ad_breadth_pct.rolling(window=5, min_periods=1).mean().where(valid_breadth, np.nan)
    )

    ceiling_ratio = _safe_divide(ceil, total_active).where(valid_breadth, np.nan)
    floor_ratio = _safe_divide(flr, total_active).where(valid_breadth, np.nan)
    extreme_net_pct = ceiling_ratio - floor_ratio

    # Quy tắc định lượng phát hiện phân kỳ chỉ số – độ rộng (chỉ kích hoạt trên phiên độ rộng hợp lệ)
    green_red = (
        valid_breadth
        & idx_chg.notna()
        & (idx_chg >= 0.30)
        & ((ad_breadth_pct <= -0.15) | (advance_ratio < 0.40))
    )
    red_green = (
        valid_breadth
        & idx_chg.notna()
        & (idx_chg <= -0.30)
        & ((ad_breadth_pct >= 0.15) | (advance_ratio > 0.55))
    )

    divergence = np.select(
        condlist=[green_red, red_green],
        choicelist=["GREEN_OUTSIDE_RED_INSIDE", "RED_OUTSIDE_GREEN_INSIDE"],
        default="ALIGNED",
    )

    df["breadth_data_valid"] = valid_breadth.astype(bool)
    df["total_active_stocks"] = total_active
    df["advance_ratio"] = advance_ratio
    df["ad_net"] = ad_net
    df["ad_breadth_pct"] = ad_breadth_pct
    df["ad_line"] = ad_line
    df["ad_breadth_ma5"] = ad_breadth_ma5
    df["ceiling_ratio"] = ceiling_ratio
    df["floor_ratio"] = floor_ratio
    df["extreme_net_pct"] = extreme_net_pct
    df["breadth_divergence"] = divergence

    return df