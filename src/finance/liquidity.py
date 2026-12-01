"""
Trụ cột 2: Thanh khoản toàn sàn HOSE (Liquidity Pulse — Pure Functions).

Cơ sở tài chính:
- Giá trị giao dịch tuyệt đối (tỷ đồng) biến thiên theo quy mô thị trường từng giai đoạn;
  tỷ số thanh khoản tương đối so với trung bình trượt 20 phiên (`relative_liquidity_val`)
  và dạng logarit (`log_rel_liquidity`) khử độ lệch phải, đối xứng quanh 0.
- Thanh khoản cao chỉ là tín hiệu tích cực khi đồng thuận với lực cầu đẩy giá; ngược lại
  giảm điểm kèm thanh khoản bùng nổ là áp lực phân phối/bán tháo.
"""

from __future__ import annotations

import numpy as np
import pandas as pd

from src.finance.volatility import compute_clean_daily_return_pct


def _safe_divide(numerator: pd.Series, denominator: pd.Series) -> pd.Series:
    denom = denominator.where(denominator > 0, np.nan)
    return (numerator / denom).replace([np.inf, -np.inf], np.nan)


def compute_liquidity_indicators(
    index_df: pd.DataFrame,
    ma_window: int = 20,
) -> pd.DataFrame:
    """
    Tính bộ chỉ báo Thanh khoản toàn sàn HOSE (Trụ cột 2).

    Công thức `signed_liquidity_signal` (Thanh khoản xác nhận theo chiều thị trường):
      1. Sử dụng tỷ suất sinh lời ngày đã chuẩn hóa đơn vị (%) `clean_ret_pct` để tránh
         lỗi lệch hệ số 1/100 từ API nguồn giai đoạn 2023–2024.
      2. Tính chỉ báo chiều thị trường tổng hợp `dir_raw`:
         - Nếu có đủ `clean_ret_pct` (%) và `ad_breadth_pct` hợp lệ ([-1, 1]):
           `dir_raw = 0.6 * clean_ret_pct + 0.4 * ad_breadth_pct`
         - Nếu chỉ có `clean_ret_pct`: `dir_raw = clean_ret_pct`
      3. `signed_liquidity_signal = tanh(1.2 * dir_raw) * ln(1 + relative_liquidity_val)`:
         bảo toàn tính đơn điệu tài chính trên mọi trạng thái thị trường.
    """
    if ma_window < 5:
        raise ValueError(f"ma_window phải >= 5, nhận được: {ma_window}")

    df = index_df.copy()
    if "trading_date" in df.columns:
        df = df.sort_values("trading_date").reset_index(drop=True)

    output_cols = [
        "matched_val_ma20",
        "matched_vol_ma20",
        "relative_liquidity_val",
        "relative_liquidity_vol",
        "log_rel_liquidity",
        "putthrough_share",
        "signed_liquidity_signal",
    ]
    if df.empty:
        for col in output_cols:
            df[col] = pd.Series(dtype="float64")
        return df

    val = pd.to_numeric(df.get("total_matched_val"), errors="coerce")
    vol = pd.to_numeric(df.get("total_matched_vol"), errors="coerce")
    pt_val = pd.to_numeric(df.get("total_putthrough_val"), errors="coerce")

    val_positive = val.where(val > 0, np.nan)
    vol_positive = vol.where(vol > 0, np.nan)

    matched_val_ma20 = val_positive.rolling(window=ma_window, min_periods=5).mean()
    matched_vol_ma20 = vol_positive.rolling(window=ma_window, min_periods=5).mean()

    rel_val = _safe_divide(val_positive, matched_val_ma20)
    rel_vol = _safe_divide(vol_positive, matched_vol_ma20)

    log_rel_liq = pd.Series(
        np.where(rel_val > 0, np.log(rel_val.where(rel_val > 0)), np.nan),
        index=df.index,
        dtype="float64",
    ).replace([np.inf, -np.inf], np.nan)

    total_all_val = val_positive.fillna(0.0) + pt_val.where(pt_val >= 0, np.nan)
    putthrough_share = _safe_divide(pt_val.where(pt_val >= 0, np.nan), total_all_val)

    # Dùng tỷ suất sinh lời ngày đã chuẩn hóa đơn vị (%) thay vì index_change_pct thô
    if "daily_return_pct" in df.columns:
        idx_chg = pd.to_numeric(df["daily_return_pct"], errors="coerce")
    else:
        idx_chg = compute_clean_daily_return_pct(df)

    if "ad_breadth_pct" in df.columns:
        breadth_pct = pd.to_numeric(df["ad_breadth_pct"], errors="coerce")
    elif "advancers_count" in df.columns and "decliners_count" in df.columns:
        adv = pd.to_numeric(df["advancers_count"], errors="coerce")
        dec = pd.to_numeric(df["decliners_count"], errors="coerce")
        suspicious_zero = (adv == 0) & (dec >= 30) & (idx_chg.isna() | (idx_chg > -6.0))
        breadth_pct = _safe_divide(adv - dec, adv + dec).where(~suspicious_zero, np.nan)
    else:
        breadth_pct = pd.Series(np.nan, index=df.index, dtype="float64")

    has_both = idx_chg.notna() & breadth_pct.notna()
    dir_raw = pd.Series(np.nan, index=df.index, dtype="float64")
    dir_raw = dir_raw.mask(has_both, 0.6 * idx_chg + 0.4 * breadth_pct)
    dir_raw = dir_raw.mask((~has_both) & idx_chg.notna(), idx_chg)
    dir_raw = dir_raw.mask((~has_both) & idx_chg.isna() & breadth_pct.notna(), breadth_pct)

    direction_weight = np.tanh(1.2 * dir_raw)
    liquidity_intensity_pos = pd.Series(
        np.where(rel_val > 0, np.log1p(rel_val.where(rel_val > 0)), np.nan),
        index=df.index,
        dtype="float64",
    )
    signed_liquidity_signal = (direction_weight * liquidity_intensity_pos).replace(
        [np.inf, -np.inf], np.nan
    )

    df["matched_val_ma20"] = matched_val_ma20
    df["matched_vol_ma20"] = matched_vol_ma20
    df["relative_liquidity_val"] = rel_val
    df["relative_liquidity_vol"] = rel_vol
    df["log_rel_liquidity"] = log_rel_liq
    df["putthrough_share"] = putthrough_share
    df["signed_liquidity_signal"] = signed_liquidity_signal

    return df