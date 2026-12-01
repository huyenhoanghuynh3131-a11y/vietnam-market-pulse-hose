"""
Trụ cột 3: Biến động chỉ số VN-Index (Index Volatility — Pure Functions).

Cơ sở tài chính & kiểm soát chất lượng dữ liệu nguồn SSI API v3:
1. Lỗi lệch hệ số `indexChange` đầu năm 2025 làm sai `index_ref` ở một số phiên.
2. Lỗi thay đổi quy ước đơn vị `indexChangePercentage`: giai đoạn 2023–2024 lưu dạng
   thập phân (vd: 0.004 thay vì 0.40%), còn giai đoạn 2025–2026 lưu dạng phần trăm (0.58%).
3. Hàm `compute_clean_daily_return_pct` tự động nhận diện và chuẩn hóa nhất quán toàn chuỗi
   về đơn vị phần trăm (%) dựa trên đối chiếu chéo với `index_value`, đảm bảo không cần
   gán cứng mốc năm và bảo toàn độ chính xác cho cả `volatility.py` lẫn `liquidity.py`.
"""

from __future__ import annotations

import numpy as np
import pandas as pd

TRADING_DAYS_PER_YEAR: float = 252.0
MAX_PLAUSIBLE_INDEX_DAILY_PCT: float = 10.0
MAX_PLAUSIBLE_INTRADAY_RANGE_PCT: float = 15.0


def compute_clean_daily_return_pct(index_df: pd.DataFrame) -> pd.Series:
    """
    Chuẩn hóa tỷ suất sinh lời ngày (%) của chỉ số VN-Index, tự động khử 2 lỗi nguồn:
      - `index_ref` sai lệch biên độ (> 10%/phiên) ở đầu năm 2025.
      - `index_change_pct` lưu ở dạng thập phân (lệch 1/100) ở giai đoạn 2023–2024.
    """
    if index_df.empty:
        return pd.Series(dtype="float64", index=index_df.index)

    val = pd.to_numeric(index_df.get("index_value"), errors="coerce")
    ref = pd.to_numeric(index_df.get("index_ref"), errors="coerce")
    chg_pct = pd.to_numeric(index_df.get("index_change_pct"), errors="coerce")

    valid_val = val.where(val > 0, np.nan)
    valid_ref = ref.where(ref > 0, np.nan)

    # Nguồn đối chiếu 1: tính trực tiếp từ (index_value / index_ref - 1) * 100 khi hợp lý
    ret_from_ref = ((valid_val / valid_ref) - 1.0) * 100.0
    ret_from_ref = ret_from_ref.where(
        ret_from_ref.abs() <= MAX_PLAUSIBLE_INDEX_DAILY_PCT, np.nan
    )

    # Nguồn đối chiếu 2: tính từ phiên đóng cửa liền trước (bỏ qua nếu nhảy khoảng trống quá xa)
    prev_val = valid_val.shift(1)
    ret_from_prev = ((valid_val / prev_val) - 1.0) * 100.0
    if "trading_date" in index_df.columns:
        dt_series = pd.to_datetime(index_df["trading_date"], errors="coerce")
        gap_days = dt_series.diff().dt.days
        # Cho phép tối đa 12 ngày lịch (bao phủ kỳ nghỉ Tết Nguyên đán) nhưng vẫn chặn > 10%
        ret_from_prev = ret_from_prev.where(gap_days.isna() | (gap_days <= 12), np.nan)
    ret_from_prev = ret_from_prev.where(
        ret_from_prev.abs() <= MAX_PLAUSIBLE_INDEX_DAILY_PCT, np.nan
    )

    proxy_ret = ret_from_ref.combine_first(ret_from_prev)
    plausible_chg = chg_pct.where(
        chg_pct.abs() <= MAX_PLAUSIBLE_INDEX_DAILY_PCT, np.nan
    )

    # Nhận diện bản ghi lưu dạng thập phân (vd: 0.0063 thay vì 0.63%):
    # - |chg_pct| <= 0.10 (trên HOSE biên độ tối đa ±7% -> dạng thập phân luôn <= 0.07)
    # - chg_pct * 100 khớp gần sát với proxy_ret (sai lệch <= 0.15% do làm tròn 3 chữ số)
    #   và gần proxy_ret hơn nhiều so với giữ nguyên chg_pct.
    same_sign_or_zero = (plausible_chg * proxy_ret >= 0) | (plausible_chg == 0)
    err_as_pct = (plausible_chg - proxy_ret).abs()
    err_as_dec = (plausible_chg * 100.0 - proxy_ret).abs()

    is_decimal_scaled = (
        plausible_chg.notna()
        & proxy_ret.notna()
        & same_sign_or_zero
        & (plausible_chg.abs() <= 0.10)
        & (proxy_ret.abs() >= 0.05)
        & (err_as_dec < err_as_pct)
        & (err_as_dec <= 0.15)
    )

    # Trường hợp giá trị thập phân nhỏ bị làm tròn thành 0.000 (vd: 0.04% -> 0.0004 -> 0.0)
    is_truncated_zero_decimal = (
        plausible_chg.notna()
        & proxy_ret.notna()
        & (plausible_chg == 0.0)
        & (proxy_ret.abs() >= 0.02)
        & (proxy_ret.abs() <= 0.50)
    )

    use_proxy = is_decimal_scaled | is_truncated_zero_decimal
    clean_ret = plausible_chg.where(~use_proxy, proxy_ret).combine_first(proxy_ret)
    return clean_ret.replace([np.inf, -np.inf], np.nan)


def compute_volatility_indicators(
    index_df: pd.DataFrame,
    vol_window: int = 20,
) -> pd.DataFrame:
    """
    Tính bộ chỉ báo Biến động chỉ số (Trụ cột 3) từ DataFrame `index_daily`.

    Các cột bổ sung:
      - `effective_index_ref`: Mốc điểm tham chiếu đã kiểm định & khử lỗi nguồn.
      - `daily_return_pct`: Tỷ suất sinh lời ngày chuẩn hóa (%).
      - `log_return`: Tỷ suất sinh lời logarit ngày (`ln(1 + daily_return_pct / 100)`).
      - `intraday_range_pct`: Biên độ dao động nội phiên `(high - low) / effective_ref * 100` (%).
      - `opening_gap_pct`: Khoảng trống giá mở cửa `(open - effective_ref) / effective_ref * 100` (%).
      - `realized_vol_10d`: Độ biến động thực hiện 10 phiên năm hóa (%).
      - `realized_vol_20d`: Độ biến động thực hiện `vol_window` phiên năm hóa (%).
      - `volatility_stress_raw`: `0.5 * intraday_range_pct + 0.5 * (realized_vol_20d / sqrt(252))`
        (cùng đơn vị %/ngày; cực tính ngược: giá trị càng cao rủi ro biến động càng lớn).
    """
    if vol_window < 5:
        raise ValueError(f"vol_window phải >= 5, nhận được: {vol_window}")

    df = index_df.copy()
    if "trading_date" in df.columns:
        df = df.sort_values("trading_date").reset_index(drop=True)

    output_cols = [
        "effective_index_ref",
        "daily_return_pct",
        "log_return",
        "intraday_range_pct",
        "opening_gap_pct",
        "realized_vol_10d",
        "realized_vol_20d",
        "volatility_stress_raw",
    ]
    if df.empty:
        for col in output_cols:
            df[col] = pd.Series(dtype="float64")
        return df

    val = pd.to_numeric(df.get("index_value"), errors="coerce")
    open_v = pd.to_numeric(df.get("index_open"), errors="coerce")
    high_v = pd.to_numeric(df.get("index_high"), errors="coerce")
    low_v = pd.to_numeric(df.get("index_low"), errors="coerce")

    valid_val = val.where(val > 0, np.nan)

    # 1. Tỷ suất sinh lời ngày chuẩn hóa (%) và mốc tham chiếu sạch `effective_index_ref`
    daily_return_pct = compute_clean_daily_return_pct(df)
    gross_ret = 1.0 + (daily_return_pct / 100.0)
    effective_ref = (valid_val / gross_ret.where(gross_ret > 0, np.nan)).replace(
        [np.inf, -np.inf], np.nan
    )

    # 2. Tỷ suất sinh lời logarit ngày
    log_return = pd.Series(
        np.where(gross_ret > 0, np.log(gross_ret.where(gross_ret > 0)), np.nan),
        index=df.index,
        dtype="float64",
    ).replace([np.inf, -np.inf], np.nan)

    # 3. Biên độ nội phiên & khoảng trống mở cửa (%) tính trên `effective_ref`
    valid_hl = (
        high_v.notna()
        & low_v.notna()
        & (high_v >= low_v)
        & (low_v > 0)
        & effective_ref.notna()
    )
    raw_intraday_rng = (((high_v - low_v) / effective_ref) * 100.0).where(valid_hl, np.nan)
    intraday_range_pct = raw_intraday_rng.where(
        raw_intraday_rng <= MAX_PLAUSIBLE_INTRADAY_RANGE_PCT, np.nan
    )

    valid_open = open_v.notna() & (open_v > 0) & effective_ref.notna()
    raw_gap = (((open_v - effective_ref) / effective_ref) * 100.0).where(valid_open, np.nan)
    opening_gap_pct = raw_gap.where(
        raw_gap.abs() <= MAX_PLAUSIBLE_INDEX_DAILY_PCT, np.nan
    )

    # 4. Độ biến động thực hiện năm hóa (%)
    sqrt_252 = np.sqrt(TRADING_DAYS_PER_YEAR)
    realized_vol_10d = (
        log_return.rolling(window=10, min_periods=5).std(ddof=1) * sqrt_252 * 100.0
    )
    realized_vol_20d = (
        log_return.rolling(window=vol_window, min_periods=5).std(ddof=1)
        * sqrt_252
        * 100.0
    )

    # 5. Chỉ báo căng thẳng biến động cùng đơn vị %/ngày
    daily_vol_20d = realized_vol_20d / sqrt_252
    both_present = intraday_range_pct.notna() & daily_vol_20d.notna()
    volatility_stress_raw = pd.Series(np.nan, index=df.index, dtype="float64")
    volatility_stress_raw = volatility_stress_raw.mask(
        both_present, 0.5 * intraday_range_pct + 0.5 * daily_vol_20d
    )
    volatility_stress_raw = volatility_stress_raw.mask(
        (~both_present) & daily_vol_20d.notna(), daily_vol_20d
    )
    volatility_stress_raw = volatility_stress_raw.mask(
        (~both_present) & daily_vol_20d.isna() & intraday_range_pct.notna(),
        intraday_range_pct,
    )

    df["effective_index_ref"] = effective_ref
    df["daily_return_pct"] = daily_return_pct
    df["log_return"] = log_return
    df["intraday_range_pct"] = intraday_range_pct
    df["opening_gap_pct"] = opening_gap_pct
    df["realized_vol_10d"] = realized_vol_10d
    df["realized_vol_20d"] = realized_vol_20d
    df["volatility_stress_raw"] = volatility_stress_raw.replace([np.inf, -np.inf], np.nan)

    return df