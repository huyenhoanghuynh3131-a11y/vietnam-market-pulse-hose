"""
Trụ cột 4: Dòng tiền & Giao dịch khối ngoại (Cash Flow & Foreign Flow — Pure Functions).

Thiết kế chống nhảy quy mô mẫu (Universe Consistency):
- Chuỗi thời gian 3 năm (2023-11-01 -> hiện tại) của Trụ cột Dòng tiền CHỈ tổng hợp trên
  rổ 30 mã trụ đại diện HOSE (`is_core_30 = 1`) để bảo đảm mẫu đồng nhất xuyên suốt 3 năm.
- Mặt cắt ngành ICB (`compute_sector_cashflow_snapshot`) và Top cổ phiếu dẫn dắt
  (`compute_stock_leaders_snapshot`) khai thác toàn bộ ~391 cổ phiếu thường HOSE trong
  cửa sổ 30 ngày gần nhất.
"""

from __future__ import annotations

from typing import Dict

import numpy as np
import pandas as pd


def _safe_divide(numerator: pd.Series, denominator: pd.Series) -> pd.Series:
    denom = denominator.where(denominator > 0, np.nan)
    return (numerator / denom).replace([np.inf, -np.inf], np.nan)


def _compute_signed_streak(values: pd.Series) -> pd.Series:
    """
    Tính chuỗi phiên liên tiếp dương (+) hoặc âm (-).
    Giá trị == 0 hoặc NaN đưa bộ đếm về 0.
    """
    streaks = []
    current = 0
    for val in values:
        if pd.isna(val) or val == 0:
            current = 0
        elif val > 0:
            current = current + 1 if current > 0 else 1
        else:
            current = current - 1 if current < 0 else -1
        streaks.append(current)
    return pd.Series(streaks, index=values.index, dtype="int64")


def compute_core30_cashflow_daily(
    index_df: pd.DataFrame,
    core30_stock_df: pd.DataFrame,
    core30_foreign_df: pd.DataFrame,
) -> pd.DataFrame:
    """
    Tổng hợp chuỗi thời gian Trụ cột 4 (Dòng tiền & Khối ngoại) trên đúng rổ Core 30
    và ghép chuẩn theo `trading_date` của `index_df`.

    Các cột bổ sung:
      - `core30_inflow_val`, `core30_outflow_val`, `core30_matched_val`
      - `money_flow_balance`: `(inflow - outflow) / (inflow + outflow)` thuộc [-1, 1]
      - `core30_foreign_buy_val`, `core30_foreign_sell_val`, `core30_foreign_net_val`
      - `core30_foreign_net_ratio`: `core30_foreign_net_val / total_matched_val`
      - `core30_foreign_net_5d`: Tổng giá trị mua bán ròng khối ngoại 5 phiên gần nhất
      - `foreign_net_streak`: Số phiên mua ròng (+) / bán ròng (-) liên tiếp của khối ngoại
    """
    base = index_df.copy()
    if "trading_date" in base.columns:
        base = base.sort_values("trading_date").reset_index(drop=True)

    out_cols = [
        "core30_inflow_val",
        "core30_outflow_val",
        "core30_matched_val",
        "money_flow_balance",
        "core30_foreign_buy_val",
        "core30_foreign_sell_val",
        "core30_foreign_net_val",
        "core30_foreign_net_ratio",
        "core30_foreign_net_5d",
        "foreign_net_streak",
    ]
    if base.empty:
        for col in out_cols:
            base[col] = pd.Series(dtype="int64" if col == "foreign_net_streak" else "float64")
        return base

    # 1. Tổng hợp GTGD khớp lệnh và dự phòng inflow/outflow từ stock_daily (Core 30)
    if core30_stock_df is not None and not core30_stock_df.empty:
        stk = core30_stock_df.copy()
        stk["close_price"] = pd.to_numeric(stk.get("close_price"), errors="coerce")
        stk["ref_price"] = pd.to_numeric(stk.get("ref_price"), errors="coerce")
        stk["matched_val"] = pd.to_numeric(stk.get("matched_val"), errors="coerce").fillna(0.0)

        stk["_inflow_stk"] = np.where(
            stk["close_price"] > stk["ref_price"], stk["matched_val"], 0.0
        )
        stk["_outflow_stk"] = np.where(
            stk["close_price"] < stk["ref_price"], stk["matched_val"], 0.0
        )

        stk_agg = (
            stk.groupby("trading_date", as_index=False)
            .agg(
                core30_matched_val=("matched_val", "sum"),
                _stk_inflow=("_inflow_stk", "sum"),
                _stk_outflow=("_outflow_stk", "sum"),
            )
        )
    else:
        stk_agg = pd.DataFrame(
            columns=["trading_date", "core30_matched_val", "_stk_inflow", "_stk_outflow"]
        )

    # 2. Tổng hợp dòng tiền khối ngoại & inflow/outflow từ foreign_flow_daily (Core 30)
    if core30_foreign_df is not None and not core30_foreign_df.empty:
        flw = core30_foreign_df.copy()
        flw["foreign_buy_val"] = pd.to_numeric(flw.get("foreign_buy_val"), errors="coerce")
        flw["foreign_sell_val"] = pd.to_numeric(flw.get("foreign_sell_val"), errors="coerce")
        flw["foreign_net_val"] = pd.to_numeric(flw.get("foreign_net_val"), errors="coerce")
        missing_net = (
            flw["foreign_net_val"].isna()
            & flw["foreign_buy_val"].notna()
            & flw["foreign_sell_val"].notna()
        )
        flw.loc[missing_net, "foreign_net_val"] = (
            flw.loc[missing_net, "foreign_buy_val"] - flw.loc[missing_net, "foreign_sell_val"]
        )
        flw["inflow_advancers_val"] = pd.to_numeric(
            flw.get("inflow_advancers_val"), errors="coerce"
        )
        flw["outflow_decliners_val"] = pd.to_numeric(
            flw.get("outflow_decliners_val"), errors="coerce"
        )

        flw_agg = (
            flw.groupby("trading_date", as_index=False)
            .agg(
                _flw_inflow=("inflow_advancers_val", lambda s: s.sum(min_count=1)),
                _flw_outflow=("outflow_decliners_val", lambda s: s.sum(min_count=1)),
                core30_foreign_buy_val=("foreign_buy_val", lambda s: s.sum(min_count=1)),
                core30_foreign_sell_val=("foreign_sell_val", lambda s: s.sum(min_count=1)),
                core30_foreign_net_val=("foreign_net_val", lambda s: s.sum(min_count=1)),
            )
        )
    else:
        flw_agg = pd.DataFrame(
            columns=[
                "trading_date",
                "_flw_inflow",
                "_flw_outflow",
                "core30_foreign_buy_val",
                "core30_foreign_sell_val",
                "core30_foreign_net_val",
            ]
        )

    merged = base.merge(stk_agg, on="trading_date", how="left").merge(
        flw_agg, on="trading_date", how="left"
    )

    inflow = merged["_flw_inflow"].combine_first(merged["_stk_inflow"])
    outflow = merged["_flw_outflow"].combine_first(merged["_stk_outflow"])
    flow_denom = inflow + outflow
    money_flow_balance = _safe_divide(inflow - outflow, flow_denom)

    total_matched = pd.to_numeric(merged.get("total_matched_val"), errors="coerce")
    foreign_net = pd.to_numeric(merged["core30_foreign_net_val"], errors="coerce")
    foreign_net_ratio = _safe_divide(foreign_net, total_matched)
    foreign_net_5d = foreign_net.rolling(window=5, min_periods=1).sum()
    foreign_streak = _compute_signed_streak(foreign_net)

    merged["core30_inflow_val"] = inflow
    merged["core30_outflow_val"] = outflow
    merged["money_flow_balance"] = money_flow_balance
    merged["core30_foreign_net_ratio"] = foreign_net_ratio
    merged["core30_foreign_net_5d"] = foreign_net_5d
    merged["foreign_net_streak"] = foreign_streak

    return merged.drop(
        columns=["_stk_inflow", "_stk_outflow", "_flw_inflow", "_flw_outflow"],
        errors="ignore",
    )


def compute_sector_cashflow_snapshot(
    stock_df: pd.DataFrame,
    foreign_df: pd.DataFrame,
    securities_df: pd.DataFrame,
    trading_date: str,
) -> pd.DataFrame:
    """
    Phân rã mặt cắt dòng tiền theo ngành ICB trên toàn bộ cổ phiếu thường HOSE
    tại 1 ngày giao dịch cụ thể (`trading_date`).
    """
    cols = [
        "icb_name",
        "stock_count",
        "advancers_count",
        "decliners_count",
        "unchanged_count",
        "avg_change_pct",
        "total_matched_val",
        "inflow_advancers_val",
        "outflow_decliners_val",
        "net_money_flow_val",
        "foreign_net_val",
    ]
    if stock_df is None or stock_df.empty:
        return pd.DataFrame(columns=cols)

    day_stk = stock_df[stock_df["trading_date"] == trading_date].copy()
    if day_stk.empty:
        return pd.DataFrame(columns=cols)

    day_flw = (
        foreign_df[foreign_df["trading_date"] == trading_date][
            ["symbol", "foreign_net_val", "inflow_advancers_val", "outflow_decliners_val"]
        ].copy()
        if foreign_df is not None and not foreign_df.empty
        else pd.DataFrame(
            columns=["symbol", "foreign_net_val", "inflow_advancers_val", "outflow_decliners_val"]
        )
    )

    sec_meta = (
        securities_df[["symbol", "icb_name", "is_common_stock"]].drop_duplicates("symbol")
        if securities_df is not None and not securities_df.empty
        else pd.DataFrame(columns=["symbol", "icb_name", "is_common_stock"])
    )

    merged = day_stk.merge(day_flw, on="symbol", how="left").merge(
        sec_meta, on="symbol", how="left"
    )
    if "is_common_stock" in merged.columns and merged["is_common_stock"].notna().any():
        merged = merged[merged["is_common_stock"] == 1].copy()

    if merged.empty:
        return pd.DataFrame(columns=cols)

    merged["icb_name"] = (
        merged["icb_name"].fillna("Chưa phân loại ngành").astype(str).str.strip()
    )
    merged.loc[merged["icb_name"] == "", "icb_name"] = "Chưa phân loại ngành"

    close_p = pd.to_numeric(merged["close_price"], errors="coerce")
    ref_p = pd.to_numeric(merged["ref_price"], errors="coerce")
    m_val = pd.to_numeric(merged["matched_val"], errors="coerce").fillna(0.0)

    merged["_pct_chg"] = _safe_divide((close_p - ref_p) * 100.0, ref_p)
    merged["_is_adv"] = (close_p > ref_p).astype(int)
    merged["_is_dec"] = (close_p < ref_p).astype(int)
    merged["_is_unc"] = (close_p == ref_p).astype(int)
    merged["_m_val"] = m_val

    inflow_flw = pd.to_numeric(merged.get("inflow_advancers_val"), errors="coerce")
    outflow_flw = pd.to_numeric(merged.get("outflow_decliners_val"), errors="coerce")
    merged["_inflow"] = inflow_flw.combine_first(
        pd.Series(np.where(close_p > ref_p, m_val, 0.0), index=merged.index)
    ).fillna(0.0)
    merged["_outflow"] = outflow_flw.combine_first(
        pd.Series(np.where(close_p < ref_p, m_val, 0.0), index=merged.index)
    ).fillna(0.0)
    merged["_f_net"] = pd.to_numeric(merged.get("foreign_net_val"), errors="coerce").fillna(0.0)

    sector_df = (
        merged.groupby("icb_name", as_index=False)
        .agg(
            stock_count=("symbol", "nunique"),
            advancers_count=("_is_adv", "sum"),
            decliners_count=("_is_dec", "sum"),
            unchanged_count=("_is_unc", "sum"),
            avg_change_pct=("_pct_chg", "mean"),
            total_matched_val=("_m_val", "sum"),
            inflow_advancers_val=("_inflow", "sum"),
            outflow_decliners_val=("_outflow", "sum"),
            foreign_net_val=("_f_net", "sum"),
        )
    )
    sector_df["net_money_flow_val"] = (
        sector_df["inflow_advancers_val"] - sector_df["outflow_decliners_val"]
    )
    sector_df = sector_df.sort_values("total_matched_val", ascending=False).reset_index(drop=True)
    return sector_df[cols]


def compute_stock_leaders_snapshot(
    stock_df: pd.DataFrame,
    foreign_df: pd.DataFrame,
    securities_df: pd.DataFrame,
    trading_date: str,
    top_n: int = 10,
) -> Dict[str, pd.DataFrame]:
    """
    Trích xuất 4 bảng Top cổ phiếu dẫn dắt toàn sàn HOSE tại ngày `trading_date`:
      - `top_value`: Top giá trị khớp lệnh cao nhất.
      - `top_volume_spike`: Top đột biến khối lượng so với trung bình trượt 20 phiên (`vol_ma20`).
      - `top_foreign_buy`: Top khối ngoại mua ròng mạnh nhất.
      - `top_foreign_sell`: Top khối ngoại bán ròng mạnh nhất.
    """
    display_cols = [
        "symbol",
        "stock_name",
        "icb_name",
        "close_price",
        "price_change_pct",
        "matched_vol",
        "matched_val",
        "vol_ma20",
        "volume_spike_ratio",
        "foreign_net_val",
    ]
    empty_dict = {
        "top_value": pd.DataFrame(columns=display_cols),
        "top_volume_spike": pd.DataFrame(columns=display_cols),
        "top_foreign_buy": pd.DataFrame(columns=display_cols),
        "top_foreign_sell": pd.DataFrame(columns=display_cols),
    }
    if stock_df is None or stock_df.empty:
        return empty_dict

    hist = stock_df[stock_df["trading_date"] <= trading_date].copy()
    if hist.empty or not (hist["trading_date"] == trading_date).any():
        return empty_dict

    hist = hist.sort_values(["symbol", "trading_date"]).reset_index(drop=True)
    hist["matched_vol"] = pd.to_numeric(hist["matched_vol"], errors="coerce")
    hist["matched_val"] = pd.to_numeric(hist["matched_val"], errors="coerce")
    hist["close_price"] = pd.to_numeric(hist["close_price"], errors="coerce")
    hist["ref_price"] = pd.to_numeric(hist["ref_price"], errors="coerce")

    hist["vol_ma20"] = (
        hist.groupby("symbol")["matched_vol"]
        .transform(lambda s: s.rolling(window=20, min_periods=5).mean())
    )
    hist["volume_spike_ratio"] = _safe_divide(hist["matched_vol"], hist["vol_ma20"])
    hist["price_change_pct"] = _safe_divide(
        (hist["close_price"] - hist["ref_price"]) * 100.0, hist["ref_price"]
    )

    day_snap = hist[hist["trading_date"] == trading_date].copy()

    if foreign_df is not None and not foreign_df.empty:
        day_flw = foreign_df[foreign_df["trading_date"] == trading_date][
            ["symbol", "foreign_net_val"]
        ].copy()
        day_flw["foreign_net_val"] = pd.to_numeric(day_flw["foreign_net_val"], errors="coerce")
        day_snap = day_snap.merge(day_flw, on="symbol", how="left")
    else:
        day_snap["foreign_net_val"] = np.nan

    if securities_df is not None and not securities_df.empty:
        sec_cols = [c for c in ("symbol", "stock_name", "icb_name", "is_common_stock") if c in securities_df.columns]
        day_snap = day_snap.merge(
            securities_df[sec_cols].drop_duplicates("symbol"), on="symbol", how="left"
        )
        if "is_common_stock" in day_snap.columns and day_snap["is_common_stock"].notna().any():
            day_snap = day_snap[day_snap["is_common_stock"] == 1].copy()

    for col in ("stock_name", "icb_name"):
        if col not in day_snap.columns:
            day_snap[col] = None

    top_value = (
        day_snap[day_snap["matched_val"] > 0]
        .sort_values("matched_val", ascending=False)
        .head(top_n)[display_cols]
        .reset_index(drop=True)
    )

    # Lọc nhiễu cổ phiếu thanh khoản quá thấp khi xếp hạng đột biến khối lượng
    liquid_mask = (day_snap["vol_ma20"] >= 10_000) & day_snap["volume_spike_ratio"].notna()
    spike_pool = day_snap[liquid_mask] if liquid_mask.sum() >= min(top_n, 3) else day_snap[
        (day_snap["vol_ma20"] > 0) & day_snap["volume_spike_ratio"].notna()
    ]
    top_volume_spike = (
        spike_pool.sort_values("volume_spike_ratio", ascending=False)
        .head(top_n)[display_cols]
        .reset_index(drop=True)
    )

    top_foreign_buy = (
        day_snap[day_snap["foreign_net_val"] > 0]
        .sort_values("foreign_net_val", ascending=False)
        .head(top_n)[display_cols]
        .reset_index(drop=True)
    )

    top_foreign_sell = (
        day_snap[day_snap["foreign_net_val"] < 0]
        .sort_values("foreign_net_val", ascending=True)
        .head(top_n)[display_cols]
        .reset_index(drop=True)
    )

    return {
        "top_value": top_value,
        "top_volume_spike": top_volume_spike,
        "top_foreign_buy": top_foreign_buy,
        "top_foreign_sell": top_foreign_sell,
    }