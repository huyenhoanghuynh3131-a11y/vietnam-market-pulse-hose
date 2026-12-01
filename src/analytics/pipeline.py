"""
Tầng điều phối phân tích toàn diện (`MarketPulsePipeline`) kết nối:
  `MarketDatabase` (SQLite) -> `src/finance/*` (4 trụ cột) -> `src/analytics/*` (Hiệu chuẩn, Điểm & Cảnh báo).

Cung cấp giao diện gọn nhẹ cho Dashboard Streamlit (Phần 5) và kịch bản CLI kiểm chứng:
  python -m src.analytics.pipeline
"""

from __future__ import annotations

import sys
from datetime import date, timedelta
from pathlib import Path
from typing import Any, Dict, List, Optional

import pandas as pd

from src.analytics.alerts import evaluate_daily_alerts
from src.analytics.calibration import (
    BaselineCalibration,
    fit_baseline_calibration,
)
from src.analytics.market_pulse import (
    PILLAR_WEIGHTS,
    REGIME_DEFINITIONS,
    generate_market_narrative,
    score_daily_market_pulse,
    score_intraday_snapshot,
)
from src.config import AppConfig, load_config, setup_logging
from src.data.database import MarketDatabase
from src.finance.breadth import compute_breadth_indicators
from src.finance.cashflow import (
    compute_core30_cashflow_daily,
    compute_sector_cashflow_snapshot,
    compute_stock_leaders_snapshot,
)
from src.finance.liquidity import compute_liquidity_indicators
from src.finance.volatility import compute_volatility_indicators


def _configure_utf8_console() -> None:
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")
    if hasattr(sys.stderr, "reconfigure"):
        sys.stderr.reconfigure(encoding="utf-8")


def _compute_regime_distribution(df: pd.DataFrame) -> pd.DataFrame:
    """Thống kê số phiên và tỷ trọng (%) của 5 trạng thái Nhịp thị trường."""
    total = len(df)
    rows: List[Dict[str, Any]] = []
    for _, code, label_vi, color in REGIME_DEFINITIONS:
        cnt = int((df["regime_code"] == code).sum()) if total > 0 else 0
        pct = round((cnt / total) * 100.0, 2) if total > 0 else 0.0
        rows.append(
            {
                "regime_code": code,
                "regime_label_vi": label_vi,
                "regime_color": color,
                "sessions": cnt,
                "share_pct": pct,
            }
        )
    return pd.DataFrame(rows)


class MarketPulsePipeline:
    """Điều phối toàn bộ chuỗi phân tích Nhịp thị trường HOSE từ SQLite."""

    def __init__(
        self,
        db: Optional[MarketDatabase] = None,
        config: Optional[AppConfig] = None,
    ) -> None:
        self._config: AppConfig = config or load_config()
        self._logger = setup_logging(logger_name="market_pulse.analytics", config=self._config)
        self._db: MarketDatabase = db or MarketDatabase(config=self._config)

    def _load_index_daily(self) -> pd.DataFrame:
        return self._db.query_dataframe(
            """
            SELECT
                timestamp_vn, trading_date, session_status, data_source, index_code,
                index_value, index_open, index_high, index_low, index_ref,
                index_change_pct, advancers_count, decliners_count, unchanged_count,
                ceiling_count, floor_count, total_matched_vol, total_matched_val,
                total_putthrough_val
            FROM index_daily
            WHERE index_code = ?
            ORDER BY trading_date ASC;
            """,
            params=(self._config.timeframe.target_index,),
        )

    def _load_securities_master(self) -> pd.DataFrame:
        return self._db.query_dataframe(
            """
            SELECT
                symbol, exchange, stock_name, stock_en_name, icb_code, icb_name,
                cw_underlying, listed_share, is_common_stock, is_core_30,
                data_source, updated_at_vn
            FROM securities_master
            ORDER BY symbol ASC;
            """
        )

    def _load_core30_daily(self) -> tuple[pd.DataFrame, pd.DataFrame]:
        core_stock = self._db.query_dataframe(
            """
            SELECT s.trading_date, s.symbol, s.ref_price, s.close_price,
                   s.matched_vol, s.matched_val, s.data_source
            FROM stock_daily s
            INNER JOIN securities_master m ON s.symbol = m.symbol
            WHERE m.is_core_30 = 1
            ORDER BY s.trading_date ASC, s.symbol ASC;
            """
        )
        core_foreign = self._db.query_dataframe(
            """
            SELECT f.trading_date, f.symbol, f.foreign_buy_val, f.foreign_sell_val,
                   f.foreign_net_val, f.inflow_advancers_val, f.outflow_decliners_val,
                   f.data_source
            FROM foreign_flow_daily f
            INNER JOIN securities_master m ON f.symbol = m.symbol
            WHERE m.is_core_30 = 1
            ORDER BY f.trading_date ASC, f.symbol ASC;
            """
        )
        return core_stock, core_foreign

    def _load_recent_hose_window(self, lookback_days: int = 45) -> tuple[pd.DataFrame, pd.DataFrame, Optional[str]]:
        """
        Tải cửa sổ ~45 ngày lịch gần nhất của toàn bộ cổ phiếu thường HOSE (~391 mã)
        để đảm bảo đủ 20 phiên tính MA20 khối lượng cho bảng đột biến và mặt cắt ngành ICB.
        """
        latest_df = self._db.query_dataframe(
            """
            SELECT trading_date, COUNT(DISTINCT symbol) AS sym_cnt
            FROM stock_daily
            GROUP BY trading_date
            ORDER BY trading_date DESC
            LIMIT 10;
            """
        )
        if latest_df.empty:
            return pd.DataFrame(), pd.DataFrame(), None

        # Ưu tiên ngày gần nhất có mặt cắt toàn sàn (>= 100 mã), nếu không lấy ngày mới nhất
        broad_days = latest_df[latest_df["sym_cnt"] >= 100]
        snapshot_date = str(
            broad_days.iloc[0]["trading_date"]
            if not broad_days.empty
            else latest_df.iloc[0]["trading_date"]
        )
        window_start = (date.fromisoformat(snapshot_date) - timedelta(days=lookback_days)).isoformat()

        stock_win = self._db.query_dataframe(
            """
            SELECT s.trading_date, s.symbol, s.ref_price, s.close_price,
                   s.matched_vol, s.matched_val
            FROM stock_daily s
            INNER JOIN securities_master m ON s.symbol = m.symbol
            WHERE m.is_common_stock = 1
              AND s.trading_date >= ?
              AND s.trading_date <= ?
            ORDER BY s.trading_date ASC, s.symbol ASC;
            """,
            params=(window_start, snapshot_date),
        )
        foreign_win = self._db.query_dataframe(
            """
            SELECT f.trading_date, f.symbol, f.foreign_net_val,
                   f.inflow_advancers_val, f.outflow_decliners_val
            FROM foreign_flow_daily f
            INNER JOIN securities_master m ON f.symbol = m.symbol
            WHERE m.is_common_stock = 1
              AND f.trading_date = ?
            ORDER BY f.symbol ASC;
            """,
            params=(snapshot_date,),
        )
        return stock_win, foreign_win, snapshot_date

    def run_full_daily_analysis(self) -> Dict[str, Any]:
        """Thực thi trọn vẹn pipeline phân tích ngày trên `data/market_pulse.db`."""
        index_df = self._load_index_daily()
        if index_df.empty:
            raise ValueError(
                "Bảng `index_daily` đang trống. Vui lòng chạy `python -m src.data.ingest_historical --mode full` trước."
            )

        securities_df = self._load_securities_master()
        core_stock_df, core_foreign_df = self._load_core30_daily()

        # Tầng 4: Tính 4 trụ cột bằng các hàm thuần trong src/finance/
        features_df = compute_breadth_indicators(index_df)
        features_df = compute_liquidity_indicators(features_df, ma_window=20)
        features_df = compute_volatility_indicators(features_df, vol_window=20)
        features_df = compute_core30_cashflow_daily(
            index_df=features_df,
            core30_stock_df=core_stock_df,
            core30_foreign_df=core_foreign_df,
        )

        # Tầng 5: Hiệu chuẩn đóng băng trên tập nền cố định 3 năm (No Look-Ahead Bias)
        b_start = self._config.timeframe.baseline_start_date.isoformat()
        b_end = self._config.timeframe.baseline_end_date.isoformat()
        calibration = fit_baseline_calibration(
            features_df=features_df,
            start_date=b_start,
            end_date=b_end,
        )

        # Chấm điểm Nhịp thị trường cho cả In-Sample (BASELINE_3Y) và Out-of-Sample
        daily_pulse_df = score_daily_market_pulse(
            features_df=features_df,
            calibration=calibration,
        )

        # Phiên gần nhất, cảnh báo & diễn giải định lượng
        latest_row = daily_pulse_df.iloc[-1].to_dict()
        latest_alerts = evaluate_daily_alerts(latest_row, calibration)
        latest_narrative = generate_market_narrative(latest_row, latest_alerts)

        # Mặt cắt toàn sàn HOSE (ngành ICB & Top cổ phiếu dẫn dắt) trên 30 ngày gần nhất
        recent_stock_df, recent_foreign_df, stock_snapshot_date = self._load_recent_hose_window()
        if stock_snapshot_date:
            sector_snapshot_df = compute_sector_cashflow_snapshot(
                stock_df=recent_stock_df,
                foreign_df=recent_foreign_df,
                securities_df=securities_df,
                trading_date=stock_snapshot_date,
            )
            stock_leaders = compute_stock_leaders_snapshot(
                stock_df=recent_stock_df,
                foreign_df=recent_foreign_df,
                securities_df=securities_df,
                trading_date=stock_snapshot_date,
                top_n=10,
            )
        else:
            sector_snapshot_df = pd.DataFrame()
            stock_leaders = {}

        baseline_part = daily_pulse_df[daily_pulse_df["sample_split"] == "BASELINE_3Y"]
        oos_part = daily_pulse_df[daily_pulse_df["sample_split"] == "OUT_OF_SAMPLE"]

        latest_summary: Dict[str, Any] = {
            "index_trading_date": latest_row.get("trading_date"),
            "stock_snapshot_date": stock_snapshot_date,
            "data_source": latest_row.get("data_source"),
            "index_value": latest_row.get("index_value"),
            "daily_return_pct": latest_row.get("daily_return_pct"),
            "market_pulse_score": latest_row.get("market_pulse_score"),
            "market_pulse_ma5": latest_row.get("market_pulse_ma5"),
            "regime_code": latest_row.get("regime_code"),
            "regime_label_vi": latest_row.get("regime_label_vi"),
            "regime_color": latest_row.get("regime_color"),
            "breadth_score": latest_row.get("breadth_score"),
            "liquidity_intensity_score": latest_row.get("liquidity_intensity_score"),
            "liquidity_confirm_score": latest_row.get("liquidity_confirm_score"),
            "volatility_stability_score": latest_row.get("volatility_stability_score"),
            "cashflow_score": latest_row.get("cashflow_score"),
            "pillar_weights": dict(PILLAR_WEIGHTS),
            "baseline_sessions": int(len(baseline_part)),
            "out_of_sample_sessions": int(len(oos_part)),
        }

        self._logger.info(
            "Hoàn tất phân tích Nhịp thị trường: %d phiên (%d nền + %d ngoài mẫu) | Phiên mới nhất %s: %.1f/100 (%s).",
            len(daily_pulse_df),
            len(baseline_part),
            len(oos_part),
            latest_summary["index_trading_date"],
            float(latest_summary["market_pulse_score"]),
            latest_summary["regime_label_vi"],
        )

        return {
            "daily_pulse_df": daily_pulse_df,
            "calibration": calibration,
            "latest_summary": latest_summary,
            "latest_alerts": latest_alerts,
            "latest_narrative": latest_narrative,
            "sector_snapshot_df": sector_snapshot_df,
            "stock_leaders": stock_leaders,
            "regime_distribution_baseline": _compute_regime_distribution(baseline_part),
            "regime_distribution_oos": _compute_regime_distribution(oos_part),
        }

    def get_latest_intraday_pulse(
        self,
        daily_pulse_df: Optional[pd.DataFrame] = None,
        calibration: Optional[BaselineCalibration] = None,
    ) -> Optional[Dict[str, Any]]:
        """
        Tính nhanh trạng thái Nhịp thị trường cho bản ghi WebSocket `index_summary`
        mới nhất đang lưu trong `intraday_stream_events` (trả về None nếu chưa có).
        """
        idx_stream = self._db.query_dataframe(
            """
            SELECT *
            FROM intraday_stream_events
            WHERE event_type = 'index_summary'
              AND index_value IS NOT NULL
            ORDER BY
                CASE WHEN advancers_count IS NOT NULL THEN 0 ELSE 1 END ASC,
                id DESC
            LIMIT 1;
            """
        )
        if idx_stream.empty:
            return None

        if daily_pulse_df is None or calibration is None:
            daily_res = self.run_full_daily_analysis()
            daily_pulse_df = daily_res["daily_pulse_df"]
            calibration = daily_res["calibration"]

        latest_idx_event = idx_stream.iloc[0].to_dict()
        stream_date = str(latest_idx_event.get("trading_date") or "")

        # Lấy bản ghi foreign_room mới nhất theo từng mã trong cùng ngày giao dịch
        foreign_stream = self._db.query_dataframe(
            """
            SELECT e.symbol_or_index, e.foreign_buy_val, e.foreign_sell_val,
                   e.foreign_net_val, e.foreign_room_remain, e.timestamp_vn
            FROM intraday_stream_events e
            INNER JOIN (
                SELECT symbol_or_index, MAX(id) AS max_id
                FROM intraday_stream_events
                WHERE event_type = 'foreign_room'
                  AND trading_date = ?
                  AND symbol_or_index IS NOT NULL
                GROUP BY symbol_or_index
            ) latest ON e.id = latest.max_id;
            """,
            params=(stream_date,),
        )

        return score_intraday_snapshot(
            latest_stream_index=latest_idx_event,
            latest_stream_foreign=foreign_stream if not foreign_stream.empty else None,
            recent_daily_df=daily_pulse_df.tail(30),
            calibration=calibration,
        )


def _print_cli_report(
    result: Dict[str, Any],
    intraday_res: Optional[Dict[str, Any]],
    cal_path: Path,
    csv_path: Path,
) -> None:
    """In báo cáo kiểm chứng định lượng gọn gàng ra màn hình Terminal."""
    cal: BaselineCalibration = result["calibration"]
    daily_df: pd.DataFrame = result["daily_pulse_df"]
    dist_base: pd.DataFrame = result["regime_distribution_baseline"]
    dist_oos: pd.DataFrame = result["regime_distribution_oos"]
    sector_df: pd.DataFrame = result["sector_snapshot_df"]
    latest_sum: Dict[str, Any] = result["latest_summary"]
    latest_alerts = result["latest_alerts"]

    print("\n" + "=" * 92)
    print("BÁO CÁO KIỂM CHỨNG PHÂN TÍCH NHỊP THỊ TRƯỜNG VIỆT NAM — TOÀN SÀN HOSE (PHẦN 4/8)")
    print("=" * 92)
    print(
        f"- Tập nền cố định (No Look-Ahead): {cal.baseline_start_date} -> {cal.baseline_end_date} "
        f"({cal.baseline_sessions} phiên)"
    )
    print(
        f"- Tập ngoài mẫu (Out-of-Sample)  : {latest_sum['out_of_sample_sessions']} phiên "
        f"| Phiên chỉ số mới nhất: {latest_sum['index_trading_date']} "
        f"| Mặt cắt CP HOSE: {latest_sum['stock_snapshot_date']}"
    )
    print(f"- Đã lưu hiệu chuẩn JSON         : {cal_path}")
    print(f"- Đã lưu chuỗi Nhịp mẫu CSV      : {csv_path}")

    print("\n[1] NGƯỠNG THỐNG KÊ NỀN 3 NĂM (2023-11-01 -> 2026-11-01)")
    print("-" * 92)
    print(f"{'Chỉ báo':<26} | {'Mean':>9} | {'Std':>9} | {'P10':>9} | {'P50':>9} | {'P90':>9} | {'P95':>9}")
    print("-" * 92)
    for name, st in cal.metrics.items():
        print(
            f"{name:<26} | {st.mean:>9.4f} | {st.std:>9.4f} | "
            f"{st.p10:>9.4f} | {st.p50:>9.4f} | {st.p90:>9.4f} | {st.p95:>9.4f}"
        )

    print("\n[2] PHÂN BỐ 5 TRẠNG THÁI THỊ TRƯỜNG: IN-SAMPLE (NỀN 3 NĂM) vs OUT-OF-SAMPLE")
    print("-" * 92)
    print(
        f"{'Trạng thái (Regime)':<30} | {'Nền 3Y (phiên)':>14} | {'Nền 3Y (%)':>10} | "
        f"{'OOS (phiên)':>11} | {'OOS (%)':>8}"
    )
    print("-" * 92)
    merged_dist = dist_base.merge(
        dist_oos[["regime_code", "sessions", "share_pct"]],
        on="regime_code",
        suffixes=("_base", "_oos"),
    )
    for _, r in merged_dist.iterrows():
        print(
            f"{r['regime_label_vi']:<30} | {int(r['sessions_base']):>14} | "
            f"{r['share_pct_base']:>9.2f}% | {int(r['sessions_oos']):>11} | {r['share_pct_oos']:>7.2f}%"
        )

    print("\n[3] CHI TIẾT 5 PHIÊN GIAO DỊCH MỚI NHẤT")
    print("-" * 92)
    print(
        f"{'Ngày':<10} | {'VNINDEX':>8} | {'%Chg':>6} | {'Rộng':>5} | {'TK_XN':>5} | "
        f"{'BiếnĐ':>5} | {'DòngT':>5} | {'PULSE':>6} | {'Trạng thái'}"
    )
    print("-" * 92)
    for _, r in daily_df.tail(5).iterrows():
        print(
            f"{str(r['trading_date']):<10} | {float(r['index_value']):>8.2f} | "
            f"{float(r['daily_return_pct']):>+6.2f} | {float(r['breadth_score']):>5.1f} | "
            f"{float(r['liquidity_confirm_score']):>5.1f} | {float(r['volatility_stability_score']):>5.1f} | "
            f"{float(r['cashflow_score']):>5.1f} | {float(r['market_pulse_score']):>6.2f} | "
            f"{r['regime_label_vi']}"
        )

    print(f"\n[4] CẢNH BÁO & DIỄN GIẢI ĐỊNH LƯỢNG PHIÊN {latest_sum['index_trading_date']}")
    print("-" * 92)
    if latest_alerts:
        for al in latest_alerts:
            print(f"  - [{al.severity:<6}] ({al.pillar}) {al.title}: {al.detail}")
    else:
        print("  - Không phát sinh cảnh báo vượt ngưỡng thống kê 3 năm.")
    print(f"\n  Diễn giải: {result['latest_narrative']}")

    print(f"\n[5] TOP 5 NGÀNH ICB DẪN DẮT THANH KHOẢN PHIÊN {latest_sum['stock_snapshot_date']}")
    print("-" * 92)
    if not sector_df.empty:
        print(
            f"{'Ngành ICB':<32} | {'Mã':>3} | {'T/G':>7} | {'%TB':>6} | "
            f"{'GTGD (tỷ)':>11} | {'NN ròng (tỷ)':>12}"
        )
        print("-" * 92)
        for _, s in sector_df.head(5).iterrows():
            tg = f"{int(s['advancers_count'])}/{int(s['decliners_count'])}"
            avg_c = float(s["avg_change_pct"]) if pd.notna(s["avg_change_pct"]) else 0.0
            print(
                f"{str(s['icb_name'])[:32]:<32} | {int(s['stock_count']):>3} | {tg:>7} | "
                f"{avg_c:>+6.2f} | {float(s['total_matched_val']) / 1e9:>11,.1f} | "
                f"{float(s['foreign_net_val']) / 1e9:>+12,.1f}"
            )
    else:
        print("  - Chưa có dữ liệu mặt cắt ngành ICB.")

    print("\n[6] SNAPSHOT NHỊP THỊ TRƯỜNG TRONG PHIÊN (TỪ WEBSOCKET SQLITE)")
    print("-" * 92)
    if intraday_res is not None:
        snap = intraday_res["snapshot"]
        print(
            f"  - Thời điểm: {snap['timestamp_vn']} | Phiên: {snap['session_status']} | "
            f"VNINDEX: {snap['index_value']} ({snap['index_change_pct']:+}%)"
        )
        print(
            f"  - Điểm Nhịp nội phiên: {snap['market_pulse_score']}/100 ({snap['regime_label_vi']}) | "
            f"Số cảnh báo: {len(intraday_res['alerts'])}"
        )
        print(f"  - Diễn giải: {intraday_res['narrative']}")
    else:
        print("  - Chưa có bản ghi `index_summary` trong bảng `intraday_stream_events`.")
    print("=" * 92 + "\n")


def main() -> int:
    _configure_utf8_console()
    cfg = load_config()
    setup_logging(logger_name="market_pulse", config=cfg)

    pipeline = MarketPulsePipeline(config=cfg)
    result = pipeline.run_full_daily_analysis()
    intraday_res = pipeline.get_latest_intraday_pulse(
        daily_pulse_df=result["daily_pulse_df"],
        calibration=result["calibration"],
    )

    # Lưu kết quả kiểm chứng ra `data_sample/` (UTF-8, không chứa khóa bí mật)
    cal_path = result["calibration"].save_json(
        cfg.data_sample_dir / "baseline_calibration.json"
    )
    csv_path = cfg.data_sample_dir / "market_pulse_daily_sample.csv"
    result["daily_pulse_df"].to_csv(csv_path, index=False, encoding="utf-8-sig")

    _print_cli_report(
        result=result,
        intraday_res=intraday_res,
        cal_path=cal_path,
        csv_path=csv_path,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())