"""
Điểm khởi chạy chính của ứng dụng Streamlit: 'Nhịp thị trường Việt Nam' (Toàn sàn HOSE).

Sinh viên: Huỳnh Hoàng Huyên | MSSV: K224141664 | Mã lớp HP: 261BFF401101
Khởi chạy trên Windows PowerShell (trong môi trường .venv):
    streamlit run src/app/main.py
"""

from __future__ import annotations

import sys
from datetime import date
from pathlib import Path
from typing import Any, Dict, List

# Bảo đảm Python tìm thấy gói `src` khi chạy `streamlit run src/app/main.py` trên Windows
PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

import pandas as pd
import streamlit as st

from src.app.charts import (
    build_breadth_and_liquidity_chart,
    build_index_and_pulse_chart,
    build_pillars_bar_chart,
    build_pulse_gauge,
    build_regime_comparison_chart,
    build_sector_cashflow_chart,
    build_volatility_and_cashflow_chart,
)
from src.app.components import (
    inject_custom_css,
    render_alerts_and_narrative,
    render_header_and_status,
    render_intraday_panel,
    render_kpi_strip,
    render_methodology_and_limits,
    render_stock_leaders_section,
)
from src.app.data_loader import (
    check_live_api_connection,
    clear_all_caches,
    get_session_snapshot_for_date,
    load_analysis_bundle,
    load_db_metadata_and_runs,
    load_intraday_bundle,
)
from src.config import load_config

st.set_page_config(
    page_title="Nhịp thị trường Việt Nam | HOSE",
    page_icon="📊",
    layout="wide",
    initial_sidebar_state="expanded",
)


def _filter_timeframe_df(
    daily_df: pd.DataFrame,
    range_option: str,
    custom_start: date,
    custom_end: date,
) -> pd.DataFrame:
    """Lọc chuỗi thời gian theo tùy chọn khoảng thời gian trên Sidebar."""
    if daily_df.empty:
        return daily_df

    df = daily_df.sort_values("trading_date").copy()
    if range_option == "30 phiên gần nhất":
        return df.tail(30).reset_index(drop=True)
    if range_option == "90 phiên gần nhất":
        return df.tail(90).reset_index(drop=True)
    if range_option == "1 năm (~250 phiên)":
        return df.tail(250).reset_index(drop=True)
    if range_option == "Chỉ tập Ngoài mẫu (Out-of-Sample)":
        oos = df[df["sample_split"] == "OUT_OF_SAMPLE"]
        return oos.reset_index(drop=True) if not oos.empty else df.tail(30).reset_index(drop=True)
    if range_option == "Tùy chỉnh khoảng ngày":
        s_str = custom_start.isoformat()
        e_str = custom_end.isoformat()
        sub = df[(df["trading_date"] >= s_str) & (df["trading_date"] <= e_str)]
        return sub.reset_index(drop=True)
    return df.reset_index(drop=True)


def _format_source_display(raw_source: str, config_provider: str) -> str:
    src = (raw_source or config_provider or "ssi").strip().lower()
    if src == "neo":
        return "VPBankS NEO API (Adapter chính)"
    return "SSI FastConnect API v3 (Khung NEO API sẵn sàng)"


def main() -> None:
    inject_custom_css()
    cfg = load_config()

    # ==========================================================================
    # SIDEBAR: ĐIỀU KHIỂN KẾT NỐI, BỘ LỌC & GIẢ LẬP KIỂM THỬ
    # ==========================================================================
    with st.sidebar:
        st.header("⚙️ Bộ điều khiển & Lọc")
        st.caption("Huỳnh Hoàng Huyên | MSSV: K224141664 | 261BFF401101")

        # Khu vực kiểm thử xử lý lỗi (đặt gọn trong Expander)
        with st.expander("🧪 Kiểm thử xử lý lỗi (Demo)", expanded=False):
            simulate_api_error = st.toggle(
                "Giả lập mất kết nối / lỗi API",
                value=False,
                help="Dùng khi quay video demo để chứng minh giao diện xử lý lỗi API êm và không bị treo.",
            )
            force_sample_mode = st.toggle(
                "Chạy chế độ mẫu (data_sample fallback)",
                value=False,
                help="Kiểm chứng khả năng chạy độc lập không cần `data/market_pulse.db`.",
            )

        st.divider()
        st.subheader("Kết nối & Dữ liệu")
        col_btn1, col_btn2 = st.columns(2)
        with col_btn1:
            if st.button("🔌 Kiểm tra API", use_container_width=True):
                with st.spinner("Đang kiểm tra kết nối API..."):
                    st.session_state["api_health_result"] = check_live_api_connection()
        with col_btn2:
            if st.button("🔄 Tải lại DB", use_container_width=True):
                clear_all_caches()
                st.rerun()

    # Nạp dữ liệu đã phân tích (tự động fallback sang data_sample nếu thiếu SQLite)
    bundle = load_analysis_bundle(force_sample=force_sample_mode)
    db_metadata = load_db_metadata_and_runs(force_sample=force_sample_mode)
    intraday_pulse = load_intraday_bundle(force_sample=force_sample_mode)

    api_status_info = st.session_state.get("api_health_result")
    app_mode = str(bundle.get("app_mode") or "OFFLINE_SQLITE_REPLAY")
    if (
        not simulate_api_error
        and not force_sample_mode
        and isinstance(api_status_info, dict)
        and api_status_info.get("status") == "ok"
    ):
        app_mode = "LIVE_CONNECTED"
    elif (
        not simulate_api_error
        and isinstance(api_status_info, dict)
        and api_status_info.get("status") == "error"
    ):
        app_mode = "API_ERROR"

    daily_df: pd.DataFrame = bundle.get("daily_pulse_df", pd.DataFrame())
    calibration = bundle.get("calibration")
    sector_df: pd.DataFrame = bundle.get("sector_snapshot_df", pd.DataFrame())
    stock_leaders: Dict[str, pd.DataFrame] = bundle.get("stock_leaders", {})
    latest_summary: Dict[str, Any] = bundle.get("latest_summary", {})
    db_summary: Dict[str, Any] = db_metadata.get("db_summary", {})
    runs_df: pd.DataFrame = db_metadata.get("ingestion_runs_df", pd.DataFrame())

    # Thanh tiêu đề & trạng thái kết nối
    render_header_and_status(
        app_mode=app_mode,
        data_source_label=_format_source_display(
            str(latest_summary.get("data_source") or ""), cfg.data_provider
        ),
        last_updated_vn=str(bundle.get("loaded_at_vn") or "N/A"),
        db_sessions_count=int(len(daily_df)),
        api_status_info=api_status_info,
        simulated_error_mode=simulate_api_error,
    )

    if not bundle.get("ok") or daily_df.empty:
        st.error(
            bundle.get("error_message")
            or "Không có dữ liệu Nhịp thị trường để hiển thị. Vui lòng kiểm tra lại cơ sở dữ liệu."
        )
        return

    if bundle.get("app_mode") == "SAMPLE_FALLBACK" and bundle.get("fallback_reason"):
        st.info(
            f"ℹ️ Đang hiển thị bộ dữ liệu mẫu thật từ `data_sample/` ({bundle['fallback_reason']})."
        )

    # ==========================================================================
    # BỘ LỌC TƯƠNG TÁC TRÊN SIDEBAR (KHOẢNG NGÀY, DATE REPLAY, NGÀNH ICB, TÌM MÃ)
    # ==========================================================================
    available_dates: List[str] = sorted(
        daily_df["trading_date"].astype(str).unique().tolist(), reverse=True
    )
    min_date_obj = date.fromisoformat(available_dates[-1])
    max_date_obj = date.fromisoformat(available_dates[0])

    sector_options: List[str] = ["Tất cả ngành ICB"]
    if not sector_df.empty and "icb_name" in sector_df.columns:
        sector_options.extend(
            sorted(sector_df["icb_name"].dropna().astype(str).unique().tolist())
        )

    with st.sidebar:
        st.divider()
        st.subheader("Bộ lọc thời gian & Soi phiên")

        range_option = st.selectbox(
            "Khoảng thời gian biểu đồ",
            options=[
                "90 phiên gần nhất",
                "30 phiên gần nhất",
                "1 năm (~250 phiên)",
                "Toàn bộ 3 năm + Nối tiếp",
                "Chỉ tập Ngoài mẫu (Out-of-Sample)",
                "Tùy chỉnh khoảng ngày",
            ],
            index=0,
        )

        custom_start = min_date_obj
        custom_end = max_date_obj
        if range_option == "Tùy chỉnh khoảng ngày":
            c_s, c_e = st.columns(2)
            with c_s:
                custom_start = st.date_input(
                    "Từ ngày",
                    value=max(min_date_obj, date(2026, 1, 1)),
                    min_value=min_date_obj,
                    max_value=max_date_obj,
                )
            with c_e:
                custom_end = st.date_input(
                    "Đến ngày",
                    value=max_date_obj,
                    min_value=min_date_obj,
                    max_value=max_date_obj,
                )
            if custom_start > custom_end:
                st.warning("Ngày bắt đầu lớn hơn ngày kết thúc — tự động hoán đổi.")
                custom_start, custom_end = custom_end, custom_start

        selected_date = st.selectbox(
            "Soi chi tiết phiên lịch sử (Date Replay)",
            options=available_dates,
            index=0,
            help="Chọn bất kỳ ngày giao dịch nào để tái hiện đầy đủ KPI, 4 trụ cột, cảnh báo và lời giải thích của phiên đó.",
        )

        st.divider()
        st.subheader("Lọc Ngành & Cổ phiếu (Tab 3)")
        sector_filter = st.selectbox("Ngành ICB", options=sector_options, index=0)
        search_query = st.text_input(
            "Tìm mã cổ phiếu / tên doanh nghiệp",
            value="",
            placeholder="Ví dụ: FPT, VCB, HPG...",
        )

        st.divider()
        st.caption(
            f"Tập nền cố định: `{cfg.timeframe.baseline_start_date}` → `{cfg.timeframe.baseline_end_date}`  \n"
            f"Tập ngoài mẫu (OOS): từ `{cfg.timeframe.live_start_date}` đến nay  \n"
            f"Múi giờ chuẩn: `{cfg.timeframe.timezone_name}` (UTC+7)"
        )

    # Tính dữ liệu cho khung hiển thị & phiên được chọn (Date Replay)
    filtered_df = _filter_timeframe_df(daily_df, range_option, custom_start, custom_end)
    replay_snapshot = get_session_snapshot_for_date(bundle, selected_date)
    sel_row: Dict[str, Any] = replay_snapshot["row"]
    sel_alerts = replay_snapshot["alerts"]
    sel_narrative: str = replay_snapshot["narrative"]
    is_latest: bool = bool(replay_snapshot["is_latest"])

    # ==========================================================================
    # NỘI DUNG CHÍNH: 4 TAB RÕ RÀNG
    # ==========================================================================
    tab1, tab2, tab3, tab4 = st.tabs(
        [
            "📈 Tổng quan Nhịp thị trường",
            "🧭 Phân tích 4 Trụ cột",
            "🏭 Ngành ICB & Cổ phiếu dẫn dắt",
            "📡 Luồng WebSocket, Phương pháp & Kiểm chứng",
        ]
    )

    # --------------------------------------------------------------------------
    # TAB 1: TỔNG QUAN NHỊP THỊ TRƯỜNG
    # --------------------------------------------------------------------------
    with tab1:
        render_kpi_strip(
            snapshot_row=sel_row,
            is_latest=is_latest,
            selected_date=replay_snapshot["selected_date"],
        )

        g_col, b_col = st.columns([1.0, 1.35])
        with g_col:
            gauge_fig = build_pulse_gauge(
                score=sel_row.get("market_pulse_score"),
                regime_label=str(sel_row.get("regime_label_vi") or "Trung tính / Giằng co"),
                regime_color=str(sel_row.get("regime_color") or "#EAB308"),
            )
            st.plotly_chart(gauge_fig, use_container_width=True)
        with b_col:
            pillars_fig = build_pillars_bar_chart(sel_row)
            st.plotly_chart(pillars_fig, use_container_width=True)

        render_alerts_and_narrative(
            alerts=sel_alerts,
            narrative=sel_narrative,
            selected_date=replay_snapshot["selected_date"],
        )

        st.divider()
        st.markdown(f"#### Diễn biến VN-Index & Chỉ số Nhịp thị trường ({range_option})")
        if filtered_df.empty:
            st.warning("Không có phiên giao dịch nào trong khoảng thời gian đã chọn.")
        else:
            main_chart = build_index_and_pulse_chart(
                df=filtered_df,
                baseline_end_date=cfg.timeframe.baseline_end_date.isoformat(),
                selected_date=replay_snapshot["selected_date"],
            )
            st.plotly_chart(main_chart, use_container_width=True)

    # --------------------------------------------------------------------------
    # TAB 2: PHÂN TÍCH 4 TRỤ CỘT & PHÂN BỐ TRẠNG THÁI
    # --------------------------------------------------------------------------
    with tab2:
        st.subheader(f"Chi tiết 4 Trụ cột Nhịp thị trường ({range_option})")
        if filtered_df.empty:
            st.warning("Không có dữ liệu trong khoảng thời gian đã chọn.")
        else:
            st.plotly_chart(
                build_breadth_and_liquidity_chart(filtered_df, calibration),
                use_container_width=True,
            )
            st.plotly_chart(
                build_volatility_and_cashflow_chart(filtered_df, calibration),
                use_container_width=True,
            )

        st.divider()
        st.plotly_chart(
            build_regime_comparison_chart(
                bundle.get("regime_distribution_baseline", pd.DataFrame()),
                bundle.get("regime_distribution_oos", pd.DataFrame()),
            ),
            use_container_width=True,
        )

        with st.expander("Xem bảng số liệu chi tiết các phiên trong khoảng lọc", expanded=False):
            display_cols = [
                "trading_date",
                "sample_split",
                "index_value",
                "daily_return_pct",
                "advancers_count",
                "decliners_count",
                "breadth_divergence",
                "relative_liquidity_val",
                "realized_vol_20d",
                "breadth_score",
                "liquidity_confirm_score",
                "liquidity_intensity_score",
                "volatility_stability_score",
                "cashflow_score",
                "market_pulse_score",
                "regime_label_vi",
            ]
            available_cols = [c for c in display_cols if c in filtered_df.columns]
            table_df = filtered_df[available_cols].sort_values("trading_date", ascending=False)
            st.dataframe(table_df, use_container_width=True, hide_index=True)

            csv_bytes = table_df.to_csv(index=False, encoding="utf-8-sig").encode("utf-8-sig")
            st.download_button(
                label="⬇️ Tải xuống bảng dữ liệu đang lọc (CSV)",
                data=csv_bytes,
                file_name=f"nhip_thi_truong_hose_{replay_snapshot['selected_date']}.csv",
                mime="text/csv",
            )

    # --------------------------------------------------------------------------
    # TAB 3: NGÀNH ICB & CỔ PHIẾU DẪN DẮT TOÀN SÀN HOSE
    # --------------------------------------------------------------------------
    with tab3:
        stock_snap_date = latest_summary.get("stock_snapshot_date") or latest_summary.get(
            "index_trading_date"
        )
        st.subheader(f"Mặt cắt dòng tiền Ngành ICB & Cổ phiếu HOSE (phiên `{stock_snap_date}`)")

        if sector_df.empty:
            st.info("Chưa có dữ liệu phân rã ngành ICB cho phiên gần nhất.")
        else:
            st.plotly_chart(
                build_sector_cashflow_chart(sector_df, top_n=12),
                use_container_width=True,
            )

            with st.expander("Xem bảng tổng hợp toàn bộ các ngành ICB trên HOSE", expanded=False):
                sec_disp = pd.DataFrame()
                sec_disp["Ngành ICB"] = sector_df["icb_name"]
                sec_disp["Số mã"] = sector_df["stock_count"]
                sec_disp["Tăng"] = sector_df["advancers_count"]
                sec_disp["Giảm"] = sector_df["decliners_count"]
                sec_disp["% TB ngành"] = pd.to_numeric(
                    sector_df["avg_change_pct"], errors="coerce"
                ).map(lambda x: f"{x:+.2f}%" if pd.notna(x) else "N/A")
                sec_disp["GTGD khớp (tỷ VNĐ)"] = (
                    pd.to_numeric(sector_df["total_matched_val"], errors="coerce") / 1e9
                ).map(lambda x: f"{x:,.1f}" if pd.notna(x) else "N/A")
                sec_disp["Dòng tiền ròng (tỷ VNĐ)"] = (
                    pd.to_numeric(sector_df["net_money_flow_val"], errors="coerce") / 1e9
                ).map(lambda x: f"{x:+,.1f}" if pd.notna(x) else "N/A")
                sec_disp["Khối ngoại ròng (tỷ VNĐ)"] = (
                    pd.to_numeric(sector_df["foreign_net_val"], errors="coerce") / 1e9
                ).map(lambda x: f"{x:+,.1f}" if pd.notna(x) else "N/A")
                st.dataframe(sec_disp, use_container_width=True, hide_index=True)

        st.divider()
        render_stock_leaders_section(
            stock_leaders=stock_leaders,
            sector_filter=sector_filter,
            search_query=search_query,
            snapshot_date=stock_snap_date,
        )

    # --------------------------------------------------------------------------
    # TAB 4: LUỒNG WEBSOCKET, PHƯƠNG PHÁP & KIỂM CHỨNG
    # --------------------------------------------------------------------------
    with tab4:
        render_intraday_panel(
            intraday_pulse=intraday_pulse,
            db_summary=db_summary,
        )
        st.divider()
        render_methodology_and_limits(
            calibration=calibration,
            db_metadata=db_metadata,
            ingestion_runs_df=runs_df,
        )


if __name__ == "__main__":
    main()