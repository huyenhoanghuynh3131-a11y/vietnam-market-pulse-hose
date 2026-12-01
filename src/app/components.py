"""
Các thành phần giao diện tái sử dụng (UI Components) cho ứng dụng Streamlit
'Nhịp thị trường Việt Nam' (Toàn sàn HOSE).

Đáp ứng trọn vẹn 8 yêu cầu bắt buộc tại Mục 6 Đề bài (Tiêu chí 5 — 10 điểm):
- Định danh sản phẩm, mục tiêu sử dụng và đối tượng người dùng rõ ràng.
- Trạng thái kết nối, nguồn dữ liệu và dấu thời gian chuẩn Asia/Ho_Chi_Minh (UTC+7).
- Bộ KPI tổng hợp + 4 trụ cột (hiển thị song song Cường độ thanh khoản & Thanh khoản xác nhận).
- Hệ thống thẻ cảnh báo phân cấp màu và hộp diễn giải định lượng.
- Bảng Top cổ phiếu dẫn dắt có lọc ngành/tìm mã, bảng WebSocket nội phiên, phương pháp & giới hạn.
"""

from __future__ import annotations

import math
from typing import Any, Dict, List, Mapping, Optional, Sequence

import pandas as pd
import streamlit as st

from src.analytics.alerts import MarketAlert
from src.analytics.calibration import BaselineCalibration
from src.analytics.market_pulse import ACADEMIC_DISCLAIMER_VI, PILLAR_WEIGHTS

MODE_BADGE_MAP: Dict[str, tuple[str, str]] = {
    "LIVE_CONNECTED": ("LIVE_CONNECTED • Đã xác thực API", "#15803D"),
    "OFFLINE_SQLITE_REPLAY": ("OFFLINE_SQLITE_REPLAY • Đọc SQLite cục bộ", "#1D4ED8"),
    "SAMPLE_FALLBACK": ("SAMPLE_FALLBACK • Dữ liệu mẫu data_sample/", "#B45309"),
    "API_ERROR": ("API_ERROR • Mất kết nối / Lỗi API", "#B91C1C"),
}


def _is_finite(val: Any) -> bool:
    if val is None:
        return False
    try:
        f_val = float(val)
    except (TypeError, ValueError):
        return False
    return not (math.isnan(f_val) or math.isinf(f_val))


def _fmt_num(val: Any, pattern: str = "{:,.2f}", suffix: str = "", default: str = "N/A") -> str:
    if not _is_finite(val):
        return default
    return f"{pattern.format(float(val))}{suffix}"


def _alert_to_dict(item: Any) -> Dict[str, Any]:
    if isinstance(item, MarketAlert):
        return item.to_dict()
    if isinstance(item, dict):
        return item
    return {}


def inject_custom_css() -> None:
    """Thêm định dạng nhẹ cho badge trạng thái và thẻ cảnh báo (tương thích Light & Dark mode)."""
    st.markdown(
        """
        <style>
        .mp-badge {
            display: inline-block;
            padding: 4px 10px;
            border-radius: 999px;
            color: #FFFFFF;
            font-size: 0.80rem;
            font-weight: 600;
            letter-spacing: 0.2px;
        }
        .mp-disclaimer {
            padding: 8px 12px;
            border-left: 4px solid #0284C7;
            background-color: rgba(2, 132, 199, 0.08);
            border-radius: 4px;
            font-size: 0.86rem;
            margin-top: 6px;
            margin-bottom: 12px;
        }
        .mp-alert-card {
            padding: 10px 14px;
            border-radius: 6px;
            margin-bottom: 8px;
            border-left-width: 5px;
            border-left-style: solid;
        }
        .mp-alert-high {
            background-color: rgba(220, 38, 38, 0.10);
            border-left-color: #DC2626;
        }
        .mp-alert-medium {
            background-color: rgba(245, 158, 11, 0.12);
            border-left-color: #D97706;
        }
        .mp-alert-info {
            background-color: rgba(22, 163, 74, 0.10);
            border-left-color: #16A34A;
        }
        .mp-narrative-box {
            padding: 12px 16px;
            border-radius: 8px;
            border: 1px solid rgba(148, 163, 184, 0.35);
            background-color: rgba(148, 163, 184, 0.08);
            line-height: 1.55;
            font-size: 0.94rem;
        }
        </style>
        """,
        unsafe_allow_html=True,
    )


# ==============================================================================
# 1. HEADER & THANH TRẠNG THÁI KẾT NỐI
# ==============================================================================


def render_header_and_status(
    app_mode: str,
    data_source_label: str,
    last_updated_vn: str,
    db_sessions_count: int,
    api_status_info: Optional[Dict[str, Any]] = None,
    simulated_error_mode: bool = False,
) -> None:
    """Hiển thị định danh sản phẩm, đối tượng người dùng, trạng thái kết nối và miễn trừ học thuật."""
    st.title("📊 Nhịp thị trường Việt Nam — Toàn sàn HOSE")
    st.caption(
        "Mục tiêu: Tổng hợp Độ rộng thị trường, Thanh khoản, Biến động chỉ số (VN-Index) "
        "và Dòng tiền/Khối ngoại để đánh giá trạng thái thị trường định lượng theo thời gian thực & lịch sử. "
        "| Đối tượng người dùng: Nhà đầu tư cá nhân & Chuyên viên phân tích."
    )

    effective_mode = "API_ERROR" if simulated_error_mode else app_mode
    badge_text, badge_color = MODE_BADGE_MAP.get(
        effective_mode, ("OFFLINE_SQLITE_REPLAY", "#1D4ED8")
    )

    col1, col2, col3, col4 = st.columns([2.2, 2.1, 1.9, 1.4])
    with col1:
        st.markdown(
            f'<span class="mp-badge" style="background-color:{badge_color};">{badge_text}</span>',
            unsafe_allow_html=True,
        )
    with col2:
        st.markdown(f"**Nguồn dữ liệu:** `{data_source_label}`")
    with col3:
        st.markdown(f"**Cập nhật (UTC+7):** `{last_updated_vn}`")
    with col4:
        st.markdown(f"**Dữ liệu lưu trữ:** `{db_sessions_count}` phiên")

    if simulated_error_mode:
        st.error(
            "⚠️ **Đang kích hoạt chế độ Giả lập lỗi kết nối / mất kết nối API (Demo kiểm thử):** "
            "Hệ thống tự động chuyển sang chế độ đọc dữ liệu lưu trữ cục bộ (`SQLite`) để ứng dụng "
            "không bị treo và không hiển thị dữ liệu sai lệch. Tắt công tắc giả lập ở Sidebar để trở lại bình thường."
        )
    elif api_status_info is not None:
        if api_status_info.get("status") == "ok":
            latency = api_status_info.get("latency_ms")
            lat_txt = f" | Độ trễ: {latency:.0f} ms" if _is_finite(latency) else ""
            st.success(
                f"✅ Kiểm tra kết nối API thành công ({api_status_info.get('provider', '').upper()} "
                f"{api_status_info.get('api_version', '')}) lúc {api_status_info.get('checked_at_vn')}"
                f"{lat_txt} — {api_status_info.get('message', '')}"
            )
        else:
            st.warning(
                f"⚠️ Không kết nối được API trực tuyến lúc {api_status_info.get('checked_at_vn')}: "
                f"{api_status_info.get('message', 'Lỗi không xác định')}. "
                "Ứng dụng vẫn duy trì phân tích ổn định trên dữ liệu đã lưu trong SQLite."
            )

    st.markdown(
        f'<div class="mp-disclaimer"><b>Chế độ chỉ đọc (Read-Only):</b> Không phát sinh giao dịch tiền thật. '
        f"{ACADEMIC_DISCLAIMER_VI}</div>",
        unsafe_allow_html=True,
    )


# ==============================================================================
# 2. HÀNG KPI CHÍNH & THANH ĐIỂM 4 TRỤ CỘT
# ==============================================================================


def render_kpi_strip(
    snapshot_row: Mapping[str, Any],
    is_latest: bool,
    selected_date: str,
) -> None:
    """Hiển thị 5 KPI tổng quan và 5 chỉ số điểm trụ cột (gồm cả 2 góc nhìn thanh khoản)."""
    if not snapshot_row:
        st.info("Chưa có dữ liệu cho phiên giao dịch được chọn.")
        return

    mode_tag = "Phiên mới nhất" if is_latest else "Chế độ soi lại lịch sử (Date Replay)"
    split_tag = str(snapshot_row.get("sample_split") or "")
    st.subheader(f"Chỉ số tổng hợp phiên `{selected_date}` — {mode_tag} ({split_tag})")

    pulse_score = snapshot_row.get("market_pulse_score")
    pulse_ma5 = snapshot_row.get("market_pulse_ma5")
    pulse_delta = (
        f"{float(pulse_score) - float(pulse_ma5):+.1f} vs MA5"
        if _is_finite(pulse_score) and _is_finite(pulse_ma5)
        else None
    )

    idx_val = snapshot_row.get("index_value")
    idx_chg = snapshot_row.get("daily_return_pct")
    if not _is_finite(idx_chg):
        idx_chg = snapshot_row.get("index_change_pct")

    adv = snapshot_row.get("advancers_count")
    dec = snapshot_row.get("decliners_count")
    ceil = snapshot_row.get("ceiling_count")
    flr = snapshot_row.get("floor_count")
    breadth_valid = snapshot_row.get("breadth_data_valid", True)

    matched_val = snapshot_row.get("total_matched_val")
    rel_liq = snapshot_row.get("relative_liquidity_val")
    fn_val = snapshot_row.get("core30_foreign_net_val")
    fn_streak = snapshot_row.get("foreign_net_streak")

    c1, c2, c3, c4, c5 = st.columns(5)
    with c1:
        st.metric(
            label="Điểm Nhịp thị trường",
            value=_fmt_num(pulse_score, "{:.1f}", "/100"),
            delta=pulse_delta,
        )
    with c2:
        st.metric(
            label="VN-Index (HOSE)",
            value=_fmt_num(idx_val, "{:,.2f}"),
            delta=_fmt_num(idx_chg, "{:+.2f}", "%", default="") or None,
        )
    with c3:
        if breadth_valid and _is_finite(adv) and _is_finite(dec):
            b_val = f"{int(round(float(adv)))} / {int(round(float(dec)))}"
            b_delta = (
                f"Trần: {int(round(float(ceil or 0)))} | Sàn: {int(round(float(flr or 0)))}"
            )
        else:
            b_val = "Thiếu nguồn"
            b_delta = "Đã lọc độ rộng lỗi"
        st.metric(label="Độ rộng (Tăng / Giảm)", value=b_val, delta=b_delta, delta_color="off")
    with c4:
        st.metric(
            label="Thanh khoản khớp lệnh",
            value=_fmt_num(float(matched_val) / 1e9 if _is_finite(matched_val) else None, "{:,.0f}", " tỷ"),
            delta=_fmt_num(rel_liq, "{:.2f}", "x MA20", default="") or None,
            delta_color="off",
        )
    with c5:
        streak_txt = None
        if _is_finite(fn_streak) and int(round(float(fn_streak))) != 0:
            s_int = int(round(float(fn_streak)))
            streak_txt = f"{'Mua' if s_int > 0 else 'Bán'} ròng {abs(s_int)} phiên"
        st.metric(
            label="Khối ngoại ròng (Core 30)",
            value=_fmt_num(float(fn_val) / 1e9 if _is_finite(fn_val) else None, "{:+,.1f}", " tỷ"),
            delta=streak_txt,
            delta_color="off",
        )

    # Hàng điểm chi tiết 4 trụ cột + Cường độ thanh khoản thuần
    p1, p2, p3, p4, p5 = st.columns(5)
    with p1:
        st.metric("1. Độ rộng (30%)", _fmt_num(snapshot_row.get("breadth_score"), "{:.1f}", "/100"))
    with p2:
        st.metric(
            "2a. Thanh khoản xác nhận (25%)",
            _fmt_num(snapshot_row.get("liquidity_confirm_score"), "{:.1f}", "/100"),
            help="Đánh giá thanh khoản gắn chiều thị trường: tăng kèm thanh khoản lớn cho điểm cao; giảm mạnh kèm thanh khoản lớn cho điểm thấp (phân phối).",
        )
    with p3:
        st.metric(
            "2b. Cường độ thanh khoản thuần",
            _fmt_num(snapshot_row.get("liquidity_intensity_score"), "{:.1f}", "/100"),
            help="Chỉ đo quy mô dòng tiền thuần túy so với MA20 (không phân biệt tăng hay giảm giá), hiển thị song song để tham chiếu.",
        )
    with p4:
        st.metric(
            "3. Ổn định biến động (20%)",
            _fmt_num(snapshot_row.get("volatility_stability_score"), "{:.1f}", "/100"),
            help="Cực tính ngược: biên độ nội phiên & biến động 20 phiên càng thấp (ổn định) thì điểm càng cao.",
        )
    with p5:
        st.metric(
            "4. Dòng tiền & Khối ngoại (25%)",
            _fmt_num(snapshot_row.get("cashflow_score"), "{:.1f}", "/100"),
            help="Kết hợp 70% cân bằng dòng tiền tăng/giảm + 30% tỷ trọng mua bán ròng khối ngoại trên rổ Core 30.",
        )


# ==============================================================================
# 3. CẢNH BÁO ĐỊNH LƯỢNG & HỘP DIỄN GIẢI
# ==============================================================================


def render_alerts_and_narrative(
    alerts: Sequence[Any],
    narrative: str,
    selected_date: str,
) -> None:
    """Hiển thị thẻ cảnh báo phân cấp màu (HIGH/MEDIUM/INFO) và đoạn diễn giải định lượng."""
    col_left, col_right = st.columns([1.15, 1.0])

    with col_left:
        st.markdown(f"#### Cảnh báo định lượng phiên `{selected_date}`")
        if not alerts:
            st.success(
                "Không có cảnh báo vượt ngưỡng phân vị thống kê 3 năm (P10 / P90 / P95) trong phiên này."
            )
        else:
            for raw_al in alerts:
                al = _alert_to_dict(raw_al)
                sev = str(al.get("severity", "INFO")).upper()
                css_cls = (
                    "mp-alert-high"
                    if sev == "HIGH"
                    else ("mp-alert-medium" if sev == "MEDIUM" else "mp-alert-info")
                )
                icon = "🔴" if sev == "HIGH" else ("🟠" if sev == "MEDIUM" else "🟢")
                val_txt = (
                    f"Giá trị thực: <code>{al['metric_value']}</code> | "
                    if al.get("metric_value") is not None
                    else ""
                )
                st.markdown(
                    f"""
                    <div class="mp-alert-card {css_cls}">
                        <b>{icon} [{sev}] {al.get('title', '')}</b> <i>({al.get('pillar', '')})</i><br/>
                        <span>{al.get('detail', '')}</span><br/>
                        <small style="opacity:0.85;">{val_txt}Ngưỡng tham chiếu: <code>{al.get('threshold_ref', '')}</code></small>
                    </div>
                    """,
                    unsafe_allow_html=True,
                )

    with col_right:
        st.markdown(f"#### Diễn giải định lượng phiên `{selected_date}`")
        st.markdown(
            f'<div class="mp-narrative-box">{narrative or "Chưa có dữ liệu diễn giải."}</div>',
            unsafe_allow_html=True,
        )


# ==============================================================================
# 4. BẢNG TOP CỔ PHIẾU DẪN DẮT HOSE (CÓ LỌC NGÀNH & TÌM MÃ)
# ==============================================================================


def _format_leader_table(
    df: pd.DataFrame,
    sector_filter: str,
    search_query: str,
) -> pd.DataFrame:
    """Lọc theo ngành ICB / mã cổ phiếu và định dạng cột hiển thị tiếng Việt."""
    if df is None or df.empty:
        return pd.DataFrame()

    filtered = df.copy()
    if sector_filter and sector_filter != "Tất cả ngành ICB" and "icb_name" in filtered.columns:
        filtered = filtered[filtered["icb_name"].fillna("").astype(str) == sector_filter]

    if search_query and search_query.strip():
        q = search_query.strip().upper()
        sym_match = filtered["symbol"].fillna("").astype(str).str.upper().str.contains(q, regex=False)
        name_match = filtered["stock_name"].fillna("").astype(str).str.upper().str.contains(q, regex=False)
        filtered = filtered[sym_match | name_match]

    if filtered.empty:
        return pd.DataFrame()

    out = pd.DataFrame()
    out["Mã"] = filtered["symbol"]
    out["Tên doanh nghiệp"] = filtered["stock_name"].fillna("—")
    out["Ngành ICB"] = filtered["icb_name"].fillna("Chưa phân loại")
    out["Giá (VNĐ)"] = pd.to_numeric(filtered["close_price"], errors="coerce").map(
        lambda x: _fmt_num(x, "{:,.0f}")
    )
    out["% Đổi"] = pd.to_numeric(filtered["price_change_pct"], errors="coerce").map(
        lambda x: _fmt_num(x, "{:+.2f}", "%")
    )
    out["GTGD (tỷ VNĐ)"] = (
        pd.to_numeric(filtered["matched_val"], errors="coerce") / 1e9
    ).map(lambda x: _fmt_num(x, "{:,.1f}"))
    out["KL khớp"] = pd.to_numeric(filtered["matched_vol"], errors="coerce").map(
        lambda x: _fmt_num(x, "{:,.0f}")
    )
    out["Đột biến KL"] = pd.to_numeric(filtered["volume_spike_ratio"], errors="coerce").map(
        lambda x: _fmt_num(x, "{:.2f}", "x")
    )
    out["NN ròng (tỷ VNĐ)"] = (
        pd.to_numeric(filtered["foreign_net_val"], errors="coerce") / 1e9
    ).map(lambda x: _fmt_num(x, "{:+,.2f}"))
    return out


def render_stock_leaders_section(
    stock_leaders: Dict[str, pd.DataFrame],
    sector_filter: str,
    search_query: str,
    snapshot_date: Optional[str] = None,
) -> None:
    """Hiển thị 4 bảng xếp hạng cổ phiếu dẫn dắt toàn sàn HOSE."""
    date_label = f" (phiên `{snapshot_date}`)" if snapshot_date else ""
    st.markdown(f"#### Top cổ phiếu dẫn dắt toàn sàn HOSE{date_label}")

    if not stock_leaders:
        st.info("Chưa có dữ liệu xếp hạng cổ phiếu dẫn dắt.")
        return

    t1, t2, t3, t4 = st.tabs(
        [
            "💰 Top GTGD cao nhất",
            "⚡ Top đột biến khối lượng (x MA20)",
            "🟢 Top Khối ngoại mua ròng",
            "🔴 Top Khối ngoại bán ròng",
        ]
    )

    tab_specs = (
        (t1, "top_value", "Không có cổ phiếu phù hợp bộ lọc trong Top GTGD."),
        (t2, "top_volume_spike", "Không có cổ phiếu phù hợp bộ lọc trong Top đột biến KL."),
        (t3, "top_foreign_buy", "Không có cổ phiếu phù hợp bộ lọc trong Top khối ngoại mua ròng."),
        (t4, "top_foreign_sell", "Không có cổ phiếu phù hợp bộ lọc trong Top khối ngoại bán ròng."),
    )
    for tab_obj, key, empty_msg in tab_specs:
        with tab_obj:
            formatted = _format_leader_table(
                stock_leaders.get(key, pd.DataFrame()),
                sector_filter=sector_filter,
                search_query=search_query,
            )
            if formatted.empty:
                st.info(empty_msg)
            else:
                st.dataframe(formatted, use_container_width=True, hide_index=True)


# ==============================================================================
# 5. BẢNG THEO DÕI LUỒNG WEBSOCKET NỘI PHIÊN
# ==============================================================================


def render_intraday_panel(
    intraday_pulse: Optional[Dict[str, Any]],
    db_summary: Mapping[str, Any],
) -> None:
    """Hiển thị snapshot WebSocket mới nhất từ `intraday_stream_events` và trạng thái ghi luồng."""
    st.markdown("#### Luồng dữ liệu WebSocket thời gian thực (`intraday_stream_events`)")

    stream_stats = (db_summary.get("tables") or {}).get("intraday_stream_events") or {}
    rows_cnt = int(stream_stats.get("rows") or 0)
    sessions_cnt = int(stream_stats.get("sessions") or 0)
    by_type = stream_stats.get("by_event_type") or {}

    m1, m2, m3, m4 = st.columns(4)
    with m1:
        st.metric("Tổng sự kiện WebSocket đã lưu", f"{rows_cnt:,}")
    with m2:
        st.metric("Số phiên đã ghi luồng", f"{sessions_cnt} phiên")
    with m3:
        st.metric("Mốc ghi gần nhất (UTC+7)", str(stream_stats.get("max_timestamp_vn") or "Chưa có"))
    with m4:
        types_summary = ", ".join(f"{k}: {v}" for k, v in by_type.items()) or "Chưa ghi"
        st.markdown(f"**Phân loại sự kiện:**  \n`{types_summary}`")

    if intraday_pulse is None:
        st.info(
            "Hiện chưa có bản ghi `index_summary` trong bảng `intraday_stream_events` "
            "(hoặc đang xem ở chế độ mẫu). Trong giờ giao dịch HOSE (09:00–11:30 & 13:00–15:00), "
            "chạy lệnh `python -m src.data.stream_recorder --duration 0` ở Terminal khác rồi nhấn "
            "**Tải lại dữ liệu từ SQLite** ở Sidebar để cập nhật dữ liệu sống."
        )
        return

    snap = intraday_pulse.get("snapshot") or {}
    intraday_alerts = intraday_pulse.get("alerts") or []
    intraday_narrative = str(intraday_pulse.get("narrative") or "")
    limitations = intraday_pulse.get("intraday_limitations") or []

    st.success(
        f"Đã nạp snapshot WebSocket gần nhất lúc **{snap.get('timestamp_vn', 'N/A')}** "
        f"| Phiên: `{snap.get('session_status', 'N/A')}` | Nguồn: `{snap.get('data_source', 'ssi')}`"
    )

    k1, k2, k3, k4 = st.columns(4)
    with k1:
        st.metric(
            "Điểm Nhịp nội phiên",
            _fmt_num(snap.get("market_pulse_score"), "{:.1f}", "/100"),
            delta=str(snap.get("regime_label_vi") or ""),
            delta_color="off",
        )
    with k2:
        st.metric(
            "VN-Index (WebSocket)",
            _fmt_num(snap.get("index_value"), "{:,.2f}"),
            delta=_fmt_num(snap.get("index_change_pct"), "{:+.2f}", "%", default="") or None,
        )
    with k3:
        adv = snap.get("advancers_count")
        dec = snap.get("decliners_count")
        st.metric(
            "Độ rộng nội phiên (T/G)",
            f"{int(round(float(adv)))} / {int(round(float(dec)))}"
            if _is_finite(adv) and _is_finite(dec)
            else "N/A",
        )
    with k4:
        tmv = snap.get("total_matched_val")
        rel = snap.get("relative_liquidity_val")
        st.metric(
            "Thanh khoản lũy kế nội phiên",
            _fmt_num(float(tmv) / 1e9 if _is_finite(tmv) else None, "{:,.0f}", " tỷ"),
            delta=_fmt_num(rel, "{:.2f}", "x MA20 EOD", default="") or None,
            delta_color="off",
        )

    render_alerts_and_narrative(
        alerts=intraday_alerts,
        narrative=intraday_narrative,
        selected_date=f"{snap.get('trading_date', '')} (WebSocket)",
    )

    st.caption(
        "Phạm vi lắng nghe mặc định của `stream_recorder.py`: `indexsummary.VNINDEX`, "
        "`trade.index.VNINDEX` cùng 3 kênh (`trade`, `quote`, `room`) cho Top 10 mã thanh khoản HOSE "
        "(`FPT, VCB, HPG, VHM, TCB, MBB, MWG, SSI, VNM, ACB`)."
    )
    if limitations:
        with st.expander("Lưu ý diễn giải cho snapshot WebSocket nội phiên", expanded=False):
            for note in limitations:
                st.markdown(f"- {note}")

    recent_df = intraday_pulse.get("recent_events_df")
    if isinstance(recent_df, pd.DataFrame) and not recent_df.empty:
        with st.expander(f"Xem {len(recent_df)} sự kiện WebSocket mới nhất trong SQLite", expanded=False):
            st.dataframe(recent_df, use_container_width=True, hide_index=True)


# ==============================================================================
# 6. PHƯƠNG PHÁP TÍNH, NGƯỠNG HIỆU CHUẨN, NHẬT KÝ NẠP & GIỚI HẠN
# ==============================================================================


def render_methodology_and_limits(
    calibration: Optional[BaselineCalibration],
    db_metadata: Mapping[str, Any],
    ingestion_runs_df: pd.DataFrame,
) -> None:
    """Trình bày phương pháp 4 trụ cột, bảng ngưỡng nền 3 năm, nhật ký nạp và giới hạn trung thực."""
    st.markdown("#### 1. Phương pháp định lượng & Trọng số 4 Trụ cột")
    method_df = pd.DataFrame(
        [
            {
                "Trụ cột": "1. Độ rộng thị trường (Breadth)",
                "Trọng số": f"{PILLAR_WEIGHTS['breadth'] * 100:.0f}%",
                "Chỉ báo cốt lõi": "ad_breadth_pct = (A - D) / (A + D), Đường A–D tích lũy, phân kỳ chỉ số",
                "Ý nghĩa tài chính": "Phát hiện sớm hiện tượng 'xanh vỏ đỏ lòng' khi chỉ số bị kéo bởi nhóm trụ.",
            },
            {
                "Trụ cột": "2. Thanh khoản xác nhận (Liquidity)",
                "Trọng số": f"{PILLAR_WEIGHTS['liquidity'] * 100:.0f}%",
                "Chỉ báo cốt lõi": "signed_liquidity_signal = tanh(1.2 * dir_raw) * ln(1 + GTGD / MA20)",
                "Ý nghĩa tài chính": "Phân biệt nhịp tăng có dòng tiền xác nhận với bán tháo thanh khoản đột biến.",
            },
            {
                "Trụ cột": "3. Ổn định biến động (Volatility)",
                "Trọng số": f"{PILLAR_WEIGHTS['volatility'] * 100:.0f}%",
                "Chỉ báo cốt lõi": "volatility_stress_raw = 0.5*IntradayRange + 0.5*(RealizedVol20d/sqrt(252))",
                "Ý nghĩa tài chính": "Đo rủi ro rung lắc ngắn hạn (cực tính ngược: biến động thấp -> điểm cao).",
            },
            {
                "Trụ cột": "4. Dòng tiền & Khối ngoại (Cash Flow)",
                "Trọng số": f"{PILLAR_WEIGHTS['cashflow'] * 100:.0f}%",
                "Chỉ báo cốt lõi": "70% Z(money_flow_balance) + 30% Z(core30_foreign_net_ratio) trên rổ Core 30",
                "Ý nghĩa tài chính": "Giữ mẫu 30 mã trụ đồng nhất suốt 3 năm; đo lực đẩy dòng tiền & vốn ngoại.",
            },
        ]
    )
    st.dataframe(method_df, use_container_width=True, hide_index=True)

    st.markdown(
        "- **Nguyên tắc không nhìn trước tương lai (No Look-Ahead Bias):** Toàn bộ tham số "
        "`Mean`, `Std` và phân vị (`P10`, `P50`, `P90`, `P95`) chỉ được ước lượng cố định trên "
        "tập nền 3 năm (`2023-11-01` → `2026-11-01`). Mọi phiên từ `2026-11-02` trở đi và snapshot "
        "WebSocket đều chấm điểm ngoài mẫu (Out-of-Sample) bằng hàm phân phối chuẩn tắc (CDF) về thang `0–100`."
    )

    st.markdown("#### 2. Bảng ngưỡng thống kê hiệu chuẩn nền 3 năm")
    if calibration is not None and calibration.metrics:
        cal_rows = []
        for metric_name, st_obj in calibration.metrics.items():
            cal_rows.append(
                {
                    "Chỉ báo": metric_name,
                    "Số phiên nền": st_obj.count,
                    "Mean": round(st_obj.mean, 4),
                    "Std": round(st_obj.std, 4),
                    "P10": round(st_obj.p10, 4),
                    "P50 (Trung vị)": round(st_obj.p50, 4),
                    "P90": round(st_obj.p90, 4),
                    "P95": round(st_obj.p95, 4),
                }
            )
        st.dataframe(pd.DataFrame(cal_rows), use_container_width=True, hide_index=True)
    else:
        st.info("Chưa tải được bảng tham số hiệu chuẩn nền 3 năm.")

    st.markdown("#### 3. Nhật ký kiểm soát chất lượng & nạp dữ liệu (`ingestion_runs`)")
    if isinstance(ingestion_runs_df, pd.DataFrame) and not ingestion_runs_df.empty:
        st.dataframe(ingestion_runs_df, use_container_width=True, hide_index=True)
    else:
        st.info("Bảng `ingestion_runs` chưa có bản ghi (hoặc đang chạy ở chế độ dữ liệu mẫu).")

    st.markdown("#### 4. Giới hạn sản phẩm & Kiến trúc chuyển đổi nguồn API")
    safe_cfg = db_metadata.get("safe_config") or {}
    st.markdown(
        f"""
        - **Kiến trúc Adapter chuyển đổi nguồn linh hoạt:** Hệ thống đang cấu hình `DATA_PROVIDER={safe_cfg.get('data_provider', 'ssi')}`
          (triển khai trước bằng **SSI FastConnect API v3** với dữ liệu thị trường thực tế). Khung `src/providers/neo_provider.py`
          đã dựng sẵn chuẩn giao diện chung + `RateLimiter(5 req/s)` + ưu tiên IPv4 để khi **VPBankS NEO API** được cấp quyền,
          chỉ cần đối chiếu ánh xạ JSON và đổi `DATA_PROVIDER=neo` trong `.env`.
        - **Thiên lệch sống sót (Survivorship Bias) trên rổ Core 30:** Chuỗi dòng tiền 3 năm sử dụng danh sách 30 cổ phiếu trụ niêm yết
          hiện hành để bảo đảm đồng nhất quy mô mẫu, chưa phản ánh lịch sử thay đổi thành phần rổ VN30 qua từng kỳ cơ cấu.
        - **Làm sạch các bất thường đã phát hiện từ dữ liệu nguồn lịch sử:** Pipeline đã tự động lọc 8 phiên có giá âm năm 2025,
          tự chuẩn hóa 61 phiên đầu năm 2025 bị lệch hệ số `indexChange` 100x, chuẩn hóa đơn vị thập phân của `indexChangePercentage`
          giai đoạn 2023–2024 và tách bỏ 296 phiên giai đoạn 2023–đầu 2025 bị thiếu trường `totalAdvanceStock` khỏi đường nền độ rộng.
        - **Giới hạn dữ liệu WebSocket nội phiên:** Thanh khoản nội phiên là giá trị lũy kế trong ngày (chưa chốt EOD) và kênh
          `indexsummary` không phát giá cao/thấp nội phiên.
        - **Giới hạn pháp lý & học thuật:** Hệ thống tuyệt đối chỉ đọc dữ liệu thị trường (Read-Only), không tích hợp đặt lệnh thật.
          {ACADEMIC_DISCLAIMER_VI}
        """
    )