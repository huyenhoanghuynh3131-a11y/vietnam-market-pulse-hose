"""
Thư viện biểu đồ Plotly tương tác cho bảng điều khiển 'Nhịp thị trường Việt Nam' (HOSE).

Thiết kế trực quan & ổn định:
- Xử lý an toàn mọi trường hợp DataFrame rỗng hoặc giá trị NaN (không crash).
- Không dùng `add_vline(..., annotation_text=...)` trực tiếp trên trục chuỗi ngày để
  tránh lỗi tương thích giữa các phiên bản Plotly 5.x; thay bằng `add_shape` + `add_annotation`.
- Định dạng tiếng Việt nhất quán: điểm, %, tỷ VNĐ, lần (x MA20).
"""

from __future__ import annotations

import math
from typing import Any, Mapping, Optional

import pandas as pd
import plotly.graph_objects as go
from plotly.subplots import make_subplots

from src.analytics.calibration import BaselineCalibration

BASE_FONT = dict(family="Segoe UI, Roboto, Arial, sans-serif", size=12)
GRID_COLOR = "rgba(148, 163, 184, 0.22)"


def _is_finite(val: Any) -> bool:
    if val is None:
        return False
    try:
        f_val = float(val)
    except (TypeError, ValueError):
        return False
    return not (math.isnan(f_val) or math.isinf(f_val))


def _empty_figure(message: str, height: int = 340) -> go.Figure:
    """Trả về khung biểu đồ thông báo thân thiện khi thiếu dữ liệu."""
    fig = go.Figure()
    fig.add_annotation(
        text=message,
        xref="paper",
        yref="paper",
        x=0.5,
        y=0.5,
        showarrow=False,
        font=dict(size=14, color="#64748B"),
    )
    fig.update_layout(
        height=height,
        margin=dict(l=20, r=20, t=30, b=20),
        xaxis=dict(visible=False),
        yaxis=dict(visible=False),
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
        font=BASE_FONT,
    )
    return fig


def _add_baseline_split_marker(
    fig: go.Figure,
    dates: pd.Series,
    baseline_end_date: str,
    max_row: int = 2,
) -> None:
    """Vẽ đường phân tách tập nền 3 năm vs tập Ngoài mẫu (Out-of-Sample) an toàn mọi bản Plotly."""
    if dates.empty or not baseline_end_date:
        return
    min_d = str(dates.min())
    max_d = str(dates.max())
    if not (min_d < baseline_end_date < max_d):
        return

    for row_idx in range(1, max_row + 1):
        xref = "x" if row_idx == 1 else f"x{row_idx}"
        yref = "y domain" if row_idx == 1 else f"y{row_idx} domain"
        fig.add_shape(
            type="line",
            x0=baseline_end_date,
            x1=baseline_end_date,
            y0=0,
            y1=1,
            xref=xref,
            yref=yref,
            line=dict(color="#6366F1", width=1.6, dash="dash"),
        )
        fig.add_shape(
            type="rect",
            x0=baseline_end_date,
            x1=max_d,
            y0=0,
            y1=1,
            xref=xref,
            yref=yref,
            fillcolor="rgba(99, 102, 241, 0.06)",
            line_width=0,
            layer="below",
        )

    fig.add_annotation(
        x=baseline_end_date,
        y=1.02,
        xref="x",
        yref="paper",
        text="Mốc ngoài mẫu (OOS)",
        showarrow=False,
        xanchor="left",
        font=dict(size=11, color="#4F46E5"),
        bgcolor="rgba(238, 242, 255, 0.85)",
    )


# ==============================================================================
# 1. BIỂU ĐỒ ĐỒNG HỒ (GAUGE) & SO SÁNH 4 TRỤ CỘT
# ==============================================================================


def build_pulse_gauge(
    score: Any,
    regime_label: str,
    regime_color: str,
) -> go.Figure:
    """Biểu đồ đồng hồ Điểm Nhịp thị trường (0–100) với 5 dải màu trạng thái."""
    if not _is_finite(score):
        return _empty_figure("Chưa có điểm Nhịp thị trường cho phiên này.", height=290)

    val = round(float(score), 1)
    fig = go.Figure(
        go.Indicator(
            mode="gauge+number",
            value=val,
            number={"suffix": " / 100", "font": {"size": 30, "color": regime_color}},
            title={
                "text": f"<b>{regime_label}</b>",
                "font": {"size": 15, "color": regime_color},
            },
            gauge={
                "axis": {"range": [0, 100], "tickwidth": 1, "tickvals": [0, 25, 40, 60, 75, 100]},
                "bar": {"color": regime_color, "thickness": 0.28},
                "bgcolor": "rgba(0,0,0,0)",
                "borderwidth": 1,
                "bordercolor": GRID_COLOR,
                "steps": [
                    {"range": [0, 25], "color": "rgba(220, 38, 38, 0.18)"},
                    {"range": [25, 40], "color": "rgba(249, 115, 22, 0.18)"},
                    {"range": [40, 60], "color": "rgba(234, 179, 8, 0.18)"},
                    {"range": [60, 75], "color": "rgba(34, 197, 94, 0.18)"},
                    {"range": [75, 100], "color": "rgba(22, 163, 74, 0.24)"},
                ],
                "threshold": {
                    "line": {"color": "#1E293B", "width": 2},
                    "thickness": 0.75,
                    "value": val,
                },
            },
        )
    )
    fig.update_layout(
        height=290,
        margin=dict(l=20, r=20, t=55, b=10),
        paper_bgcolor="rgba(0,0,0,0)",
        font=BASE_FONT,
    )
    return fig


def build_pillars_bar_chart(summary_row: Mapping[str, Any]) -> go.Figure:
    """
    Biểu đồ cột ngang so sánh 4 trụ cột cấu thành điểm Nhịp thị trường
    kèm thanh tham chiếu riêng cho Cường độ thanh khoản thuần túy.
    """
    items = [
        ("Độ rộng thị trường (30%)", summary_row.get("breadth_score"), False),
        ("Thanh khoản xác nhận (25%)", summary_row.get("liquidity_confirm_score"), False),
        ("Ổn định biến động (20%)", summary_row.get("volatility_stability_score"), False),
        ("Dòng tiền & Khối ngoại (25%)", summary_row.get("cashflow_score"), False),
        ("Cường độ thanh khoản thuần (tham chiếu)", summary_row.get("liquidity_intensity_score"), True),
    ]

    labels = []
    values = []
    colors = []
    texts = []

    for label, raw_v, is_ref in items:
        labels.append(label)
        if _is_finite(raw_v):
            v = round(float(raw_v), 1)
            values.append(v)
            texts.append(f"{v:.1f}")
            if is_ref:
                colors.append("#64748B")
            elif v >= 75:
                colors.append("#16A34A")
            elif v >= 60:
                colors.append("#22C55E")
            elif v >= 40:
                colors.append("#EAB308")
            elif v >= 25:
                colors.append("#F97316")
            else:
                colors.append("#DC2626")
        else:
            values.append(0.0)
            texts.append("N/A")
            colors.append("#CBD5E1")

    fig = go.Figure(
        go.Bar(
            x=values,
            y=labels,
            orientation="h",
            marker=dict(color=colors, line=dict(width=0.5, color="rgba(15,23,42,0.2)")),
            text=texts,
            textposition="outside",
            hovertemplate="<b>%{y}</b><br>Điểm: %{x:.1f}/100<extra></extra>",
        )
    )
    fig.add_shape(
        type="line",
        x0=50,
        x1=50,
        y0=-0.5,
        y1=len(labels) - 0.5,
        line=dict(color="#94A3B8", width=1.2, dash="dot"),
    )
    fig.update_layout(
        title=dict(text="Phân rã điểm 4 Trụ cột & Cường độ thanh khoản thuần", font=dict(size=14)),
        height=290,
        margin=dict(l=10, r=40, t=42, b=18),
        xaxis=dict(range=[0, 112], title="Điểm chuẩn hóa (0–100)", gridcolor=GRID_COLOR),
        yaxis=dict(autorange="reversed"),
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
        font=BASE_FONT,
    )
    return fig


# ==============================================================================
# 2. BIỂU ĐỒ CHUỖI THỜI GIAN VN-INDEX & MARKET PULSE SCORE
# ==============================================================================


def build_index_and_pulse_chart(
    df: pd.DataFrame,
    baseline_end_date: str,
    selected_date: Optional[str] = None,
) -> go.Figure:
    """
    Biểu đồ 2 tầng:
    - Tầng trên: Đường VN-Index kèm điểm đánh dấu phân kỳ (Xanh vỏ đỏ lòng / Đỏ vỏ xanh lòng).
    - Tầng dưới: Chỉ số Nhịp thị trường (`market_pulse_score`) + đường `MA5` + các vạch ngưỡng 25/40/60/75.
    """
    if df is None or df.empty:
        return _empty_figure("Không có dữ liệu chuỗi thời gian trong khoảng ngày đã chọn.", height=520)

    plot_df = df.sort_values("trading_date").copy()
    dates = plot_df["trading_date"].astype(str)

    fig = make_subplots(
        rows=2,
        cols=1,
        shared_xaxes=True,
        vertical_spacing=0.08,
        row_heights=[0.52, 0.48],
        subplot_titles=(
            "Diễn biến VN-Index & Điểm phân kỳ Độ rộng",
            "Chỉ số Nhịp thị trường (Market Pulse Score 0–100) & MA5",
        ),
    )

    # Tầng 1: VN-Index
    fig.add_trace(
        go.Scatter(
            x=dates,
            y=plot_df["index_value"],
            name="VN-Index",
            mode="lines",
            line=dict(color="#2563EB", width=2.0),
            hovertemplate="Ngày: %{x}<br>VN-Index: %{y:,.2f} điểm<extra></extra>",
        ),
        row=1,
        col=1,
    )

    # Điểm đánh dấu phân kỳ Xanh vỏ đỏ lòng / Đỏ vỏ xanh lòng
    if "breadth_divergence" in plot_df.columns:
        green_red = plot_df[plot_df["breadth_divergence"] == "GREEN_OUTSIDE_RED_INSIDE"]
        if not green_red.empty:
            fig.add_trace(
                go.Scatter(
                    x=green_red["trading_date"].astype(str),
                    y=green_red["index_value"],
                    name="Xanh vỏ đỏ lòng",
                    mode="markers",
                    marker=dict(color="#DC2626", size=8, symbol="triangle-down"),
                    hovertemplate="<b>Xanh vỏ đỏ lòng</b><br>Ngày: %{x}<br>VN-Index: %{y:,.2f}<extra></extra>",
                ),
                row=1,
                col=1,
            )

        red_green = plot_df[plot_df["breadth_divergence"] == "RED_OUTSIDE_GREEN_INSIDE"]
        if not red_green.empty:
            fig.add_trace(
                go.Scatter(
                    x=red_green["trading_date"].astype(str),
                    y=red_green["index_value"],
                    name="Đỏ vỏ xanh lòng",
                    mode="markers",
                    marker=dict(color="#16A34A", size=8, symbol="triangle-up"),
                    hovertemplate="<b>Đỏ vỏ xanh lòng</b><br>Ngày: %{x}<br>VN-Index: %{y:,.2f}<extra></extra>",
                ),
                row=1,
                col=1,
            )

    # Tầng 2: Market Pulse Score + MA5
    fig.add_trace(
        go.Scatter(
            x=dates,
            y=plot_df["market_pulse_score"],
            name="Market Pulse Score",
            mode="lines",
            line=dict(color="#0F766E", width=1.6),
            fill="tozeroy",
            fillcolor="rgba(15, 118, 110, 0.10)",
            hovertemplate="Ngày: %{x}<br>Nhịp thị trường: %{y:.1f}/100<extra></extra>",
        ),
        row=2,
        col=1,
    )

    if "market_pulse_ma5" in plot_df.columns:
        fig.add_trace(
            go.Scatter(
                x=dates,
                y=plot_df["market_pulse_ma5"],
                name="Nhịp MA5",
                mode="lines",
                line=dict(color="#F59E0B", width=2.0),
                hovertemplate="Ngày: %{x}<br>Nhịp MA5: %{y:.1f}/100<extra></extra>",
            ),
            row=2,
            col=1,
        )

    # Vạch ngưỡng 5 trạng thái (25 / 40 / 60 / 75) ở tầng dưới
    for level, color in ((75, "#16A34A"), (60, "#22C55E"), (40, "#F97316"), (25, "#DC2626")):
        fig.add_shape(
            type="line",
            x0=0,
            x1=1,
            y0=level,
            y1=level,
            xref="x2 domain",
            yref="y2",
            line=dict(color=color, width=1.0, dash="dot"),
        )

    # Đánh dấu phiên đang soi chi tiết (Date Replay) nếu nằm trong khung hiển thị
    if selected_date and str(selected_date) in set(dates):
        sel_row = plot_df[plot_df["trading_date"].astype(str) == str(selected_date)].iloc[-1]
        if _is_finite(sel_row.get("index_value")):
            fig.add_trace(
                go.Scatter(
                    x=[str(selected_date)],
                    y=[float(sel_row["index_value"])],
                    name=f"Phiên đang soi ({selected_date})",
                    mode="markers",
                    marker=dict(color="#7C3AED", size=11, symbol="diamond", line=dict(width=1.5, color="#FFFFFF")),
                    hovertemplate="<b>Phiên đang soi</b><br>Ngày: %{x}<br>VN-Index: %{y:,.2f}<extra></extra>",
                ),
                row=1,
                col=1,
            )

    _add_baseline_split_marker(fig, dates, baseline_end_date, max_row=2)

    fig.update_yaxes(title_text="VN-Index (điểm)", gridcolor=GRID_COLOR, row=1, col=1)
    fig.update_yaxes(title_text="Điểm (0–100)", range=[0, 102], gridcolor=GRID_COLOR, row=2, col=1)
    fig.update_xaxes(gridcolor=GRID_COLOR, showgrid=True)

    fig.update_layout(
        height=540,
        margin=dict(l=15, r=15, t=45, b=20),
        legend=dict(orientation="h", yanchor="bottom", y=1.04, xanchor="left", x=0),
        hovermode="x unified",
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
        font=BASE_FONT,
    )
    return fig


# ==============================================================================
# 3. BIỂU ĐỒ TRỤ CỘT 1 & 2: ĐỘ RỘNG & THANH KHOẢN
# ==============================================================================


def build_breadth_and_liquidity_chart(
    df: pd.DataFrame,
    calibration: Optional[BaselineCalibration],
) -> go.Figure:
    """
    Biểu đồ 2 tầng cho Trụ cột 1 & Trụ cột 2:
    - Tầng trên: Độ rộng `ad_breadth_pct` (cột) + Đường A–D tích lũy (`ad_line`, trục phải).
    - Tầng dưới: Thanh khoản khớp lệnh toàn sàn (tỷ VNĐ) so với đường `matched_val_ma20`.
    """
    if df is None or df.empty:
        return _empty_figure("Không có dữ liệu Độ rộng & Thanh khoản trong khoảng đã chọn.", height=520)

    plot_df = df.sort_values("trading_date").copy()
    dates = plot_df["trading_date"].astype(str)

    fig = make_subplots(
        rows=2,
        cols=1,
        shared_xaxes=True,
        vertical_spacing=0.10,
        specs=[[{"secondary_y": True}], [{"secondary_y": False}]],
        subplot_titles=(
            "Trụ cột 1: Độ rộng A–D chuẩn hóa ([-1, +1]) & Đường A–D tích lũy",
            "Trụ cột 2: Giá trị khớp lệnh HOSE (tỷ VNĐ) & Trung bình trượt 20 phiên (MA20)",
        ),
    )

    breadth_vals = pd.to_numeric(plot_df["ad_breadth_pct"], errors="coerce")
    breadth_colors = [
        "#16A34A" if (_is_finite(v) and float(v) >= 0) else "#DC2626"
        for v in breadth_vals
    ]

    fig.add_trace(
        go.Bar(
            x=dates,
            y=breadth_vals,
            name="Độ rộng A–D (%)",
            marker_color=breadth_colors,
            opacity=0.72,
            hovertemplate="Ngày: %{x}<br>A–D chuẩn hóa: %{y:+.2f}<extra></extra>",
        ),
        row=1,
        col=1,
        secondary_y=False,
    )

    if "ad_line" in plot_df.columns and plot_df["ad_line"].notna().any():
        fig.add_trace(
            go.Scatter(
                x=dates,
                y=plot_df["ad_line"],
                name="Đường A–D tích lũy",
                mode="lines",
                line=dict(color="#1D4ED8", width=1.8),
                hovertemplate="Ngày: %{x}<br>A–D tích lũy: %{y:,.0f}<extra></extra>",
            ),
            row=1,
            col=1,
            secondary_y=True,
        )

    # Tầng 2: Thanh khoản khớp lệnh (tỷ VNĐ) + MA20 + băng P90/P10 dựa trên MA20
    matched_bil = pd.to_numeric(plot_df["total_matched_val"], errors="coerce") / 1e9
    ma20_bil = pd.to_numeric(plot_df["matched_val_ma20"], errors="coerce") / 1e9

    fig.add_trace(
        go.Bar(
            x=dates,
            y=matched_bil,
            name="GTGD khớp lệnh (tỷ VNĐ)",
            marker_color="rgba(37, 99, 235, 0.55)",
            hovertemplate="Ngày: %{x}<br>GTGD khớp: %{y:,.1f} tỷ VNĐ<extra></extra>",
        ),
        row=2,
        col=1,
    )
    fig.add_trace(
        go.Scatter(
            x=dates,
            y=ma20_bil,
            name="MA20 GTGD (tỷ VNĐ)",
            mode="lines",
            line=dict(color="#EA580C", width=2.2),
            hovertemplate="Ngày: %{x}<br>MA20: %{y:,.1f} tỷ VNĐ<extra></extra>",
        ),
        row=2,
        col=1,
    )

    liq_stats = calibration.get_metric("relative_liquidity_val") if calibration else None
    if liq_stats is not None:
        fig.add_trace(
            go.Scatter(
                x=dates,
                y=ma20_bil * liq_stats.p90,
                name=f"Ngưỡng bùng nổ P90 ({liq_stats.p90:.2f}x MA20)",
                mode="lines",
                line=dict(color="#16A34A", width=1.2, dash="dash"),
                hovertemplate="Ngưỡng P90: %{y:,.1f} tỷ VNĐ<extra></extra>",
            ),
            row=2,
            col=1,
        )
        fig.add_trace(
            go.Scatter(
                x=dates,
                y=ma20_bil * liq_stats.p10,
                name=f"Ngưỡng cạn kiệt P10 ({liq_stats.p10:.2f}x MA20)",
                mode="lines",
                line=dict(color="#DC2626", width=1.2, dash="dot"),
                hovertemplate="Ngưỡng P10: %{y:,.1f} tỷ VNĐ<extra></extra>",
            ),
            row=2,
            col=1,
        )

    fig.update_yaxes(title_text="A–D chuẩn hóa", range=[-1.05, 1.05], gridcolor=GRID_COLOR, row=1, col=1, secondary_y=False)
    fig.update_yaxes(title_text="A–D tích lũy", showgrid=False, row=1, col=1, secondary_y=True)
    fig.update_yaxes(title_text="Tỷ VNĐ", gridcolor=GRID_COLOR, row=2, col=1)
    fig.update_xaxes(gridcolor=GRID_COLOR)

    fig.update_layout(
        height=540,
        margin=dict(l=15, r=15, t=45, b=20),
        legend=dict(orientation="h", yanchor="bottom", y=1.04, xanchor="left", x=0),
        hovermode="x unified",
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
        font=BASE_FONT,
    )
    return fig


# ==============================================================================
# 4. BIỂU ĐỒ TRỤ CỘT 3 & 4: BIẾN ĐỘNG & DÒNG TIỀN KHỐI NGOẠI
# ==============================================================================


def build_volatility_and_cashflow_chart(
    df: pd.DataFrame,
    calibration: Optional[BaselineCalibration],
) -> go.Figure:
    """
    Biểu đồ 2 tầng cho Trụ cột 3 & Trụ cột 4:
    - Tầng trên: Độ biến động thực hiện 20 phiên (%/năm) & Biên độ nội phiên (%).
    - Tầng dưới: Giá trị mua/bán ròng khối ngoại rổ Core 30 (tỷ VNĐ) & Cân bằng dòng tiền `money_flow_balance`.
    """
    if df is None or df.empty:
        return _empty_figure("Không có dữ liệu Biến động & Dòng tiền trong khoảng đã chọn.", height=520)

    plot_df = df.sort_values("trading_date").copy()
    dates = plot_df["trading_date"].astype(str)

    fig = make_subplots(
        rows=2,
        cols=1,
        shared_xaxes=True,
        vertical_spacing=0.10,
        specs=[[{"secondary_y": True}], [{"secondary_y": True}]],
        subplot_titles=(
            "Trụ cột 3: Biến động thực hiện 20 phiên (%/năm) & Biên độ nội phiên (%)",
            "Trụ cột 4: Mua/Bán ròng khối ngoại rổ Core 30 (tỷ VNĐ) & Cân bằng dòng tiền",
        ),
    )

    # Tầng 1: Realized Vol 20d (trục trái) + Intraday Range % (trục phải)
    fig.add_trace(
        go.Scatter(
            x=dates,
            y=plot_df["realized_vol_20d"],
            name="Biến động 20 phiên (%/năm)",
            mode="lines",
            line=dict(color="#7C3AED", width=2.0),
            hovertemplate="Ngày: %{x}<br>Realized Vol 20d: %{y:.2f}%/năm<extra></extra>",
        ),
        row=1,
        col=1,
        secondary_y=False,
    )

    fig.add_trace(
        go.Bar(
            x=dates,
            y=plot_df["intraday_range_pct"],
            name="Biên độ nội phiên (%)",
            marker_color="rgba(249, 115, 22, 0.42)",
            hovertemplate="Ngày: %{x}<br>Biên độ nội phiên: %{y:.2f}%<extra></extra>",
        ),
        row=1,
        col=1,
        secondary_y=True,
    )

    rvol_stats = calibration.get_metric("realized_vol_20d") if calibration else None
    if rvol_stats is not None:
        fig.add_shape(
            type="line",
            x0=0,
            x1=1,
            y0=rvol_stats.p90,
            y1=rvol_stats.p90,
            xref="x domain",
            yref="y",
            line=dict(color="#DC2626", width=1.2, dash="dash"),
        )
        fig.add_annotation(
            x=0.01,
            y=rvol_stats.p90,
            xref="x domain",
            yref="y",
            text=f"Ngưỡng P90 Vol 20d ({rvol_stats.p90:.1f}%)",
            showarrow=False,
            yanchor="bottom",
            font=dict(size=10, color="#DC2626"),
        )

    # Tầng 2: Khối ngoại ròng Core 30 (tỷ VNĐ) + Money Flow Balance [-1, 1]
    fn_bil = pd.to_numeric(plot_df["core30_foreign_net_val"], errors="coerce") / 1e9
    fn_colors = [
        "#16A34A" if (_is_finite(v) and float(v) >= 0) else "#DC2626"
        for v in fn_bil
    ]
    fig.add_trace(
        go.Bar(
            x=dates,
            y=fn_bil,
            name="Khối ngoại ròng Core 30 (tỷ VNĐ)",
            marker_color=fn_colors,
            opacity=0.78,
            hovertemplate="Ngày: %{x}<br>NN ròng Core 30: %{y:+,.1f} tỷ VNĐ<extra></extra>",
        ),
        row=2,
        col=1,
        secondary_y=False,
    )

    if "money_flow_balance" in plot_df.columns:
        fig.add_trace(
            go.Scatter(
                x=dates,
                y=plot_df["money_flow_balance"],
                name="Cân bằng dòng tiền ([-1, +1])",
                mode="lines",
                line=dict(color="#0284C7", width=1.7),
                hovertemplate="Ngày: %{x}<br>Cân bằng dòng tiền: %{y:+.2f}<extra></extra>",
            ),
            row=2,
            col=1,
            secondary_y=True,
        )

    fig.update_yaxes(title_text="Vol 20d (%/năm)", gridcolor=GRID_COLOR, row=1, col=1, secondary_y=False)
    fig.update_yaxes(title_text="Biên độ ngày (%)", showgrid=False, row=1, col=1, secondary_y=True)
    fig.update_yaxes(title_text="NN ròng (tỷ VNĐ)", gridcolor=GRID_COLOR, row=2, col=1, secondary_y=False)
    fig.update_yaxes(title_text="Cân bằng dòng tiền", range=[-1.1, 1.1], showgrid=False, row=2, col=1, secondary_y=True)
    fig.update_xaxes(gridcolor=GRID_COLOR)

    fig.update_layout(
        height=540,
        margin=dict(l=15, r=15, t=45, b=20),
        legend=dict(orientation="h", yanchor="bottom", y=1.04, xanchor="left", x=0),
        hovermode="x unified",
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
        font=BASE_FONT,
    )
    return fig


# ==============================================================================
# 5. BIỂU ĐỒ DÒNG TIỀN NGÀNH ICB & SO SÁNH PHÂN BỐ TRẠNG THÁI (IS vs OOS)
# ==============================================================================


def build_sector_cashflow_chart(sector_df: pd.DataFrame, top_n: int = 12) -> go.Figure:
    """Biểu đồ ngang 2 cột: Thanh khoản khớp lệnh & Mua bán ròng khối ngoại theo ngành ICB."""
    if sector_df is None or sector_df.empty:
        return _empty_figure("Chưa có dữ liệu mặt cắt ngành ICB.", height=400)

    top_df = sector_df.sort_values("total_matched_val", ascending=False).head(top_n).copy()
    top_df["matched_bil"] = pd.to_numeric(top_df["total_matched_val"], errors="coerce") / 1e9
    top_df["net_flow_bil"] = pd.to_numeric(top_df["net_money_flow_val"], errors="coerce") / 1e9
    top_df["foreign_bil"] = pd.to_numeric(top_df["foreign_net_val"], errors="coerce") / 1e9

    fig = make_subplots(
        rows=1,
        cols=2,
        shared_yaxes=True,
        horizontal_spacing=0.06,
        subplot_titles=(
            f"Top {len(top_df)} ngành ICB theo GTGD khớp lệnh (tỷ VNĐ)",
            "Giá trị mua/bán ròng khối ngoại theo ngành (tỷ VNĐ)",
        ),
    )

    flow_colors = [
        "#16A34A" if (_is_finite(v) and float(v) >= 0) else "#DC2626"
        for v in top_df["net_flow_bil"]
    ]
    fig.add_trace(
        go.Bar(
            x=top_df["matched_bil"],
            y=top_df["icb_name"],
            orientation="h",
            name="GTGD khớp lệnh (màu theo dòng tiền ròng)",
            marker_color=flow_colors,
            opacity=0.82,
            customdata=top_df[["advancers_count", "decliners_count", "avg_change_pct"]],
            hovertemplate=(
                "<b>%{y}</b><br>GTGD: %{x:,.1f} tỷ VNĐ<br>"
                "Tăng/Giảm: %{customdata[0]}/%{customdata[1]}<br>"
                "% TB ngành: %{customdata[2]:+.2f}%<extra></extra>"
            ),
        ),
        row=1,
        col=1,
    )

    foreign_colors = [
        "#0284C7" if (_is_finite(v) and float(v) >= 0) else "#E11D48"
        for v in top_df["foreign_bil"]
    ]
    fig.add_trace(
        go.Bar(
            x=top_df["foreign_bil"],
            y=top_df["icb_name"],
            orientation="h",
            name="Khối ngoại ròng (tỷ VNĐ)",
            marker_color=foreign_colors,
            opacity=0.85,
            hovertemplate="<b>%{y}</b><br>Khối ngoại ròng: %{x:+,.1f} tỷ VNĐ<extra></extra>",
        ),
        row=1,
        col=2,
    )

    fig.update_yaxes(autorange="reversed", row=1, col=1)
    fig.update_yaxes(autorange="reversed", row=1, col=2)
    fig.update_xaxes(title_text="Tỷ VNĐ", gridcolor=GRID_COLOR, row=1, col=1)
    fig.update_xaxes(title_text="Tỷ VNĐ (dương = mua ròng)", gridcolor=GRID_COLOR, row=1, col=2)

    fig.update_layout(
        height=430,
        margin=dict(l=15, r=15, t=45, b=20),
        showlegend=False,
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
        font=BASE_FONT,
    )
    return fig


def build_regime_comparison_chart(
    dist_baseline: pd.DataFrame,
    dist_oos: pd.DataFrame,
) -> go.Figure:
    """Biểu đồ cột nhóm so sánh tỷ trọng (%) 5 trạng thái: Nền 3 năm vs Ngoài mẫu."""
    if dist_baseline is None or dist_baseline.empty:
        return _empty_figure("Chưa có dữ liệu thống kê phân bố trạng thái.", height=340)

    merged = dist_baseline[["regime_code", "regime_label_vi", "sessions", "share_pct"]].merge(
        dist_oos[["regime_code", "sessions", "share_pct"]]
        if dist_oos is not None and not dist_oos.empty
        else pd.DataFrame(columns=["regime_code", "sessions", "share_pct"]),
        on="regime_code",
        how="left",
        suffixes=("_base", "_oos"),
    ).fillna(0)

    fig = go.Figure()
    fig.add_trace(
        go.Bar(
            x=merged["regime_label_vi"],
            y=merged["share_pct_base"],
            name="Tập nền 3 năm (In-Sample)",
            marker_color="#3B82F6",
            text=[f"{v:.1f}%" for v in merged["share_pct_base"]],
            textposition="outside",
            customdata=merged["sessions_base"],
            hovertemplate="<b>%{x}</b><br>Nền 3Y: %{y:.2f}% (%{customdata} phiên)<extra></extra>",
        )
    )
    fig.add_trace(
        go.Bar(
            x=merged["regime_label_vi"],
            y=merged["share_pct_oos"],
            name="Tập nối tiếp (Out-of-Sample)",
            marker_color="#F59E0B",
            text=[f"{v:.1f}%" for v in merged["share_pct_oos"]],
            textposition="outside",
            customdata=merged["sessions_oos"],
            hovertemplate="<b>%{x}</b><br>Ngoài mẫu: %{y:.2f}% (%{customdata} phiên)<extra></extra>",
        )
    )

    max_y = max(
        float(merged["share_pct_base"].max() if not merged.empty else 0),
        float(merged["share_pct_oos"].max() if not merged.empty else 0),
        20.0,
    )
    fig.update_layout(
        title=dict(text="So sánh phân bố 5 trạng thái: Nền 3 năm (In-Sample) vs Ngoài mẫu (Out-of-Sample)", font=dict(size=14)),
        barmode="group",
        height=360,
        margin=dict(l=15, r=15, t=55, b=20),
        yaxis=dict(title="Tỷ trọng (%)", range=[0, min(105.0, max_y * 1.25)], gridcolor=GRID_COLOR),
        legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="left", x=0),
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
        font=BASE_FONT,
    )
    return fig