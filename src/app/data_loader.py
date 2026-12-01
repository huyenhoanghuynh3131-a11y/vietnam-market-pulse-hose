"""
Tầng nạp dữ liệu, bộ nhớ đệm (`st.cache_data`), kiểm tra kết nối API thủ công
và cơ chế dự phòng mẫu (`data_sample/`) cho giao diện Streamlit.

Đặc điểm an toàn:
- KHÔNG tự động gọi mạng/API khi mới mở ứng dụng (chỉ gọi khi người dùng nhấn nút
  "Kiểm tra kết nối API") nhằm tránh treo giao diện nếu mất mạng hoặc đổi IP.
- Tự động fallback sang `data_sample/` nếu chưa có `data/market_pulse.db`.
- Tuyệt đối không trả ra khóa bí mật, token hay địa chỉ IP lên giao diện.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Dict, List, Optional

import pandas as pd
import streamlit as st

from src.analytics.alerts import evaluate_daily_alerts
from src.analytics.calibration import BaselineCalibration
from src.analytics.market_pulse import (
    PILLAR_WEIGHTS,
    REGIME_DEFINITIONS,
    generate_market_narrative,
)
from src.analytics.pipeline import MarketPulsePipeline
from src.config import (
    AppConfig,
    get_safe_config_summary,
    load_config,
    setup_logging,
    validate_required_env,
)
from src.data.database import MarketDatabase
from src.finance.cashflow import (
    compute_sector_cashflow_snapshot,
    compute_stock_leaders_snapshot,
)
from src.providers.base import ProviderError, format_timestamp_vn, now_vn
from src.providers.factory import create_market_provider


def _compute_regime_dist(df: pd.DataFrame) -> pd.DataFrame:
    """Tính phân bố 5 trạng thái thị trường (dùng khi chạy chế độ SAMPLE_FALLBACK)."""
    total = len(df)
    rows: List[Dict[str, Any]] = []
    for _, code, label_vi, color in REGIME_DEFINITIONS:
        cnt = int((df["regime_code"] == code).sum()) if total > 0 and "regime_code" in df.columns else 0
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


def _load_sample_fallback_bundle(cfg: AppConfig, reason: str) -> Dict[str, Any]:
    """
    Nạp bộ dữ liệu mẫu thật từ `data_sample/` khi chưa có `data/market_pulse.db`
    hoặc người dùng bật chế độ kiểm thử fallback.
    """
    sample_dir: Path = cfg.data_sample_dir
    daily_csv = sample_dir / "market_pulse_daily_sample.csv"
    cal_json = sample_dir / "baseline_calibration.json"
    loaded_at_vn = format_timestamp_vn(now_vn(cfg.timeframe.timezone_name))

    if not daily_csv.exists() or not cal_json.exists():
        return {
            "ok": False,
            "app_mode": "API_ERROR",
            "loaded_at_vn": loaded_at_vn,
            "error_message": (
                f"Không tìm thấy cơ sở dữ liệu SQLite ({reason}) và thiếu bộ tệp mẫu "
                "trong `data_sample/`. Vui lòng chạy `python -m src.data.ingest_historical --mode full` "
                "và `python -m src.analytics.pipeline` trước khi mở bảng điều khiển."
            ),
            "daily_pulse_df": pd.DataFrame(),
            "calibration": None,
            "latest_summary": {},
            "latest_alerts": [],
            "latest_narrative": "",
            "sector_snapshot_df": pd.DataFrame(),
            "stock_leaders": {},
            "regime_distribution_baseline": pd.DataFrame(),
            "regime_distribution_oos": pd.DataFrame(),
        }

    daily_df = pd.read_csv(daily_csv, encoding="utf-8-sig")
    daily_df["trading_date"] = daily_df["trading_date"].astype(str)
    daily_df = daily_df.sort_values("trading_date").reset_index(drop=True)
    calibration = BaselineCalibration.load_json(cal_json)

    # Tải mặt cắt ngành ICB & cổ phiếu dẫn dắt từ CSV mẫu nếu có
    sector_snapshot_df = pd.DataFrame()
    stock_leaders: Dict[str, pd.DataFrame] = {}
    stock_snapshot_date: Optional[str] = None

    sec_csv = sample_dir / "securities_master_sample.csv"
    stk_csv = sample_dir / "stock_daily_sample.csv"
    flw_csv = sample_dir / "foreign_flow_daily_sample.csv"
    if sec_csv.exists() and stk_csv.exists() and flw_csv.exists():
        try:
            sec_df = pd.read_csv(sec_csv, encoding="utf-8-sig")
            stk_df = pd.read_csv(stk_csv, encoding="utf-8-sig")
            flw_df = pd.read_csv(flw_csv, encoding="utf-8-sig")
            if not stk_df.empty:
                stk_df["trading_date"] = stk_df["trading_date"].astype(str)
                flw_df["trading_date"] = flw_df["trading_date"].astype(str)
                stock_snapshot_date = str(stk_df["trading_date"].max())
                sector_snapshot_df = compute_sector_cashflow_snapshot(
                    stock_df=stk_df,
                    foreign_df=flw_df,
                    securities_df=sec_df,
                    trading_date=stock_snapshot_date,
                )
                stock_leaders = compute_stock_leaders_snapshot(
                    stock_df=stk_df,
                    foreign_df=flw_df,
                    securities_df=sec_df,
                    trading_date=stock_snapshot_date,
                    top_n=10,
                )
        except Exception:  # noqa: BLE001
            sector_snapshot_df = pd.DataFrame()
            stock_leaders = {}

    latest_row = daily_df.iloc[-1].to_dict() if not daily_df.empty else {}
    latest_alerts = evaluate_daily_alerts(latest_row, calibration) if latest_row else []
    latest_narrative = (
        generate_market_narrative(latest_row, latest_alerts) if latest_row else ""
    )

    baseline_part = daily_df[daily_df["sample_split"] == "BASELINE_3Y"]
    oos_part = daily_df[daily_df["sample_split"] == "OUT_OF_SAMPLE"]

    latest_summary: Dict[str, Any] = {
        "index_trading_date": latest_row.get("trading_date"),
        "stock_snapshot_date": stock_snapshot_date or latest_row.get("trading_date"),
        "data_source": latest_row.get("data_source", "ssi"),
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

    return {
        "ok": True,
        "app_mode": "SAMPLE_FALLBACK",
        "loaded_at_vn": loaded_at_vn,
        "fallback_reason": reason,
        "error_message": None,
        "daily_pulse_df": daily_df,
        "calibration": calibration,
        "latest_summary": latest_summary,
        "latest_alerts": latest_alerts,
        "latest_narrative": latest_narrative,
        "sector_snapshot_df": sector_snapshot_df,
        "stock_leaders": stock_leaders,
        "regime_distribution_baseline": _compute_regime_dist(baseline_part),
        "regime_distribution_oos": _compute_regime_dist(oos_part),
    }


@st.cache_data(ttl=30, show_spinner=False)
def load_analysis_bundle(force_sample: bool = False) -> Dict[str, Any]:
    """
    Nạp toàn bộ kết quả phân tích Nhịp thị trường (có cache 30 giây).
    Ưu tiên đọc từ `data/market_pulse.db` qua `MarketPulsePipeline`; tự fallback
    sang `data_sample/` nếu tệp SQLite chưa tồn tại hoặc xảy ra lỗi đọc.
    """
    cfg = load_config()
    logger = setup_logging(logger_name="market_pulse.app", config=cfg)
    loaded_at_vn = format_timestamp_vn(now_vn(cfg.timeframe.timezone_name))

    if force_sample:
        return _load_sample_fallback_bundle(cfg, reason="Đang bật chế độ xem dữ liệu mẫu (data_sample)")

    if not cfg.sqlite_db_path.exists():
        logger.warning(
            "Không tìm thấy SQLite tại %s -> chuyển sang chế độ SAMPLE_FALLBACK.",
            cfg.sqlite_db_path,
        )
        return _load_sample_fallback_bundle(
            cfg, reason="Tệp `data/market_pulse.db` chưa được khởi tạo"
        )

    try:
        pipeline = MarketPulsePipeline(config=cfg)
        result = pipeline.run_full_daily_analysis()
        return {
            "ok": True,
            "app_mode": "OFFLINE_SQLITE_REPLAY",
            "loaded_at_vn": loaded_at_vn,
            "fallback_reason": None,
            "error_message": None,
            **result,
        }
    except Exception as exc:  # noqa: BLE001
        logger.error("Lỗi khi chạy MarketPulsePipeline trên SQLite: %s", exc)
        return _load_sample_fallback_bundle(
            cfg, reason=f"Không thể đọc dữ liệu phân tích từ SQLite ({exc.__class__.__name__})"
        )


@st.cache_data(ttl=30, show_spinner=False)
def load_intraday_bundle(force_sample: bool = False) -> Optional[Dict[str, Any]]:
    """
    Đọc snapshot WebSocket thời gian thực mới nhất từ `intraday_stream_events`
    (trả về None nếu chưa có sự kiện hoặc đang ở chế độ mẫu).
    """
    cfg = load_config()
    if force_sample or not cfg.sqlite_db_path.exists():
        return None

    try:
        pipeline = MarketPulsePipeline(config=cfg)
        intraday_res = pipeline.get_latest_intraday_pulse()
        if intraday_res is None:
            return None

        db = MarketDatabase(config=cfg, auto_init=False)
        recent_events_df = db.query_dataframe(
            """
            SELECT timestamp_vn, trading_date, session_status, topic, event_type,
                   symbol_or_index, index_value, index_change_pct,
                   advancers_count, decliners_count, total_matched_val,
                   close_price, foreign_net_val, foreign_room_remain
            FROM intraday_stream_events
            ORDER BY id DESC
            LIMIT 50;
            """
        )
        return {
            **intraday_res,
            "recent_events_df": recent_events_df,
        }
    except Exception:  # noqa: BLE001
        return None


@st.cache_data(ttl=30, show_spinner=False)
def load_db_metadata_and_runs(force_sample: bool = False) -> Dict[str, Any]:
    """
    Tải siêu dữ liệu cơ sở dữ liệu SQLite, bảng nhật ký `ingestion_runs` và
    bản tóm tắt cấu hình đã che khóa bí mật.
    """
    cfg = load_config()
    safe_cfg = get_safe_config_summary(config=cfg)
    env_status = validate_required_env(config=cfg, raise_on_missing=False)

    if not force_sample and cfg.sqlite_db_path.exists():
        try:
            db = MarketDatabase(config=cfg, auto_init=False)
            summary = db.get_database_summary()
            runs_df = db.query_dataframe(
                """
                SELECT run_id, started_at_vn, finished_at_vn, run_type, data_source,
                       status, records_received, records_valid, records_upserted,
                       records_dropped, records_duplicated, notes
                FROM ingestion_runs
                ORDER BY run_id DESC
                LIMIT 30;
                """
            )
            return {
                "source_type": "sqlite",
                "db_summary": summary,
                "ingestion_runs_df": runs_df,
                "safe_config": safe_cfg,
                "env_status": env_status,
            }
        except Exception:  # noqa: BLE001
            pass

    # Fallback đọc siêu dữ liệu từ data_sample/sample_metadata.json
    meta_path = cfg.data_sample_dir / "sample_metadata.json"
    sample_meta: Dict[str, Any] = {}
    if meta_path.exists():
        try:
            with meta_path.open("r", encoding="utf-8") as fh:
                sample_meta = json.load(fh)
        except Exception:  # noqa: BLE001
            sample_meta = {}

    return {
        "source_type": "sample",
        "db_summary": {
            "checked_at_vn": sample_meta.get("exported_at_vn", format_timestamp_vn(now_vn())),
            "db_path": str(cfg.data_sample_dir),
            "db_size_mb": 0.0,
            "data_sources_present": sample_meta.get("data_sources", ["ssi"]),
            "tables": sample_meta.get("database_totals", {}),
            "recent_runs": [],
        },
        "ingestion_runs_df": pd.DataFrame(),
        "safe_config": safe_cfg,
        "env_status": env_status,
    }


def check_live_api_connection() -> Dict[str, Any]:
    """
    Kiểm tra kết nối trực tiếp tới nguồn API cấu hình trong `.env` (chỉ chạy khi
    người dùng nhấn nút). Tuyệt đối không trả lộ khóa bí mật, token hay IP.
    """
    cfg = load_config()
    checked_at_vn = format_timestamp_vn(now_vn(cfg.timeframe.timezone_name))

    try:
        provider = create_market_provider(config=cfg)
        result = provider.health_check()
        is_ok = str(result.get("status", "")).lower() == "ok"
        return {
            "status": "ok" if is_ok else "error",
            "mode": "LIVE_CONNECTED" if is_ok else "API_ERROR",
            "provider": str(result.get("provider", cfg.data_provider)),
            "api_version": str(result.get("api_version", "")),
            "checked_at_vn": str(result.get("checked_at_vn", checked_at_vn)),
            "latency_ms": result.get("latency_ms"),
            "message": str(
                result.get("message")
                or ("Kết nối API thành công." if is_ok else "Không thể kết nối tới API nguồn.")
            ),
        }
    except (EnvironmentError, ProviderError, ValueError) as exc:
        return {
            "status": "error",
            "mode": "API_ERROR",
            "provider": cfg.data_provider,
            "api_version": "",
            "checked_at_vn": checked_at_vn,
            "latency_ms": None,
            "message": str(exc),
        }
    except Exception as exc:  # noqa: BLE001
        return {
            "status": "error",
            "mode": "API_ERROR",
            "provider": cfg.data_provider,
            "api_version": "",
            "checked_at_vn": checked_at_vn,
            "latency_ms": None,
            "message": f"Không thể kiểm tra kết nối API lúc này ({exc.__class__.__name__}).",
        }


def get_session_snapshot_for_date(
    bundle: Dict[str, Any],
    selected_date: str,
) -> Dict[str, Any]:
    """
    Trích xuất toàn bộ chỉ số, cảnh báo định lượng và lời diễn giải cho một ngày
    giao dịch cụ thể (phục vụ tính năng Date Replay trên Sidebar).
    """
    daily_df: pd.DataFrame = bundle.get("daily_pulse_df", pd.DataFrame())
    calibration: Optional[BaselineCalibration] = bundle.get("calibration")

    if daily_df.empty or calibration is None:
        return {
            "row": {},
            "alerts": [],
            "narrative": "",
            "selected_date": selected_date,
            "is_latest": True,
        }

    latest_date = str(daily_df["trading_date"].iloc[-1])
    matched = daily_df[daily_df["trading_date"].astype(str) == str(selected_date)]
    if matched.empty:
        row_dict = daily_df.iloc[-1].to_dict()
        actual_date = latest_date
    else:
        row_dict = matched.iloc[-1].to_dict()
        actual_date = str(row_dict["trading_date"])

    alerts = evaluate_daily_alerts(row_dict, calibration)
    narrative = generate_market_narrative(row_dict, alerts)

    return {
        "row": row_dict,
        "alerts": alerts,
        "narrative": narrative,
        "selected_date": actual_date,
        "is_latest": actual_date == latest_date,
    }


def clear_all_caches() -> None:
    """Xóa bộ nhớ đệm để đọc ngay dữ liệu mới nhất vừa ghi vào SQLite."""
    load_analysis_bundle.clear()
    load_intraday_bundle.clear()
    load_db_metadata_and_runs.clear()