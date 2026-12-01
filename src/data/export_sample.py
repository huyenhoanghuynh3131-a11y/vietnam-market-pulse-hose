"""
Trích xuất bộ dữ liệu mẫu thật đã làm sạch từ `data/market_pulse.db` ra thư mục `data_sample/`.

Mục đích:
- Bảo đảm tính tái lập và cho phép giảng viên chấm bài chạy thử sản phẩm ở chế độ mẫu
  mà không cần khóa API thật.
- Xuất 5 tệp CSV chuẩn UTF-8 + 1 tệp siêu dữ liệu `sample_metadata.json` (tuyệt đối
  không chứa khóa API, token hay địa chỉ IP).

Cách chạy:
  python -m src.data.export_sample
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any, Dict, List, Optional

import pandas as pd

from src.config import load_config, setup_logging
from src.data.cleaner import normalize_timestamp_vn
from src.data.database import (
    SECURITIES_MASTER_COLUMNS,
    STREAM_EVENT_COLUMNS,
    MarketDatabase,
)
from src.providers.base import (
    FOREIGN_FLOW_CANONICAL_COLUMNS,
    INDEX_CANONICAL_COLUMNS,
    STOCK_CANONICAL_COLUMNS,
    now_vn,
)


def _configure_utf8_console() -> None:
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")
    if hasattr(sys.stderr, "reconfigure"):
        sys.stderr.reconfigure(encoding="utf-8")


def _export_csv(
    df: pd.DataFrame,
    output_path: Path,
    expected_columns: Sequence[str],
    date_col: Optional[str] = "trading_date",
) -> Dict[str, Any]:
    """Lưu DataFrame ra CSV (UTF-8-sig thân thiện Excel Windows) và trả về siêu dữ liệu."""
    if df.empty:
        df = pd.DataFrame(columns=list(expected_columns))
    else:
        ordered_cols = [c for c in expected_columns if c in df.columns]
        df = df[ordered_cols]

    output_path.parent.mkdir(parents=True, exist_ok=True)
    df.to_csv(output_path, index=False, encoding="utf-8-sig")

    min_date: Optional[str] = None
    max_date: Optional[str] = None
    if date_col and date_col in df.columns and not df.empty:
        non_null_dates = df[date_col].dropna().astype(str)
        if not non_null_dates.empty:
            min_date = str(non_null_dates.min())
            max_date = str(non_null_dates.max())

    return {
        "filename": output_path.name,
        "rows": int(len(df)),
        "columns": list(df.columns),
        "min_date": min_date,
        "max_date": max_date,
    }


def export_sample_bundle(
    db: MarketDatabase,
    output_dir: Path,
    stock_row_limit: int = 3000,
    stream_row_limit: int = 500,
) -> Dict[str, Any]:
    """Trích xuất toàn bộ 5 tệp CSV mẫu + `sample_metadata.json` ra `data_sample/`."""
    cfg = load_config()
    output_dir.mkdir(parents=True, exist_ok=True)
    exported_at_vn = normalize_timestamp_vn(now_vn(cfg.timeframe.timezone_name))

    # 1. securities_master_sample.csv (toàn bộ danh mục đã gắn cờ is_common_stock & is_core_30)
    sec_df = db.query_dataframe(
        f"""
        SELECT {", ".join(SECURITIES_MASTER_COLUMNS)}
        FROM securities_master
        ORDER BY is_core_30 DESC, is_common_stock DESC, symbol ASC;
        """
    )

    # 2. index_daily_sample.csv (toàn bộ chuỗi VNINDEX đã lưu — kích thước nhẹ, đủ tái lập nền 3 năm)
    idx_df = db.query_dataframe(
        f"""
        SELECT {", ".join(INDEX_CANONICAL_COLUMNS)}
        FROM index_daily
        ORDER BY trading_date ASC, index_code ASC;
        """
    )

    # 3. stock_daily_sample.csv (tối đa `stock_row_limit` dòng mới nhất của HOSE để giữ gói nộp gọn nhẹ)
    stk_df = db.query_dataframe(
        f"""
        SELECT {", ".join(STOCK_CANONICAL_COLUMNS)}
        FROM (
            SELECT {", ".join(STOCK_CANONICAL_COLUMNS)}
            FROM stock_daily
            ORDER BY trading_date DESC, symbol ASC
            LIMIT ?
        )
        ORDER BY trading_date ASC, symbol ASC;
        """,
        params=(int(stock_row_limit),),
    )

    # 4. foreign_flow_daily_sample.csv (tối đa `stock_row_limit` dòng mới nhất khớp giai đoạn stock_daily)
    ff_df = db.query_dataframe(
        f"""
        SELECT {", ".join(FOREIGN_FLOW_CANONICAL_COLUMNS)}
        FROM (
            SELECT {", ".join(FOREIGN_FLOW_CANONICAL_COLUMNS)}
            FROM foreign_flow_daily
            ORDER BY trading_date DESC, symbol ASC
            LIMIT ?
        )
        ORDER BY trading_date ASC, symbol ASC;
        """,
        params=(int(stock_row_limit),),
    )

    # 5. intraday_stream_sample.csv (tối đa `stream_row_limit` dòng mới nhất từ WebSocket)
    stream_cols = ("id",) + STREAM_EVENT_COLUMNS
    stream_df = db.query_dataframe(
        f"""
        SELECT {", ".join(stream_cols)}
        FROM (
            SELECT {", ".join(stream_cols)}
            FROM intraday_stream_events
            ORDER BY id DESC
            LIMIT ?
        )
        ORDER BY id ASC;
        """,
        params=(int(stream_row_limit),),
    )

    files_meta = {
        "securities_master": _export_csv(
            sec_df,
            output_dir / "securities_master_sample.csv",
            SECURITIES_MASTER_COLUMNS,
            date_col=None,
        ),
        "index_daily": _export_csv(
            idx_df,
            output_dir / "index_daily_sample.csv",
            INDEX_CANONICAL_COLUMNS,
            date_col="trading_date",
        ),
        "stock_daily": _export_csv(
            stk_df,
            output_dir / "stock_daily_sample.csv",
            STOCK_CANONICAL_COLUMNS,
            date_col="trading_date",
        ),
        "foreign_flow_daily": _export_csv(
            ff_df,
            output_dir / "foreign_flow_daily_sample.csv",
            FOREIGN_FLOW_CANONICAL_COLUMNS,
            date_col="trading_date",
        ),
        "intraday_stream_events": _export_csv(
            stream_df,
            output_dir / "intraday_stream_sample.csv",
            stream_cols,
            date_col="trading_date",
        ),
    }

    db_summary = db.get_database_summary()
    metadata: Dict[str, Any] = {
        "project_name": "Nhịp thị trường Việt Nam (Toàn sàn HOSE)",
        "student_name": "Huỳnh Hoàng Huyên",
        "student_id": "K224141664",
        "course_code": "261BFF401101",
        "exported_at_vn": exported_at_vn,
        "timezone": cfg.timeframe.timezone_name,
        "data_sources": db_summary["data_sources_present"],
        "baseline_window": {
            "start_date": cfg.timeframe.baseline_start_date.isoformat(),
            "end_date": cfg.timeframe.baseline_end_date.isoformat(),
        },
        "live_start_date": cfg.timeframe.live_start_date.isoformat(),
        "database_totals": db_summary["tables"],
        "exported_files": files_meta,
        "academic_and_security_notice": (
            "Dữ liệu thị trường công khai chế độ chỉ đọc (Read-Only), đã làm sạch và chuẩn hóa "
            "theo múi giờ Asia/Ho_Chi_Minh (UTC+7). Tệp tuyệt đối không chứa khóa API, token hay IP. "
            "Phục vụ mục đích phân tích học thuật, không phải khuyến nghị đầu tư."
        ),
    }

    meta_path = output_dir / "sample_metadata.json"
    with meta_path.open("w", encoding="utf-8") as fh:
        json.dump(metadata, fh, ensure_ascii=False, indent=2)

    return metadata


def parse_args(argv: List[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Xuất bộ dữ liệu mẫu CSV + JSON siêu dữ liệu ra thư mục data_sample/."
    )
    parser.add_argument(
        "--stock-limit",
        type=int,
        default=3000,
        help="Số dòng tối đa cho stock_daily_sample.csv và foreign_flow_daily_sample.csv (mặc định: 3000).",
    )
    parser.add_argument(
        "--stream-limit",
        type=int,
        default=500,
        help="Số dòng tối đa cho intraday_stream_sample.csv (mặc định: 500).",
    )
    return parser.parse_args(argv)


def main(argv: Optional[List[str]] = None) -> int:
    _configure_utf8_console()
    args = parse_args(sys.argv[1:] if argv is None else argv)

    cfg = load_config()
    logger = setup_logging(logger_name="market_pulse.export", config=cfg)
    db = MarketDatabase(config=cfg)

    meta = export_sample_bundle(
        db=db,
        output_dir=cfg.data_sample_dir,
        stock_row_limit=max(100, args.stock_limit),
        stream_row_limit=max(50, args.stream_limit),
    )

    logger.info("Đã xuất bộ dữ liệu mẫu thành công vào thư mục: %s", cfg.data_sample_dir)
    print("\n" + "=" * 78)
    print("XUẤT BỘ DỮ LIỆU MẪU THÀNH CÔNG (`data_sample/`)")
    print("=" * 78)
    print(f"- Thời điểm xuất (UTC+7): {meta['exported_at_vn']}")
    print(f"- Thư mục đích          : {cfg.data_sample_dir}")
    for key, info in meta["exported_files"].items():
        date_span = (
            f"{info['min_date']} -> {info['max_date']}"
            if info["min_date"]
            else "(không theo ngày / trống)"
        )
        print(f"  * {info['filename']:<32}: {info['rows']:>6} dòng | {date_span}")
    print("  * sample_metadata.json             : đã ghi siêu dữ liệu đầy đủ")
    print("=" * 78 + "\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())