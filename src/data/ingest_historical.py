"""
Pipeline CLI thu thập, làm sạch và nạp dữ liệu lịch sử REST vào SQLite (Phương án A).

Các chế độ vận hành:
- `python -m src.data.ingest_historical --mode smoke`
  Kiểm thử nhanh toàn luồng: danh mục HOSE, VNINDEX 10 ngày gần nhất, 3 mã FPT/VCB/HPG 10 ngày.
- `python -m src.data.ingest_historical --mode full`
  Phương án A đầy đủ (hỗ trợ chạy tiếp resumable nếu bị ngắt):
  1. Danh mục `securities_master` toàn sàn HOSE (tách rõ cổ phiếu thường + 30 mã trụ).
  2. `VNINDEX` 3 năm nền (`2023-11-01` -> `2026-11-01`) + nối tiếp (`2026-11-02` -> hôm nay).
  3. 30 mã trụ đại diện HOSE (`DEFAULT_CORE_30_SYMBOLS`) đủ 3 năm nền + nối tiếp.
  4. Toàn bộ cổ phiếu thường HOSE (~390 mã) trong 30 ngày lịch gần nhất.
- `python -m src.data.ingest_historical --mode update`
  Cập nhật nối tiếp từ ngày mới nhất đã lưu trong SQLite đến hôm nay.
- `python -m src.data.ingest_historical --summary`
  In bảng tóm tắt trạng thái cơ sở dữ liệu hiện tại mà không gọi API.
"""

from __future__ import annotations

import argparse
import json
import sys
from datetime import date, timedelta
from typing import Any, Dict, Iterator, List, Optional, Sequence, Set, Tuple

from src.config import AppConfig, load_config, setup_logging
from src.data.cleaner import (
    DEFAULT_CORE_30_SYMBOLS,
    CleaningReport,
    classify_hose_securities,
    clean_foreign_flow_records,
    clean_index_records,
    clean_stock_records,
    normalize_timestamp_vn,
)
from src.data.database import MarketDatabase
from src.providers.base import BaseMarketDataProvider, ProviderError, now_vn
from src.providers.factory import create_historical_provider, create_market_provider

SMOKE_SYMBOLS: Tuple[str, ...] = ("FPT", "VCB", "HPG")


def _configure_utf8_console() -> None:
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")
    if hasattr(sys.stderr, "reconfigure"):
        sys.stderr.reconfigure(encoding="utf-8")


def _iter_date_chunks(
    start_date: date, end_date: date, max_days: int = 30
) -> Iterator[Tuple[date, date]]:
    """Chia khoảng ngày thành các đoạn <= `max_days` ngày để commit liên tục & resumable."""
    cursor = start_date
    step = timedelta(days=max(1, max_days) - 1)
    while cursor <= end_date:
        chunk_end = min(cursor + step, end_date)
        yield cursor, chunk_end
        cursor = chunk_end + timedelta(days=1)


def _count_dates_in_window(existing_dates: Set[str], start_d: date, end_d: date) -> int:
    start_s = start_d.isoformat()
    end_s = end_d.isoformat()
    return sum(1 for d in existing_dates if start_s <= d <= end_s)


def _should_skip_chunk(
    existing_dates: Set[str],
    chunk_start: date,
    chunk_end: date,
    today_vn: date,
    min_days_threshold: int = 12,
    force: bool = False,
) -> bool:
    """
    Quyết định bỏ qua 1 đoạn 30 ngày lịch sử đã nạp trước đó (resumable):
    - Không bao giờ bỏ qua nếu `--force` bật hoặc đoạn nằm sát ngày hiện tại (<= 4 ngày).
    - Với đoạn quá khứ đã chốt, bỏ qua nếu đã có ít nhất `min_days_threshold` phiên giao dịch.
    """
    if force:
        return False
    if chunk_end >= (today_vn - timedelta(days=4)):
        return False
    return _count_dates_in_window(existing_dates, chunk_start, chunk_end) >= min_days_threshold


# ==============================================================================
# CÁC BƯỚC NẠP DỮ LIỆU CHUYÊN BIỆT (CÓ GHI LOG `ingestion_runs`)
# ==============================================================================


def ingest_securities_master(
    provider: BaseMarketDataProvider,
    db: MarketDatabase,
    logger: Any,
) -> Dict[str, Any]:
    """Nạp bảng `securities_master` và phân loại cổ phiếu thường + rổ Core 30."""
    started_at = normalize_timestamp_vn(now_vn())
    try:
        raw_secs = provider.fetch_hose_securities()
        cleaned, report = classify_hose_securities(
            raw_securities=raw_secs,
            core_30_symbols=set(DEFAULT_CORE_30_SYMBOLS),
        )
        upserted = db.upsert_securities(cleaned)

        common_count = sum(1 for r in cleaned if r["is_common_stock"] == 1)
        core_30_matched = [r["symbol"] for r in cleaned if r["is_core_30"] == 1]
        missing_core = sorted(set(DEFAULT_CORE_30_SYMBOLS) - set(core_30_matched))

        note = (
            f"common_hose={common_count}; core_30_matched={len(core_30_matched)}/30; "
            f"survivorship_bias_note=Core 30 đối chiếu giao với danh mục niêm yết hiện hành"
            + (f"; missing_core={','.join(missing_core)}" if missing_core else "")
        )
        db.log_ingestion_run(
            run_type="securities_master",
            data_source=provider.provider_name,
            status="success",
            started_at_vn=started_at,
            records_received=report.received,
            records_valid=report.valid,
            records_upserted=upserted,
            records_dropped=report.dropped,
            records_duplicated=report.duplicates_removed,
            notes=note,
        )
        logger.info(
            "[securities_master] Hoàn tất: tổng=%d | cổ phiếu thường HOSE=%d | Core 30 khớp=%d",
            upserted,
            common_count,
            len(core_30_matched),
        )
        return {
            "total": upserted,
            "common_count": common_count,
            "core_30_matched": len(core_30_matched),
        }
    except Exception as exc:  # noqa: BLE001
        db.log_ingestion_run(
            run_type="securities_master",
            data_source=provider.provider_name,
            status="failed",
            started_at_vn=started_at,
            notes=f"Lỗi nạp securities_master: {exc}",
        )
        raise


def ingest_index_range(
    provider: BaseMarketDataProvider,
    db: MarketDatabase,
    index_code: str,
    start_date: date,
    end_date: date,
    run_type: str,
    logger: Any,
    force: bool = False,
) -> Dict[str, Any]:
    """Kéo và nạp `index_daily` theo từng đoạn 30 ngày, commit liên tục & hỗ trợ resumable."""
    started_at = normalize_timestamp_vn(now_vn())
    today_vn = now_vn().date()
    existing_dates = db.get_existing_dates(
        table_name="index_daily",
        key_column="index_code",
        key_value=index_code,
        data_source=provider.provider_name,
    )

    chunks = list(_iter_date_chunks(start_date, end_date, max_days=30))
    total_report = CleaningReport()
    total_upserted = 0
    skipped_chunks = 0
    failed_chunks: List[str] = []

    logger.info(
        "[%s] Bắt đầu nạp chỉ số %s (%s -> %s | %d đoạn 30 ngày | đã có %d phiên).",
        run_type,
        index_code,
        start_date.isoformat(),
        end_date.isoformat(),
        len(chunks),
        len(existing_dates),
    )

    for idx, (c_start, c_end) in enumerate(chunks, start=1):
        if _should_skip_chunk(
            existing_dates=existing_dates,
            chunk_start=c_start,
            chunk_end=c_end,
            today_vn=today_vn,
            min_days_threshold=12,
            force=force,
        ):
            skipped_chunks += 1
            continue

        try:
            raw_rows = provider.fetch_daily_index(
                index_code=index_code,
                start_date=c_start,
                end_date=c_end,
            )
            cleaned, report = clean_index_records(raw_rows)
            upserted = db.upsert_index_daily(cleaned)
            total_report.merge(report)
            total_upserted += upserted
            for row in cleaned:
                existing_dates.add(row["trading_date"])

            logger.info(
                "  [%s %d/%d] %s..%s -> nhận=%d, hợp lệ=%d, lưu=%d, loại=%d",
                index_code,
                idx,
                len(chunks),
                c_start.isoformat(),
                c_end.isoformat(),
                report.received,
                report.valid,
                upserted,
                report.dropped,
            )
        except ProviderError as exc:
            err_tag = f"{c_start.isoformat()}..{c_end.isoformat()}"
            failed_chunks.append(err_tag)
            logger.warning(
                "  [%s %d/%d] Lỗi đoạn %s: %s -> tiếp tục đoạn kế tiếp.",
                index_code,
                idx,
                len(chunks),
                err_tag,
                exc,
            )

    status = "success" if not failed_chunks else ("partial" if total_upserted > 0 else "failed")
    notes = (
        f"window={start_date.isoformat()}..{end_date.isoformat()}; "
        f"skipped_chunks={skipped_chunks}/{len(chunks)}; "
        f"drop_reasons={json.dumps(total_report.drop_reasons, ensure_ascii=False)}"
        + (f"; failed_chunks={','.join(failed_chunks)}" if failed_chunks else "")
    )
    db.log_ingestion_run(
        run_type=run_type,
        data_source=provider.provider_name,
        status=status,
        started_at_vn=started_at,
        records_received=total_report.received,
        records_valid=total_report.valid,
        records_upserted=total_upserted,
        records_dropped=total_report.dropped,
        records_duplicated=total_report.duplicates_removed,
        notes=notes,
    )
    return {
        "status": status,
        "upserted": total_upserted,
        "skipped_chunks": skipped_chunks,
        "failed_chunks": failed_chunks,
        "report": total_report.to_dict(),
    }


def ingest_symbols_range(
    provider: BaseMarketDataProvider,
    db: MarketDatabase,
    symbols: Sequence[str],
    start_date: date,
    end_date: date,
    run_type: str,
    logger: Any,
    exchange: str = "HOSE",
    force: bool = False,
) -> Dict[str, Any]:
    """
    Kéo và nạp `stock_daily` + `foreign_flow_daily` cho danh sách mã:
    - Xử lý độc lập từng mã (1 mã lỗi mạng không làm sập đợt nạp).
    - Bỏ qua các đoạn/mã đã nạp đầy đủ khi chạy lại (resumable).
    - Commit liên tục sau từng mã.
    """
    started_at = normalize_timestamp_vn(now_vn())
    today_vn = now_vn().date()
    chunks = list(_iter_date_chunks(start_date, end_date, max_days=30))
    is_short_window = (end_date - start_date).days <= 35

    stock_report_total = CleaningReport()
    flow_report_total = CleaningReport()
    total_stock_upserted = 0
    total_flow_upserted = 0
    skipped_symbols = 0
    failed_symbols: List[str] = []

    total_symbols = len(symbols)
    logger.info(
        "[%s] Bắt đầu nạp %d mã (%s -> %s | %d đoạn/mã).",
        run_type,
        total_symbols,
        start_date.isoformat(),
        end_date.isoformat(),
        len(chunks),
    )

    for sym_idx, symbol in enumerate(symbols, start=1):
        existing_dates = db.get_existing_dates(
            table_name="stock_daily",
            key_column="symbol",
            key_value=symbol,
            data_source=provider.provider_name,
        )

        # Kiểm tra nhanh resumable cho cửa sổ ngắn (30 ngày)
        if not force and is_short_window and existing_dates:
            recent_count = _count_dates_in_window(existing_dates, start_date, end_date)
            latest_existing = max(existing_dates)
            if recent_count >= 12 and latest_existing >= (today_vn - timedelta(days=3)).isoformat():
                skipped_symbols += 1
                continue

        sym_stock_upserted = 0
        sym_flow_upserted = 0
        sym_had_error = False

        for c_start, c_end in chunks:
            if _should_skip_chunk(
                existing_dates=existing_dates,
                chunk_start=c_start,
                chunk_end=c_end,
                today_vn=today_vn,
                min_days_threshold=10,
                force=force,
            ):
                continue

            try:
                raw_stocks, raw_flows = provider.fetch_daily_stock_prices(
                    start_date=c_start,
                    end_date=c_end,
                    symbols=[symbol],
                    exchange=exchange,
                )
                cleaned_stocks, stk_rep = clean_stock_records(raw_stocks)
                cleaned_flows, flw_rep = clean_foreign_flow_records(raw_flows)

                up_stk = db.upsert_stock_daily(cleaned_stocks)
                up_flw = db.upsert_foreign_flow_daily(cleaned_flows)

                stock_report_total.merge(stk_rep)
                flow_report_total.merge(flw_rep)
                sym_stock_upserted += up_stk
                sym_flow_upserted += up_flw
                total_stock_upserted += up_stk
                total_flow_upserted += up_flw

                for row in cleaned_stocks:
                    existing_dates.add(row["trading_date"])
            except ProviderError as exc:
                sym_had_error = True
                logger.warning(
                    "  [%s %d/%d] Mã %s lỗi đoạn %s..%s: %s",
                    run_type,
                    sym_idx,
                    total_symbols,
                    symbol,
                    c_start.isoformat(),
                    c_end.isoformat(),
                    exc,
                )

        if sym_had_error:
            failed_symbols.append(symbol)

        # In tiến độ gọn gàng: mỗi mã khi <= 35 mã, hoặc mỗi 20 mã khi kéo toàn sàn ~390 mã
        if total_symbols <= 35 or sym_idx % 20 == 0 or sym_idx == total_symbols:
            logger.info(
                "  [%s %d/%d] Mã %s -> stock=%d, flow=%d | tích lũy=%d dòng | bỏ qua=%d mã | lỗi=%d mã",
                run_type,
                sym_idx,
                total_symbols,
                symbol,
                sym_stock_upserted,
                sym_flow_upserted,
                total_stock_upserted,
                skipped_symbols,
                len(failed_symbols),
            )

    status = "success" if not failed_symbols else ("partial" if total_stock_upserted > 0 else "failed")
    notes = (
        f"symbols={total_symbols}; window={start_date.isoformat()}..{end_date.isoformat()}; "
        f"skipped_symbols={skipped_symbols}; flow_upserted={total_flow_upserted}; "
        f"stock_drops={json.dumps(stock_report_total.drop_reasons, ensure_ascii=False)}; "
        f"flow_drops={json.dumps(flow_report_total.drop_reasons, ensure_ascii=False)}"
        + (f"; failed_symbols={','.join(failed_symbols[:20])}" if failed_symbols else "")
    )
    db.log_ingestion_run(
        run_type=run_type,
        data_source=provider.provider_name,
        status=status,
        started_at_vn=started_at,
        records_received=stock_report_total.received,
        records_valid=stock_report_total.valid,
        records_upserted=total_stock_upserted,
        records_dropped=stock_report_total.dropped,
        records_duplicated=stock_report_total.duplicates_removed,
        notes=notes,
    )
    return {
        "status": status,
        "stock_upserted": total_stock_upserted,
        "flow_upserted": total_flow_upserted,
        "skipped_symbols": skipped_symbols,
        "failed_symbols": failed_symbols,
        "stock_report": stock_report_total.to_dict(),
        "flow_report": flow_report_total.to_dict(),
    }


# ==============================================================================
# CÁC CHẾ ĐỘ CHẠY CLI (SMOKE / FULL / UPDATE / SUMMARY)
# ==============================================================================


def print_database_summary(db: MarketDatabase) -> None:
    """In báo cáo trạng thái SQLite trực quan ra màn hình Terminal."""
    summary = db.get_database_summary()
    tables = summary["tables"]
    print("\n" + "=" * 80)
    print("TÓM TẮT CƠ SỞ DỮ LIỆU SQLITE — NHỊP THỊ TRƯỜNG VIỆT NAM (HOSE)")
    print("=" * 80)
    print(f"- Thời điểm kiểm tra (UTC+7): {summary['checked_at_vn']}")
    print(f"- Tệp SQLite               : {summary['db_path']} ({summary['db_size_mb']} MB)")
    print(f"- Nguồn dữ liệu hiện có    : {', '.join(summary['data_sources_present']) or '(chưa có)'}")
    print("-" * 80)

    sec = tables["securities_master"]
    print(
        f"1. securities_master     : {sec['rows']:>7} dòng | "
        f"CP thường HOSE={sec['common_stocks']} | Core 30={sec['core_30_stocks']}"
    )

    idx = tables["index_daily"]
    print(
        f"2. index_daily           : {idx['rows']:>7} dòng | "
        f"{idx['sessions']} phiên | {idx['min_date']} -> {idx['max_date']} | "
        f"có độ rộng={idx['rows_with_breadth']}"
    )

    stk = tables["stock_daily"]
    print(
        f"3. stock_daily           : {stk['rows']:>7} dòng | "
        f"{stk['distinct_symbols']} mã | {stk['sessions']} phiên | "
        f"{stk['min_date']} -> {stk['max_date']}"
    )

    flw = tables["foreign_flow_daily"]
    print(
        f"4. foreign_flow_daily    : {flw['rows']:>7} dòng | "
        f"{flw['distinct_symbols']} mã | {flw['sessions']} phiên | "
        f"{flw['min_date']} -> {flw['max_date']}"
    )

    stm = tables["intraday_stream_events"]
    types_str = ", ".join(f"{k}={v}" for k, v in stm["by_event_type"].items()) or "chưa có"
    print(
        f"5. intraday_stream_events: {stm['rows']:>7} dòng | "
        f"{stm['sessions']} phiên | {stm['min_date']} -> {stm['max_date']} | [{types_str}]"
    )

    runs = tables["ingestion_runs"]
    print(f"6. ingestion_runs        : {runs['rows']:>7} lượt ghi nhật ký nạp")

    if summary["recent_runs"]:
        print("-" * 80)
        print("5 lượt nạp gần nhất:")
        for run in summary["recent_runs"][:5]:
            print(
                f"  #{run['run_id']} | {run['started_at_vn']} | {run['run_type']:<20} | "
                f"src={run['data_source']} | {run['status']:<7} | "
                f"recv={run['records_received']} valid={run['records_valid']} "
                f"upserted={run['records_upserted']} drop={run['records_dropped']} dup={run['records_duplicated']}"
            )
    print("=" * 80 + "\n")


def run_smoke_mode(
    cfg: AppConfig, db: MarketDatabase, provider: BaseMarketDataProvider, logger: Any
) -> None:
    """Chế độ kiểm thử nhanh: danh mục HOSE + VNINDEX 10 ngày + 3 mã FPT/VCB/HPG 10 ngày."""
    today = now_vn(cfg.timeframe.timezone_name).date()
    start_10d = today - timedelta(days=10)

    logger.info("=== BẮT ĐẦU NẠP DỮ LIỆU CHẾ ĐỘ SMOKE (%s -> %s) ===", start_10d, today)
    ingest_securities_master(provider=provider, db=db, logger=logger)
    ingest_index_range(
        provider=provider,
        db=db,
        index_code=cfg.timeframe.target_index,
        start_date=start_10d,
        end_date=today,
        run_type="smoke_index_10d",
        logger=logger,
        force=True,
    )
    ingest_symbols_range(
        provider=provider,
        db=db,
        symbols=SMOKE_SYMBOLS,
        start_date=start_10d,
        end_date=today,
        run_type="smoke_stocks_10d",
        logger=logger,
        exchange=cfg.timeframe.target_exchange,
        force=True,
    )


def run_full_mode(
    cfg: AppConfig,
    db: MarketDatabase,
    provider: BaseMarketDataProvider,
    logger: Any,
    hose_all_days: int = 30,
    force: bool = False,
) -> None:
    """
    Chế độ Phương án A đầy đủ (Resumable):
    1. `securities_master`
    2. `VNINDEX` 3 năm nền (2023-11-01 -> 2026-11-01) + nối tiếp -> hôm nay
    3. Rổ 30 mã trụ HOSE (Core 30) 3 năm nền + nối tiếp -> hôm nay
    4. Toàn bộ cổ phiếu thường HOSE (~390 mã) trong `hose_all_days` ngày gần nhất (mặc định 30 ngày)
    """
    today = now_vn(cfg.timeframe.timezone_name).date()
    baseline_start = cfg.timeframe.baseline_start_date
    end_date = max(today, cfg.timeframe.baseline_end_date)
    all_hose_start = today - timedelta(days=max(7, hose_all_days))

    logger.info(
        "=== BẮT ĐẦU NẠP DỮ LIỆU CHẾ ĐỘ FULL — PHƯƠNG ÁN A (%s -> %s) ===",
        baseline_start.isoformat(),
        end_date.isoformat(),
    )

    # Bước 1: Danh mục chứng khoán HOSE
    ingest_securities_master(provider=provider, db=db, logger=logger)

    core_30 = db.get_common_hose_symbols(core_30_only=True)
    common_all = db.get_common_hose_symbols(core_30_only=False)
    remaining_hose = [sym for sym in common_all if sym not in set(core_30)]

    # Bước 2: Chỉ số VNINDEX 3 năm nền + nối tiếp
    ingest_index_range(
        provider=provider,
        db=db,
        index_code=cfg.timeframe.target_index,
        start_date=baseline_start,
        end_date=end_date,
        run_type="full_index_3y",
        logger=logger,
        force=force,
    )

    # Bước 3: 30 mã trụ đại diện HOSE đủ 3 năm nền + nối tiếp
    ingest_symbols_range(
        provider=provider,
        db=db,
        symbols=core_30,
        start_date=baseline_start,
        end_date=end_date,
        run_type="full_core30_3y",
        logger=logger,
        exchange=cfg.timeframe.target_exchange,
        force=force,
    )

    # Bước 4: Toàn bộ cổ phiếu thường HOSE còn lại trong 30 ngày gần nhất
    # (30 mã trụ đã kéo sát đến `end_date` ở Bước 3 nên không phải kéo trùng lại)
    ingest_symbols_range(
        provider=provider,
        db=db,
        symbols=remaining_hose,
        start_date=all_hose_start,
        end_date=today,
        run_type="full_hose_all_30d",
        logger=logger,
        exchange=cfg.timeframe.target_exchange,
        force=force,
    )


def run_update_mode(
    cfg: AppConfig,
    db: MarketDatabase,
    provider: BaseMarketDataProvider,
    logger: Any,
) -> None:
    """Cập nhật tăng dần (incremental) từ ngày mới nhất trong SQLite đến hôm nay."""
    today = now_vn(cfg.timeframe.timezone_name).date()
    logger.info("=== BẮT ĐẦU CẬP NHẬT NỐI TIẾP (UPDATE -> %s) ===", today.isoformat())

    ingest_securities_master(provider=provider, db=db, logger=logger)

    latest_idx_str = db.get_latest_date(
        table_name="index_daily",
        key_column="index_code",
        key_value=cfg.timeframe.target_index,
        data_source=provider.provider_name,
    )
    idx_start = (
        max(cfg.timeframe.baseline_start_date, date.fromisoformat(latest_idx_str) - timedelta(days=2))
        if latest_idx_str
        else cfg.timeframe.live_start_date
    )

    ingest_index_range(
        provider=provider,
        db=db,
        index_code=cfg.timeframe.target_index,
        start_date=idx_start,
        end_date=today,
        run_type="update_index_incremental",
        logger=logger,
        force=True,
    )

    latest_stk_str = db.get_latest_date(
        table_name="stock_daily",
        data_source=provider.provider_name,
    )
    stk_start = (
        date.fromisoformat(latest_stk_str) - timedelta(days=2)
        if latest_stk_str
        else (today - timedelta(days=10))
    )
    common_all = db.get_common_hose_symbols(core_30_only=False)

    ingest_symbols_range(
        provider=provider,
        db=db,
        symbols=common_all,
        start_date=stk_start,
        end_date=today,
        run_type="update_hose_incremental",
        logger=logger,
        exchange=cfg.timeframe.target_exchange,
        force=True,
    )


def parse_args(argv: List[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Thu thập, làm sạch và nạp dữ liệu lịch sử HOSE vào SQLite."
    )
    parser.add_argument(
        "--mode",
        choices=["smoke", "full", "update"],
        default=None,
        help="Chế độ nạp dữ liệu: smoke (nhanh), full (Phương án A đầy đủ), update (nối tiếp).",
    )
    parser.add_argument(
        "--summary",
        action="store_true",
        help="Chỉ in bảng tóm tắt trạng thái SQLite hiện tại mà không gọi API.",
    )
    parser.add_argument(
        "--provider",
        choices=["ssi", "neo"],
        default=None,
        help="Ghi đè nguồn dữ liệu tạm thời (mặc định đọc từ DATA_PROVIDER trong .env).",
    )
    parser.add_argument(
        "--hose-days",
        type=int,
        default=30,
        help="Số ngày lịch gần nhất kéo cho toàn bộ ~390 cổ phiếu thường HOSE ở chế độ full (mặc định: 30).",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="Bỏ qua cơ chế resumable và kéo lại toàn bộ các đoạn ngày.",
    )
    return parser.parse_args(argv)


def main(argv: Optional[List[str]] = None) -> int:
    _configure_utf8_console()
    args = parse_args(sys.argv[1:] if argv is None else argv)

    cfg = load_config()
    logger = setup_logging(logger_name="market_pulse.ingest", config=cfg)
    db = MarketDatabase(config=cfg)

    if args.summary and args.mode is None:
        print_database_summary(db)
        return 0

    if args.mode is None:
        print("Vui lòng chỉ định `--mode {smoke,full,update}` hoặc `--summary`.")
        return 1

    try:
        provider = (
            create_market_provider(config=cfg, provider_override=args.provider)
            if args.provider
            else create_historical_provider(config=cfg)
        )
        if args.mode == "smoke":
            run_smoke_mode(cfg=cfg, db=db, provider=provider, logger=logger)
        elif args.mode == "full":
            run_full_mode(
                cfg=cfg,
                db=db,
                provider=provider,
                logger=logger,
                hose_all_days=args.hose_days,
                force=args.force,
            )
        elif args.mode == "update":
            run_update_mode(cfg=cfg, db=db, provider=provider, logger=logger)
    except KeyboardInterrupt:
        logger.warning(
            "Đã dừng nạp dữ liệu theo yêu cầu người dùng (Ctrl+C). "
            "Các đoạn đã nạp trước đó đã được lưu an toàn; bạn có thể chạy lại để tiếp tục."
        )
        print_database_summary(db)
        return 130
    except (EnvironmentError, ProviderError, ValueError) as exc:
        logger.error("Nạp dữ liệu thất bại: %s", exc)
        return 1

    print_database_summary(db)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())