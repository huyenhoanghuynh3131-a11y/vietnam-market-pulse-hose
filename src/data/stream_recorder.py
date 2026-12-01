"""
Bộ ghi luồng WebSocket thời gian thực vào SQLite (`intraday_stream_events`).

Đặc điểm kỹ thuật:
- Mặc định đăng ký 32 topics gọn nhẹ toàn sàn HOSE:
  * `indexsummary.VNINDEX`, `trade.index.VNINDEX`
  * 3 kênh (`trade`, `quote`, `room`) cho Top 10 cổ phiếu thanh khoản HOSE:
    FPT, VCB, HPG, VHM, TCB, MBB, MWG, SSI, VNM, ACB.
- Gom đệm an toàn đa luồng (`threading.Lock`) và ghi hàng loạt (batch insert) vào SQLite
  (chế độ WAL) mỗi 3 giây hoặc mỗi 50 bản ghi, xả sạch toàn bộ bộ đệm trước khi thoát.
- Hỗ trợ `--duration 60` (test nhanh) hoặc `--duration 0` (chạy suốt phiên đến khi nhấn Ctrl+C).
- Xử lý êm trường hợp ngoài giờ giao dịch (0 bản ghi không gây lỗi) và ghi nhật ký vào `ingestion_runs`.
"""

from __future__ import annotations

import argparse
import sys
import threading
import time
from typing import Any, Dict, List, Optional, Sequence

from src.config import load_config, setup_logging
from src.data.cleaner import (
    DEFAULT_STREAM_TOP10_SYMBOLS,
    clean_stream_message,
    normalize_timestamp_vn,
)
from src.data.database import MarketDatabase
from src.providers.base import ProviderError, now_vn
from src.providers.factory import create_market_provider


def _configure_utf8_console() -> None:
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")
    if hasattr(sys.stderr, "reconfigure"):
        sys.stderr.reconfigure(encoding="utf-8")


def build_default_topics(
    index_code: str = "VNINDEX",
    symbols: Sequence[str] = DEFAULT_STREAM_TOP10_SYMBOLS,
) -> List[str]:
    """Tạo danh sách topics WebSocket mặc định (2 kênh chỉ số + 3 kênh * N mã cổ phiếu)."""
    idx = index_code.strip().upper()
    topics: List[str] = [
        f"indexsummary.{idx}",
        f"trade.index.{idx}",
    ]
    seen: set[str] = set()
    for raw_sym in symbols:
        sym = raw_sym.strip().upper()
        if not sym or sym in seen:
            continue
        seen.add(sym)
        topics.extend([f"trade.{sym}", f"quote.{sym}", f"room.{sym}"])
    return topics


class StreamRecorder:
    """
    Quản lý bộ đệm và tiến trình ghi luồng WebSocket thời gian thực vào SQLite.
    Mọi thao tác ghi SQLite diễn ra trên luồng chính định kỳ để tránh tranh chấp kết nối.
    """

    def __init__(
        self,
        db: MarketDatabase,
        provider: Any,
        topics: List[str],
        logger: Any,
        flush_interval: float = 3.0,
        batch_size: int = 50,
    ) -> None:
        self._db = db
        self._provider = provider
        self._topics = topics
        self._logger = logger
        self._flush_interval = max(1.0, float(flush_interval))
        self._batch_size = max(1, int(batch_size))

        self._lock = threading.Lock()
        self._buffer: List[Dict[str, Any]] = []
        self._stats: Dict[str, int] = {
            "received_raw": 0,
            "control_or_skipped": 0,
            "valid": 0,
            "inserted": 0,
            "duplicated": 0,
            "errors": 0,
        }
        self._last_error: str = ""

    def _on_message(self, msg: Dict[str, Any]) -> None:
        """Callback nhận thông điệp từ luồng WebSocket, làm sạch và đẩy vào bộ đệm."""
        cleaned = clean_stream_message(msg)
        with self._lock:
            self._stats["received_raw"] += 1
            if cleaned is None:
                self._stats["control_or_skipped"] += 1
                return
            self._stats["valid"] += 1
            self._buffer.append(cleaned)

    def _on_error(self, exc: Exception) -> None:
        with self._lock:
            self._stats["errors"] += 1
            self._last_error = str(exc)
        self._logger.warning("[stream_recorder] Cảnh báo luồng WebSocket: %s", exc)

    def flush_buffer(self) -> int:
        """Xả bộ đệm hiện tại xuống SQLite theo lô."""
        with self._lock:
            if not self._buffer:
                return 0
            batch = self._buffer
            self._buffer = []

        inserted, duplicated = self._db.insert_stream_events_batch(batch)
        with self._lock:
            self._stats["inserted"] += inserted
            self._stats["duplicated"] += duplicated
        return inserted

    def run(self, duration_seconds: int = 60) -> Dict[str, Any]:
        """
        Chạy bộ ghi luồng WebSocket:
        - `duration_seconds > 0`: tự dừng sạch sau đúng số giây chỉ định.
        - `duration_seconds == 0`: chạy liên tục suốt phiên đến khi nhấn Ctrl+C.
        """
        started_at_vn = normalize_timestamp_vn(now_vn())
        stop_event = threading.Event()
        start_mono = time.monotonic()
        last_flush_mono = start_mono
        last_heartbeat_log_mono = start_mono
        status = "success"

        self._logger.info(
            "=== BẮT ĐẦU GHI LUỒNG WEBSOCKET VÀO SQLITE | %d topics | duration=%s ===",
            len(self._topics),
            f"{duration_seconds}s" if duration_seconds > 0 else "liên tục (Ctrl+C để dừng)",
        )

        try:
            self._provider.start_stream(
                channels=self._topics,
                on_message=self._on_message,
                on_error=self._on_error,
                stop_event=stop_event,
            )

            while not stop_event.is_set():
                now_mono = time.monotonic()
                elapsed = now_mono - start_mono

                if duration_seconds > 0 and elapsed >= duration_seconds:
                    break

                with self._lock:
                    buf_len = len(self._buffer)

                if buf_len >= self._batch_size or (
                    buf_len > 0 and (now_mono - last_flush_mono) >= self._flush_interval
                ):
                    flushed = self.flush_buffer()
                    last_flush_mono = now_mono
                    if flushed > 0:
                        self._logger.info(
                            "[stream_recorder] Đã ghi lô +%d bản ghi | tổng lưu=%d | trùng bỏ qua=%d",
                            flushed,
                            self._stats["inserted"],
                            self._stats["duplicated"],
                        )

                # In nhịp sống mỗi 30 giây khi chạy dài suốt phiên
                if (now_mono - last_heartbeat_log_mono) >= 30.0:
                    last_heartbeat_log_mono = now_mono
                    self._logger.info(
                        "[stream_recorder] Đang ghi... elapsed=%.0fs | nhận=%d | hợp lệ=%d | đã lưu=%d",
                        elapsed,
                        self._stats["received_raw"],
                        self._stats["valid"],
                        self._stats["inserted"],
                    )

                stop_event.wait(timeout=0.25)

        except KeyboardInterrupt:
            self._logger.info("Đã nhận Ctrl+C -> đang xả bộ đệm và đóng kết nối WebSocket...")
        except ProviderError as exc:
            status = "failed"
            self._last_error = str(exc)
            self._logger.error("Lỗi nghiêm trọng từ Provider WebSocket: %s", exc)
        finally:
            stop_event.set()
            try:
                self._provider.stop_stream()
            except Exception as exc:  # noqa: BLE001
                self._logger.debug("Bỏ qua ngoại lệ nhẹ khi dừng stream: %s", exc)

            # Xả sạch phần dữ liệu còn lại trong bộ đệm trước khi kết thúc
            remaining_inserted = self.flush_buffer()
            if remaining_inserted > 0:
                self._logger.info(
                    "[stream_recorder] Đã xả nốt +%d bản ghi cuối cùng xuống SQLite.",
                    remaining_inserted,
                )

        finished_at_vn = normalize_timestamp_vn(now_vn())
        elapsed_total = round(time.monotonic() - start_mono, 1)

        with self._lock:
            stats_copy = dict(self._stats)
            last_err = self._last_error

        if status == "success" and stats_copy["errors"] > 0 and stats_copy["inserted"] == 0:
            status = "partial"

        note_parts = [
            f"duration_sec={elapsed_total}",
            f"topics={len(self._topics)}",
            f"control_or_skipped={stats_copy['control_or_skipped']}",
            f"errors={stats_copy['errors']}",
        ]
        if stats_copy["inserted"] == 0:
            note_parts.append(
                "no_live_ticks=Bình thường nếu đang ngoài giờ giao dịch HOSE (09:00-11:30 & 13:00-15:00)"
            )
        if last_err:
            note_parts.append(f"last_error={last_err[:160]}")

        self._db.log_ingestion_run(
            run_type="stream_recorder",
            data_source=self._provider.provider_name,
            status=status,
            started_at_vn=started_at_vn,
            finished_at_vn=finished_at_vn,
            records_received=stats_copy["received_raw"],
            records_valid=stats_copy["valid"],
            records_upserted=stats_copy["inserted"],
            records_dropped=stats_copy["control_or_skipped"],
            records_duplicated=stats_copy["duplicated"],
            notes="; ".join(note_parts),
        )

        return {
            "status": status,
            "started_at_vn": started_at_vn,
            "finished_at_vn": finished_at_vn,
            "elapsed_seconds": elapsed_total,
            "topics_count": len(self._topics),
            **stats_copy,
        }


def parse_args(argv: List[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Ghi luồng WebSocket thời gian thực HOSE vào SQLite (`intraday_stream_events`)."
    )
    parser.add_argument(
        "--duration",
        type=int,
        default=60,
        help="Thời lượng ghi tính bằng giây (mặc định: 60; đặt 0 để chạy liên tục đến khi nhấn Ctrl+C).",
    )
    parser.add_argument(
        "--symbols",
        type=str,
        default=",".join(DEFAULT_STREAM_TOP10_SYMBOLS),
        help="Danh sách mã cổ phiếu theo dõi cách nhau bằng dấu phẩy.",
    )
    parser.add_argument(
        "--flush-interval",
        type=float,
        default=3.0,
        help="Chu kỳ xả bộ đệm vào SQLite tính bằng giây (mặc định: 3.0).",
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        default=50,
        help="Ngưỡng số bản ghi tự động xả lô vào SQLite (mặc định: 50).",
    )
    parser.add_argument(
        "--provider",
        choices=["ssi", "neo"],
        default=None,
        help="Ghi đè nguồn dữ liệu tạm thời (mặc định đọc từ `.env`).",
    )
    return parser.parse_args(argv)


def main(argv: Optional[List[str]] = None) -> int:
    _configure_utf8_console()
    args = parse_args(sys.argv[1:] if argv is None else argv)

    cfg = load_config()
    logger = setup_logging(logger_name="market_pulse.stream", config=cfg)
    db = MarketDatabase(config=cfg)

    symbols = [s.strip().upper() for s in args.symbols.split(",") if s.strip()]
    topics = build_default_topics(
        index_code=cfg.timeframe.target_index,
        symbols=symbols,
    )

    try:
        provider = create_market_provider(config=cfg, provider_override=args.provider)
    except (EnvironmentError, ProviderError, ValueError) as exc:
        logger.error("Không thể khởi tạo Provider cho StreamRecorder: %s", exc)
        return 1

    recorder = StreamRecorder(
        db=db,
        provider=provider,
        topics=topics,
        logger=logger,
        flush_interval=args.flush_interval,
        batch_size=args.batch_size,
    )
    result = recorder.run(duration_seconds=max(0, args.duration))

    print("\n" + "=" * 78)
    print("TỔNG KẾT GHI LUỒNG WEBSOCKET VÀO SQLITE")
    print("=" * 78)
    print(f"- Trạng thái        : {result['status']}")
    print(f"- Thời lượng thực tế: {result['elapsed_seconds']} giây ({result['topics_count']} topics)")
    print(f"- Tổng gói tin nhận : {result['received_raw']} (bỏ qua điều khiển/lọc: {result['control_or_skipped']})")
    print(f"- Bản ghi hợp lệ    : {result['valid']}")
    print(f"- Đã lưu SQLite mới : {result['inserted']} | Trùng bỏ qua: {result['duplicated']}")
    print(f"- Số cảnh báo lỗi   : {result['errors']}")
    if result["inserted"] == 0:
        print(
            "- Ghi chú           : 0 bản ghi mới — hoàn toàn bình thường nếu đang ngoài giờ "
            "giao dịch HOSE (Thứ 2–Thứ 6: 09:00–11:30 & 13:00–15:00)."
        )
    print("=" * 78 + "\n")
    return 0 if result["status"] != "failed" else 1


if __name__ == "__main__":
    raise SystemExit(main())