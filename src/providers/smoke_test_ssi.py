"""
Kịch bản kiểm thử thực tế (Smoke Test) cho SSIProvider (SSI API v3) — Phần 2/8.

Cách chạy:
1. Kiểm thử REST (xác thực Bearer v3, securitiesByBoard HOSE, VNINDEX 7 ngày, FPT 5 ngày):
   python -m src.providers.smoke_test_ssi
2. Kiểm thử WebSocket 15 giây (wss://stream.ssi.com.vn/ws/v3):
   python -m src.providers.smoke_test_ssi --stream --seconds 15

Cam kết bảo mật: Tuyệt đối không in apiKey, apiSecret, token hay IP ra màn hình.
"""

from __future__ import annotations

import argparse
import json
import sys
import threading
from datetime import timedelta
from typing import Any, Dict, List

from src.config import load_config, setup_logging
from src.providers.base import ProviderError, now_vn
from src.providers.factory import create_market_provider
from src.providers.ssi_provider import SSIProvider

# Topic chuẩn theo tài liệu Sub/Unsub Market Data (SSI API v3)
DEFAULT_STREAM_TOPICS: List[str] = [
    "indexsummary.VNINDEX",
    "trade.index.VNINDEX",
    "trade.FPT",
    "quote.FPT",
    "room.FPT",
]


def _configure_utf8_console() -> None:
    """Đảm bảo xuất tiếng Việt không lỗi mã hóa trên Windows PowerShell."""
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")
    if hasattr(sys.stderr, "reconfigure"):
        sys.stderr.reconfigure(encoding="utf-8")


def _pretty_json(data: Any) -> str:
    return json.dumps(data, ensure_ascii=False, indent=2, default=str)


def run_rest_smoke_test(provider: SSIProvider) -> int:
    """Thực thi kiểm thử REST SSI API v3 và in khóa JSON thô + Canonical đối chiếu."""
    print("\n" + "=" * 78)
    print("KIỂM THỬ REST — SSI FASTCONNECT API V3 (PHẦN 2/8)")
    print("=" * 78)

    print("\n[1/4] Kiểm tra xác thực & kết nối (health_check)...")
    hc = provider.health_check()
    print(_pretty_json(hc))
    if hc.get("status") != "ok":
        print("\n[LỖI] Kết nối SSI API v3 chưa thành công. Vui lòng kiểm tra khóa trong `.env`.")
        return 1

    print("\n[2/4] Lấy danh sách mã chứng khoán sàn HOSE (fetch_hose_securities)...")
    hose_list = provider.fetch_hose_securities()
    sample_symbols = [item["symbol"] for item in hose_list[:10]]
    print(f"- Tổng số mã HOSE thu thập được: {len(hose_list)}")
    print(f"- 10 mã đầu tiên: {', '.join(sample_symbols)}")

    print("\n[3/4] Thăm dò khóa JSON thô & đối chiếu Canonical (probe_raw_rest_samples)...")
    probe = provider.probe_raw_rest_samples(
        index_code="VNINDEX",
        sample_symbol="FPT",
        index_lookback_days=7,
        stock_lookback_days=5,
    )

    idx_probe = probe["daily_index"]
    print(f"\n--- DAILY INDEX (VNINDEX | {idx_probe['query_window']}) ---")
    print(f"- Số bản ghi securitiesSummary(index=VNINDEX): {idx_probe['record_count']}")
    print("- 1 bản ghi hợp nhất sau ánh xạ Canonical Schema (Nhóm 1 — Index):")
    print(_pretty_json(idx_probe["canonical_sample"]))

    stk_probe = probe["daily_stock_price"]
    print(f"\n--- DAILY STOCK PRICE (FPT | {stk_probe['query_window']}) ---")
    print(f"- Số bản ghi nhận được: {stk_probe['record_count']}")
    print("- 1 bản ghi sau ánh xạ Canonical Schema (Nhóm 2 — Stock):")
    print(_pretty_json(stk_probe["canonical_stock_sample"]))
    print("- 1 bản ghi sau ánh xạ Canonical Schema (Nhóm 3 — Foreign Flow):")
    print(_pretty_json(stk_probe["canonical_foreign_flow_sample"]))

    print("\n[4/4] Kiểm chứng gọi qua giao diện chuẩn (fetch_daily_index & fetch_daily_stock_prices)...")
    today = now_vn().date()
    idx_rows = provider.fetch_daily_index(
        index_code="VNINDEX",
        start_date=today - timedelta(days=7),
        end_date=today,
    )
    stk_rows, flow_rows = provider.fetch_daily_stock_prices(
        start_date=today - timedelta(days=5),
        end_date=today,
        symbols=["FPT"],
        exchange="HOSE",
    )
    print(f"- fetch_daily_index(VNINDEX, 7 ngày): {len(idx_rows)} bản ghi chuẩn.")
    print(
        f"- fetch_daily_stock_prices(FPT, 5 ngày): "
        f"{len(stk_rows)} stock rows, {len(flow_rows)} flow rows."
    )
    print("=" * 78)
    return 0


def run_stream_smoke_test(
    provider: SSIProvider,
    channels: List[str],
    seconds: int,
    max_print_per_channel: int = 2,
) -> int:
    """Kiểm thử kết nối WebSocket SSI API v3 trong `seconds` giây."""
    print("\n" + "=" * 78)
    print(f"KIỂM THỬ WEBSOCKET — SSI API V3 ({seconds} GIÂY)")
    print(f"Topics đăng ký: {', '.join(channels)}")
    print("=" * 78)

    stop_event = threading.Event()
    counter_lock = threading.Lock()
    channel_counts: Dict[str, int] = {}
    errors: List[str] = []

    def _on_message(msg: Dict[str, Any]) -> None:
        ch_key = str(msg.get("channel") or msg.get("event_type") or "unknown")
        with counter_lock:
            channel_counts[ch_key] = channel_counts.get(ch_key, 0) + 1
            seen_count = channel_counts[ch_key]

        if seen_count <= max_print_per_channel:
            raw_payload = msg.get("raw_payload")
            raw_keys = sorted(raw_payload.keys()) if isinstance(raw_payload, dict) else []
            print(f"\n>>> [THÔNG ĐIỆP #{seen_count} | KÊNH {ch_key} | {msg.get('received_at_vn')}]")
            print(f"    Khóa JSON thô ({len(raw_keys)}): {raw_keys}")
            print("    Raw payload:")
            print(_pretty_json(raw_payload))
            print("    Canonical record:")
            print(_pretty_json(msg.get("canonical_record")))

    def _on_error(exc: Exception) -> None:
        with counter_lock:
            errors.append(str(exc))
        print(f"\n[CẢNH BÁO WEBSOCKET] {exc}")

    try:
        provider.start_stream(
            channels=channels,
            on_message=_on_message,
            on_error=_on_error,
            stop_event=stop_event,
        )
        print(f"Đang lắng nghe WebSocket trong {seconds} giây (nhấn Ctrl+C để dừng sớm)...")
        stop_event.wait(timeout=max(1, seconds))
    except KeyboardInterrupt:
        print("\nĐã nhận tín hiệu dừng từ người dùng (Ctrl+C).")
    finally:
        stop_event.set()
        provider.stop_stream()

    total_messages = sum(channel_counts.values())
    print("\n" + "-" * 78)
    print("TỔNG KẾT KIỂM THỬ WEBSOCKET:")
    print(f"- Tổng thông điệp nhận được: {total_messages}")
    if channel_counts:
        for ch_name, cnt in sorted(channel_counts.items()):
            print(f"  * {ch_name}: {cnt} thông điệp")
    else:
        now_local = now_vn()
        print(
            f"- Không có tick mới trong {seconds} giây vừa qua (thời điểm kiểm tra: "
            f"{now_local.strftime('%Y-%m-%d %H:%M:%S %Z')})."
        )
        print(
            "  Lưu ý: Bình thường nếu đang ngoài giờ giao dịch HOSE (09:00–11:30 & 13:00–15:00)."
        )
    print(f"- Số lỗi ghi nhận: {len(errors)}")
    print("-" * 78)
    return 0 if len(errors) == 0 else 1


def parse_args(argv: List[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Smoke test kết nối REST và WebSocket cho SSI FastConnect API v3."
    )
    parser.add_argument(
        "--stream",
        action="store_true",
        help="Chạy kiểm thử luồng WebSocket thay vì kiểm thử REST.",
    )
    parser.add_argument(
        "--seconds",
        type=int,
        default=15,
        help="Thời lượng lắng nghe WebSocket tính bằng giây (mặc định: 15).",
    )
    parser.add_argument(
        "--channels",
        type=str,
        default=",".join(DEFAULT_STREAM_TOPICS),
        help="Danh sách topic WebSocket cách nhau bằng dấu phẩy.",
    )
    return parser.parse_args(argv)


def main(argv: List[str] | None = None) -> int:
    _configure_utf8_console()
    args = parse_args(sys.argv[1:] if argv is None else argv)

    cfg = load_config()
    setup_logging(logger_name="market_pulse", config=cfg)

    try:
        provider = create_market_provider(config=cfg, provider_override="ssi")
    except (EnvironmentError, ProviderError, ValueError) as exc:
        print(f"[LỖI KHỞI TẠO] {exc}")
        return 1

    if not isinstance(provider, SSIProvider):
        print("[LỖI] Provider khởi tạo không phải SSIProvider.")
        return 1

    try:
        if args.stream:
            channel_list = [c.strip() for c in args.channels.split(",") if c.strip()]
            return run_stream_smoke_test(
                provider=provider,
                channels=channel_list,
                seconds=args.seconds,
            )
        return run_rest_smoke_test(provider=provider)
    except ProviderError as exc:
        print(f"[LỖI API SSI] {exc}")
        return 1


if __name__ == "__main__":
    raise SystemExit(main())