"""
Khung Adapter chờ tích hợp VPBankS NEO API (Read-Only).

[CHỜ TÀI LIỆU NEO API KHI CHUYỂN NGUỒN]
Tệp này cố ý KHÔNG bịa đặt bất kỳ URL endpoint, đường dẫn REST, kênh WebSocket hay
tên trường JSON chưa xác minh nào của VPBankS NEO API. Khi được cấp quyền truy cập
chính thức và tài liệu kỹ thuật đầy đủ, chỉ cần điền ánh xạ tại các phương thức dưới
đây và đổi `DATA_PROVIDER=neo` trong `.env` là toàn bộ các tầng sau hoạt động ngay.
"""

from __future__ import annotations

import socket
import threading
from contextlib import contextmanager
from datetime import date
from typing import Any, Callable, Dict, Iterator, List, Optional, Tuple

import requests
import urllib3.util.connection as urllib3_cn

from src.config import AppConfig, load_config, mask_secret, setup_logging
from src.providers.base import (
    BaseMarketDataProvider,
    ProviderNotImplementedError,
    RateLimiter,
)


# ==============================================================================
# 1. TIỆN ÍCH ƯU TIÊN IPv4 CHO MẠNG DUAL-STACK (FPT IPv4/IPv6 -> IPv4 WHITELIST)
# ==============================================================================


@contextmanager
def prefer_ipv4_socket() -> Iterator[None]:
    """
    Ép lớp kết nối urllib3/requests ưu tiên phân giải địa chỉ IPv4 (AF_INET).

    Lý do kỹ thuật:
    Mạng cáp quang dân dụng (như FPT) thường cấp song song IPv4 và IPv6 (dual-stack).
    Khi máy khách tự động đi qua IPv6 trong lúc VPBankS NEO API kiểm soát danh sách
    IP trắng (IP Whitelist) theo IPv4, yêu cầu sẽ bị từ chối. Helper này sẵn sàng
    bọc các lệnh gọi REST/JWT của NEO API khi chuyển nguồn.
    """
    original_gai_family = urllib3_cn.allowed_gai_family

    def _allowed_ipv4_only() -> int:
        return socket.AF_INET

    urllib3_cn.allowed_gai_family = _allowed_ipv4_only
    try:
        yield
    finally:
        urllib3_cn.allowed_gai_family = original_gai_family


def create_ipv4_http_session(timeout_seconds: float = 15.0) -> requests.Session:
    """
    Khởi tạo `requests.Session` dùng riêng cho NEO API với cấu hình sẵn sàng cho
    xác thực Bearer JWT và chế độ chỉ đọc (Read-Only).
    [CHỜ TÀI LIỆU NEO API KHI CHUYỂN NGUỒN]
    """
    session = requests.Session()
    session.headers.update(
        {
            "Accept": "application/json",
            "User-Agent": "MarketPulse-HOSE-Academic/1.0 (Read-Only)",
        }
    )
    session.request = _wrap_default_timeout(session.request, timeout_seconds)  # type: ignore[method-assign]
    return session


def _wrap_default_timeout(
    request_fn: Callable[..., requests.Response],
    default_timeout: float,
) -> Callable[..., requests.Response]:
    """Gắn timeout mặc định để tránh treo ứng dụng khi mất mạng."""

    def _wrapped(*args: Any, **kwargs: Any) -> requests.Response:
        kwargs.setdefault("timeout", default_timeout)
        with prefer_ipv4_socket():
            return request_fn(*args, **kwargs)

    return _wrapped


# ==============================================================================
# 2. LỚP KHUNG ADAPTER VPBANKS NEO API
# ==============================================================================


class NEOProvider(BaseMarketDataProvider):
    """
    Khung Adapter chuẩn cho VPBankS NEO API (REST + WebSocket, JWT, 5 req/s, IP Whitelist).
    [CHỜ TÀI LIỆU NEO API KHI CHUYỂN NGUỒN]
    """

    _PENDING_NOTICE = (
        "[CHỜ TÀI LIỆU NEO API KHI CHUYỂN NGUỒN] Phương thức `{method}` của "
        "VPBankS NEO API chưa được kích hoạt vì đang chờ cấp quyền và đối chiếu "
        "endpoint/JSON schema chính thức từ VPBankS. "
        "Hướng dẫn tạm thời: đặt `DATA_PROVIDER=ssi` trong tệp `.env` để chạy "
        "hoàn chỉnh sản phẩm bằng SSI FastConnect Data API."
    )

    def __init__(self, config: Optional[AppConfig] = None) -> None:
        self._config: AppConfig = config or load_config()
        self._logger = setup_logging(logger_name="market_pulse.neo", config=self._config)
        # Tuân thủ đúng giới hạn tần suất NEO API đọc từ cấu hình (mặc định 5 req/s)
        self._rate_limiter = RateLimiter(float(self._config.neo.rate_limit_rps))
        self._session = create_ipv4_http_session()

        self._logger.info(
            "Khởi tạo khung NEOProvider | rate_limit=%.1f req/s | api_key=%s | "
            "trạng thái=[CHỜ TÀI LIỆU NEO API KHI CHUYỂN NGUỒN]",
            self._rate_limiter.requests_per_second,
            mask_secret(self._config.neo.api_key),
        )

    @property
    def provider_name(self) -> str:
        return "neo"

    @property
    def rate_limiter(self) -> RateLimiter:
        """Bộ giới hạn tần suất 5 req/s sẵn sàng dùng khi tích hợp NEO API."""
        return self._rate_limiter

    def _raise_pending(self, method_name: str) -> None:
        raise ProviderNotImplementedError(
            self._PENDING_NOTICE.format(method=method_name)
        )

    def health_check(self) -> Dict[str, Any]:
        """[CHỜ TÀI LIỆU NEO API KHI CHUYỂN NGUỒN] Kiểm tra JWT và IP Whitelist."""
        self._raise_pending("health_check")
        return {}

    def fetch_hose_securities(self) -> List[Dict[str, Any]]:
        """[CHỜ TÀI LIỆU NEO API KHI CHUYỂN NGUỒN] Lấy danh sách mã toàn sàn HOSE."""
        self._raise_pending("fetch_hose_securities")
        return []

    def fetch_daily_index(
        self,
        index_code: str,
        start_date: date,
        end_date: date,
    ) -> List[Dict[str, Any]]:
        """
        [CHỜ TÀI LIỆU NEO API KHI CHUYỂN NGUỒN]
        Lấy lịch sử chỉ số toàn sàn (VNINDEX) và ánh xạ về `INDEX_CANONICAL_COLUMNS`.
        """
        self._raise_pending("fetch_daily_index")
        return []

    def fetch_daily_stock_prices(
        self,
        start_date: date,
        end_date: date,
        symbols: Optional[List[str]] = None,
        exchange: str = "HOSE",
    ) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
        """
        [CHỜ TÀI LIỆU NEO API KHI CHUYỂN NGUỒN]
        Lấy dữ liệu giá cổ phiếu & dòng tiền khối ngoại toàn sàn HOSE và ánh xạ về
        `STOCK_CANONICAL_COLUMNS` + `FOREIGN_FLOW_CANONICAL_COLUMNS`.
        """
        self._raise_pending("fetch_daily_stock_prices")
        return [], []

    def start_stream(
        self,
        channels: List[str],
        on_message: Callable[[Dict[str, Any]], None],
        on_error: Callable[[Exception], None],
        stop_event: Optional[threading.Event] = None,
    ) -> None:
        """
        [CHỜ TÀI LIỆU NEO API KHI CHUYỂN NGUỒN]
        Kết nối WebSocket thời gian thực của NEO API (xác thực JWT, ưu tiên IPv4)
        và chuẩn hóa thông điệp về khung Canonical.
        """
        self._raise_pending("start_stream")

    def stop_stream(self) -> None:
        """
        [CHỜ TÀI LIỆU NEO API KHI CHUYỂN NGUỒN]
        Đóng kết nối WebSocket của NEO API và giải phóng phiên HTTP.
        """
        self._session.close()
        self._raise_pending("stop_stream")