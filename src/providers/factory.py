"""
Factory khởi tạo Adapter nguồn dữ liệu thị trường theo biến `DATA_PROVIDER`.

Cho phép chuyển đổi nguồn dữ liệu chính giữa SSI FastConnect Data (`ssi`) và
VPBankS NEO API (`neo`) chỉ bằng cấu hình `.env`, đồng thời hỗ trợ cơ chế
dự phòng lịch sử dài hạn sang SSI khi chạy nguồn chính NEO API.
"""

from __future__ import annotations

from dataclasses import replace
from typing import Optional

from src.config import (
    SUPPORTED_PROVIDERS,
    AppConfig,
    load_config,
    setup_logging,
    validate_required_env,
)
from src.providers.base import BaseMarketDataProvider
from src.providers.neo_provider import NEOProvider
from src.providers.ssi_provider import SSIProvider


def create_market_provider(
    config: Optional[AppConfig] = None,
    provider_override: Optional[str] = None,
) -> BaseMarketDataProvider:
    """
    Khởi tạo Provider chính theo `DATA_PROVIDER` trong `.env` (hoặc `provider_override`).
    Bắt buộc kiểm tra biến môi trường trước khi tạo kết nối (`raise_on_missing=True`).
    """
    cfg = config or load_config()
    logger = setup_logging(logger_name="market_pulse.factory", config=cfg)

    selected = (provider_override or cfg.data_provider).strip().lower()
    if selected not in SUPPORTED_PROVIDERS:
        raise ValueError(
            f"Nguồn dữ liệu không được hỗ trợ: {selected!r}. "
            f"Chỉ chấp nhận: {SUPPORTED_PROVIDERS}."
        )

    effective_cfg = replace(cfg, data_provider=selected) if selected != cfg.data_provider else cfg

    # Kiểm tra đủ biến môi trường bắt buộc (không in lộ khóa bí mật)
    validate_required_env(config=effective_cfg, raise_on_missing=True)

    logger.info("Factory đang khởi tạo Market Data Provider: '%s'", selected)
    if selected == "ssi":
        return SSIProvider(config=effective_cfg)
    return NEOProvider(config=effective_cfg)


def create_historical_provider(
    config: Optional[AppConfig] = None,
) -> BaseMarketDataProvider:
    """
    Khởi tạo Provider phục vụ kéo dữ liệu lịch sử nền (01/11/2023 -> 01/11/2026).

    Quy tắc chọn nguồn:
    - Ưu tiên nguồn chính theo `DATA_PROVIDER`.
    - Nếu `DATA_PROVIDER == "neo"` và `ENABLE_SSI_HISTORICAL_FALLBACK == True`,
      tự động chuyển nguồn bổ trợ lịch sử dài hạn sang `SSIProvider`.
    """
    cfg = config or load_config()
    logger = setup_logging(logger_name="market_pulse.factory", config=cfg)

    if cfg.data_provider == "neo" and cfg.enable_ssi_historical_fallback:
        logger.info(
            "DATA_PROVIDER='neo' đang bật ENABLE_SSI_HISTORICAL_FALLBACK=True -> "
            "sử dụng SSIProvider làm nguồn bổ trợ lịch sử dài hạn."
        )
        return create_market_provider(config=cfg, provider_override="ssi")

    return create_market_provider(config=cfg)