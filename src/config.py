"""
Tầng cấu hình trung tâm cho dự án 'Nhịp thị trường Việt Nam' (Toàn sàn HOSE).

Sinh viên: Huỳnh Hoàng Huyên | MSSV: K224141664 | Lớp HP: 261BFF401101
Phạm vi Phần 1:
- Tải biến môi trường từ tệp `.env` bằng `python-dotenv`.
- Quản lý đường dẫn tương đối an toàn trên Windows/Linux bằng `pathlib`.
- Đọc cấu hình chuyển nguồn `DATA_PROVIDER` (`ssi` | `neo`), khung thời gian 2 tầng
  và múi giờ chuẩn `Asia/Ho_Chi_Minh` (UTC+7).
- Kiểm tra biến môi trường bắt buộc theo chế độ an toàn, tuyệt đối không in lộ
  khóa bí mật hay token ra console hoặc tệp log.
- Thiết lập hệ thống `logging` đồng bộ múi giờ Việt Nam (console + tệp xoay vòng).

Lưu ý học thuật: Công cụ chỉ đọc dữ liệu thị trường (Read-Only), phục vụ phân tích
định lượng học thuật và không cấu thành khuyến nghị đầu tư.
"""

from __future__ import annotations

import logging
import os
import sys
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone, tzinfo
from logging.handlers import RotatingFileHandler
from pathlib import Path
from typing import Dict, List, Optional
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from dotenv import load_dotenv

# ==============================================================================
# 1. ĐƯỜNG DẪN GỐC DỰ ÁN & TẢI TỆP .ENV
# ==============================================================================

PROJECT_ROOT: Path = Path(__file__).resolve().parent.parent
ENV_FILE_PATH: Path = PROJECT_ROOT / ".env"

# Tải .env nếu tồn tại; không ghi đè biến môi trường đã đặt sẵn ở cấp hệ điều hành
if ENV_FILE_PATH.exists():
    load_dotenv(dotenv_path=ENV_FILE_PATH, override=False)

SUPPORTED_PROVIDERS = ("ssi", "neo")

# Giá trị giữ chỗ dùng để nhận diện biến chưa được người dùng điền khóa thật
PLACEHOLDER_PREFIXES = ("YOUR_", "PLACEHOLDER_", "CHANGE_ME")


# ==============================================================================
# 2. TIỆN ÍCH PHÂN TÍCH BIẾN MÔI TRƯỜNG & ẨN KHÓA BÍ MẬT
# ==============================================================================


def _parse_bool(value: Optional[str], default: bool = False) -> bool:
    """Chuyển đổi chuỗi biến môi trường sang kiểu bool an toàn."""
    if value is None:
        return default
    return value.strip().lower() in {"1", "true", "yes", "on"}


def _parse_int(value: Optional[str], default: int) -> int:
    """Chuyển đổi chuỗi biến môi trường sang số nguyên dương an toàn."""
    if value is None or not value.strip():
        return default
    try:
        return int(value.strip())
    except ValueError as exc:
        raise ValueError(f"Giá trị số nguyên không hợp lệ trong cấu hình: {value!r}") from exc


def _parse_iso_date(value: str, field_name: str) -> date:
    """Kiểm tra và chuyển chuỗi YYYY-MM-DD sang đối tượng date."""
    try:
        return date.fromisoformat(value.strip())
    except ValueError as exc:
        raise ValueError(
            f"Trường {field_name} phải theo định dạng YYYY-MM-DD, nhận được: {value!r}"
        ) from exc


def _resolve_project_path(raw_path: str) -> Path:
    """Chuẩn hóa đường dẫn tương đối dựa trên PROJECT_ROOT."""
    candidate = Path(raw_path.strip())
    if candidate.is_absolute():
        return candidate
    return (PROJECT_ROOT / candidate).resolve()


def _is_configured_value(value: Optional[str]) -> bool:
    """Kiểm tra biến có giá trị thực tế hay vẫn đang trống / giữ chỗ mẫu."""
    if not value:
        return False
    cleaned = value.strip()
    if not cleaned:
        return False
    upper_cleaned = cleaned.upper()
    return not any(upper_cleaned.startswith(prefix) for prefix in PLACEHOLDER_PREFIXES)


def mask_secret(value: Optional[str]) -> str:
    """
    Ẩn hoàn toàn thông tin nhạy cảm trước khi hiển thị hoặc ghi log.
    Tuyệt đối không trả về toàn bộ khóa bí mật.
    """
    if not value or not value.strip():
        return "[CHƯA CẤU HÌNH]"
    cleaned = value.strip()
    if not _is_configured_value(cleaned):
        return "[GIÁ TRỊ MẪU - CHƯA ĐIỀN]"
    if len(cleaned) <= 4:
        return "****"
    return f"***{cleaned[-4:]}"


def get_timezone(tz_name: str = "Asia/Ho_Chi_Minh") -> tzinfo:
    """
    Trả về múi giờ chuẩn Asia/Ho_Chi_Minh (UTC+7).
    Tự động dự phòng UTC+7 cố định nếu môi trường Windows chưa cài gói tzdata.
    """
    try:
        return ZoneInfo(tz_name)
    except ZoneInfoNotFoundError:
        return timezone(timedelta(hours=7), name="UTC+07:00")


# ==============================================================================
# 3. CẤU TRÚC DỮ LIỆU CẤU HÌNH (DATACLASS BẤT BIẾN)
# ==============================================================================


@dataclass(frozen=True)
class SSIConfig:
    """Cấu hình kết nối SSI FastConnect Data API (Read-Only)."""

    consumer_id: str
    consumer_secret: str
    rest_url: str
    stream_url: str
    verify_ssl: bool


@dataclass(frozen=True)
class NEOConfig:
    """
    Cấu hình khung cho VPBankS NEO API (Read-Only).
    [CHỜ TÀI LIỆU NEO API KHI CHUYỂN NGUỒN]
    """

    base_url: str
    ws_url: str
    api_key: str
    api_secret: str
    jwt_token: str
    rate_limit_rps: int


@dataclass(frozen=True)
class MarketTimeframeConfig:
    """Cấu hình khung thời gian 2 tầng & múi giờ chuẩn toàn hệ thống."""

    timezone_name: str
    baseline_start_date: date
    baseline_end_date: date
    live_start_date: date
    target_exchange: str
    target_index: str

    @property
    def tz(self) -> tzinfo:
        return get_timezone(self.timezone_name)


@dataclass(frozen=True)
class AppConfig:
    """Tập cấu hình tổng hợp toàn dự án."""

    project_root: Path
    data_dir: Path
    data_sample_dir: Path
    logs_dir: Path
    sqlite_db_path: Path
    log_file_path: Path
    log_level: str
    data_provider: str
    enable_ssi_historical_fallback: bool
    timeframe: MarketTimeframeConfig
    ssi: SSIConfig
    neo: NEOConfig


def load_config() -> AppConfig:
    """Đọc toàn bộ cấu hình từ biến môi trường và kiểm tra tính nhất quán cơ bản."""
    data_provider = os.getenv("DATA_PROVIDER", "ssi").strip().lower()
    if data_provider not in SUPPORTED_PROVIDERS:
        raise ValueError(
            f"DATA_PROVIDER không hợp lệ: {data_provider!r}. "
            f"Chỉ chấp nhận một trong các giá trị: {SUPPORTED_PROVIDERS}."
        )

    baseline_start = _parse_iso_date(
        os.getenv("BASELINE_START_DATE", "2023-11-01"), "BASELINE_START_DATE"
    )
    baseline_end = _parse_iso_date(
        os.getenv("BASELINE_END_DATE", "2026-11-01"), "BASELINE_END_DATE"
    )
    live_start = _parse_iso_date(
        os.getenv("LIVE_START_DATE", "2026-11-02"), "LIVE_START_DATE"
    )

    if baseline_start >= baseline_end:
        raise ValueError(
            f"BASELINE_START_DATE ({baseline_start}) phải sớm hơn "
            f"BASELINE_END_DATE ({baseline_end})."
        )
    if live_start <= baseline_end:
        raise ValueError(
            f"LIVE_START_DATE ({live_start}) phải sau ngày chốt lịch sử nền "
            f"BASELINE_END_DATE ({baseline_end})."
        )

    rate_limit_rps = _parse_int(os.getenv("NEO_RATE_LIMIT_RPS", "5"), default=5)
    if rate_limit_rps <= 0:
        raise ValueError("NEO_RATE_LIMIT_RPS phải là số nguyên lớn hơn 0.")

    sqlite_db_path = _resolve_project_path(
        os.getenv("SQLITE_DB_PATH", "data/market_pulse.db")
    )
    log_file_path = _resolve_project_path(
        os.getenv("LOG_FILE_PATH", "logs/market_pulse.log")
    )

    return AppConfig(
        project_root=PROJECT_ROOT,
        data_dir=(PROJECT_ROOT / "data").resolve(),
        data_sample_dir=(PROJECT_ROOT / "data_sample").resolve(),
        logs_dir=(PROJECT_ROOT / "logs").resolve(),
        sqlite_db_path=sqlite_db_path,
        log_file_path=log_file_path,
        log_level=os.getenv("LOG_LEVEL", "INFO").strip().upper(),
        data_provider=data_provider,
        enable_ssi_historical_fallback=_parse_bool(
            os.getenv("ENABLE_SSI_HISTORICAL_FALLBACK"), default=True
        ),
        timeframe=MarketTimeframeConfig(
            timezone_name=os.getenv("APP_TIMEZONE", "Asia/Ho_Chi_Minh").strip(),
            baseline_start_date=baseline_start,
            baseline_end_date=baseline_end,
            live_start_date=live_start,
            target_exchange=os.getenv("TARGET_EXCHANGE", "HOSE").strip().upper(),
            target_index=os.getenv("TARGET_INDEX", "VNINDEX").strip().upper(),
        ),
        ssi=SSIConfig(
            consumer_id=os.getenv("SSI_CONSUMER_ID", "").strip(),
            consumer_secret=os.getenv("SSI_CONSUMER_SECRET", "").strip(),
            rest_url=os.getenv("SSI_REST_URL", "https://fc-data.ssi.com.vn/").strip(),
            stream_url=os.getenv(
                "SSI_STREAM_URL", "https://fc-datahub.ssi.com.vn/"
            ).strip(),
            verify_ssl=_parse_bool(os.getenv("SSI_VERIFY_SSL"), default=True),
        ),
        neo=NEOConfig(
            # [CHỜ TÀI LIỆU NEO API KHI CHUYỂN NGUỒN]
            base_url=os.getenv("NEO_BASE_URL", "PLACEHOLDER_NEO_REST_BASE_URL").strip(),
            ws_url=os.getenv("NEO_WS_URL", "PLACEHOLDER_NEO_WEBSOCKET_URL").strip(),
            api_key=os.getenv("NEO_API_KEY", "").strip(),
            api_secret=os.getenv("NEO_API_SECRET", "").strip(),
            jwt_token=os.getenv("NEO_JWT_TOKEN", "").strip(),
            rate_limit_rps=rate_limit_rps,
        ),
    )


# ==============================================================================
# 4. KIỂM TRA BIẾN MÔI TRƯỜNG BẮT BUỘC (KHÔNG LÀM LỘ KHÓA BÍ MẬT)
# ==============================================================================


def validate_required_env(
    config: Optional[AppConfig] = None,
    raise_on_missing: bool = False,
) -> Dict[str, object]:
    """
    Kiểm tra các biến môi trường bắt buộc ứng với `DATA_PROVIDER` hiện tại.

    Trả về báo cáo trạng thái an toàn (chỉ liệt kê tên biến bị thiếu, tuyệt đối
    không trả về hoặc in giá trị khóa bí mật).
    """
    cfg = config or load_config()
    missing_vars: List[str] = []

    if cfg.data_provider == "ssi":
        if not _is_configured_value(cfg.ssi.consumer_id):
            missing_vars.append("SSI_CONSUMER_ID")
        if not _is_configured_value(cfg.ssi.consumer_secret):
            missing_vars.append("SSI_CONSUMER_SECRET")
        if not _is_configured_value(cfg.ssi.rest_url):
            missing_vars.append("SSI_REST_URL")
        if not _is_configured_value(cfg.ssi.stream_url):
            missing_vars.append("SSI_STREAM_URL")

    elif cfg.data_provider == "neo":
        # [CHỜ TÀI LIỆU NEO API KHI CHUYỂN NGUỒN]
        # Kiểm tra khung cấu hình cơ bản cho NEO API trước khi kết nối
        if not _is_configured_value(cfg.neo.base_url):
            missing_vars.append("NEO_BASE_URL")
        if not _is_configured_value(cfg.neo.ws_url):
            missing_vars.append("NEO_WS_URL")
        has_key_pair = _is_configured_value(cfg.neo.api_key) and _is_configured_value(
            cfg.neo.api_secret
        )
        has_jwt = _is_configured_value(cfg.neo.jwt_token)
        if not (has_key_pair or has_jwt):
            missing_vars.append("NEO_API_KEY + NEO_API_SECRET (hoặc NEO_JWT_TOKEN)")

    is_ready = len(missing_vars) == 0

    if not is_ready and raise_on_missing:
        missing_list = ", ".join(missing_vars)
        raise EnvironmentError(
            f"Thiếu hoặc chưa điền biến môi trường bắt buộc cho nguồn "
            f"DATA_PROVIDER='{cfg.data_provider}': {missing_list}. "
            f"Vui lòng cập nhật tệp `.env` (tham khảo `.env.example`)."
        )

    return {
        "provider": cfg.data_provider,
        "env_file_exists": ENV_FILE_PATH.exists(),
        "is_ready": is_ready,
        "missing_vars": missing_vars,
    }


# ==============================================================================
# 5. CẤU HÌNH LOGGING ĐỒNG BỘ MÚI GIỜ VIỆT NAM (CONSOLE + TỆP LOG)
# ==============================================================================


class VietnamTimeFormatter(logging.Formatter):
    """Bộ định dạng log luôn ghi dấu thời gian theo Asia/Ho_Chi_Minh (UTC+7)."""

    def __init__(self, fmt: str, tz: tzinfo) -> None:
        super().__init__(fmt=fmt)
        self._tz = tz

    def formatTime(
        self, record: logging.LogRecord, datefmt: Optional[str] = None
    ) -> str:
        dt = datetime.fromtimestamp(record.created, tz=self._tz)
        if datefmt:
            return dt.strftime(datefmt)
        return dt.isoformat(timespec="seconds")


def setup_logging(
    logger_name: str = "market_pulse",
    config: Optional[AppConfig] = None,
) -> logging.Logger:
    """
    Khởi tạo logger ghi đồng thời ra console (stdout) và tệp log xoay vòng (UTF-8).
    Tránh nhân bản handler khi gọi lại nhiều lần trong Streamlit hoặc Pytest.
    """
    cfg = config or load_config()
    cfg.log_file_path.parent.mkdir(parents=True, exist_ok=True)

    logger = logging.getLogger(logger_name)
    numeric_level = getattr(logging, cfg.log_level, logging.INFO)
    logger.setLevel(numeric_level)
    logger.propagate = False

    if logger.handlers:
        return logger

    formatter = VietnamTimeFormatter(
        fmt="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
        tz=cfg.timeframe.tz,
    )

    # Handler 1: Xuất ra màn hình console (UTF-8 an toàn cho tiếng Việt trên Windows)
    console_handler = logging.StreamHandler(stream=sys.stdout)
    console_handler.setLevel(numeric_level)
    console_handler.setFormatter(formatter)

    # Handler 2: Ghi ra tệp xoay vòng (tối đa 5 MB/tệp, giữ 3 bản lưu)
    file_handler = RotatingFileHandler(
        filename=cfg.log_file_path,
        maxBytes=5 * 1024 * 1024,
        backupCount=3,
        encoding="utf-8",
    )
    file_handler.setLevel(numeric_level)
    file_handler.setFormatter(formatter)

    logger.addHandler(console_handler)
    logger.addHandler(file_handler)
    return logger


def get_safe_config_summary(config: Optional[AppConfig] = None) -> Dict[str, str]:
    """Tạo bản tóm tắt cấu hình đã ẩn toàn bộ khóa bí mật để kiểm tra vận hành."""
    cfg = config or load_config()
    return {
        "data_provider": cfg.data_provider,
        "enable_ssi_historical_fallback": str(cfg.enable_ssi_historical_fallback),
        "target_exchange": cfg.timeframe.target_exchange,
        "target_index": cfg.timeframe.target_index,
        "timezone": cfg.timeframe.timezone_name,
        "baseline_window": (
            f"{cfg.timeframe.baseline_start_date.isoformat()} -> "
            f"{cfg.timeframe.baseline_end_date.isoformat()}"
        ),
        "live_start_date": cfg.timeframe.live_start_date.isoformat(),
        "sqlite_db_path": str(cfg.sqlite_db_path),
        "log_file_path": str(cfg.log_file_path),
        "ssi_consumer_id": mask_secret(cfg.ssi.consumer_id),
        "ssi_consumer_secret": mask_secret(cfg.ssi.consumer_secret),
        "neo_api_key": mask_secret(cfg.neo.api_key),
        "neo_api_secret": mask_secret(cfg.neo.api_secret),
        "neo_rate_limit_rps": str(cfg.neo.rate_limit_rps),
    }


# ==============================================================================
# 6. TỰ KIỂM TRA CẤU HÌNH KHI CHẠY TRỰC TIẾP: python -m src.config
# ==============================================================================

if __name__ == "__main__":
    app_cfg = load_config()
    app_logger = setup_logging(config=app_cfg)
    validation = validate_required_env(config=app_cfg, raise_on_missing=False)
    summary = get_safe_config_summary(config=app_cfg)

    app_logger.info("=== KIỂM TRA CẤU HÌNH KHỞI TẠO (PHẦN 1) ===")
    for key, val in summary.items():
        app_logger.info("  %-32s: %s", key, val)

    if validation["is_ready"]:
        app_logger.info(
            "Trạng thái biến môi trường cho nguồn '%s': SẴN SÀNG.",
            validation["provider"],
        )
    else:
        app_logger.warning(
            "Nguồn '%s' chưa đủ biến môi trường bắt buộc: %s",
            validation["provider"],
            ", ".join(validation["missing_vars"]),
        )