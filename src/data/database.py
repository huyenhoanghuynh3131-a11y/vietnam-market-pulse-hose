"""
Tầng quản trị cơ sở dữ liệu SQLite (`data/market_pulse.db`) cho dự án
'Nhịp thị trường Việt Nam' (Toàn sàn HOSE).

Phạm vi Phần 3:
- Quản lý kết nối SQLite ở chế độ WAL (`PRAGMA journal_mode=WAL`), bật khóa ngoại
  (`PRAGMA foreign_keys=ON`) và `timeout=30` để Streamlit đọc song song khi WebSocket đang ghi.
- Khởi tạo đủ 6 bảng chuẩn hóa kèm ràng buộc UNIQUE và chỉ mục (INDEX) tối ưu chuỗi thời gian:
  1. securities_master
  2. index_daily
  3. stock_daily
  4. foreign_flow_daily
  5. intraday_stream_events
  6. ingestion_runs
- Cung cấp các phương thức upsert an toàn, batch insert cho luồng Streaming,
  truy vấn ngày/mã đã nạp (phục vụ chạy resumable) và thống kê tổng quan CSDL.
"""

from __future__ import annotations

import sqlite3
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Dict, Iterator, List, Optional, Sequence, Set, Tuple

import pandas as pd

from src.config import AppConfig, load_config, setup_logging
from src.providers.base import (
    FOREIGN_FLOW_CANONICAL_COLUMNS,
    INDEX_CANONICAL_COLUMNS,
    STOCK_CANONICAL_COLUMNS,
    format_timestamp_vn,
    now_vn,
)

# ==============================================================================
# 1. DANH SÁCH CỘT & BẢNG HỢP LỆ (CHỐNG SQL INJECTION KHI TRUY VẤN ĐỘNG)
# ==============================================================================

SECURITIES_MASTER_COLUMNS: Tuple[str, ...] = (
    "symbol",
    "exchange",
    "stock_name",
    "stock_en_name",
    "icb_code",
    "icb_name",
    "cw_underlying",
    "listed_share",
    "is_common_stock",
    "is_core_30",
    "data_source",
    "updated_at_vn",
)

STREAM_EVENT_COLUMNS: Tuple[str, ...] = (
    "received_at_vn",
    "timestamp_vn",
    "trading_date",
    "session_status",
    "data_source",
    "topic",
    "event_type",
    "symbol_or_index",
    "index_value",
    "index_change_pct",
    "advancers_count",
    "decliners_count",
    "unchanged_count",
    "ceiling_count",
    "floor_count",
    "total_matched_vol",
    "total_matched_val",
    "total_putthrough_val",
    "close_price",
    "matched_vol",
    "matched_val",
    "best_bid_price_1",
    "best_bid_vol_1",
    "best_ask_price_1",
    "best_ask_vol_1",
    "foreign_buy_vol",
    "foreign_sell_vol",
    "foreign_net_vol",
    "foreign_buy_val",
    "foreign_sell_val",
    "foreign_net_val",
    "foreign_room_remain",
    "payload_hash",
)

ALLOWED_DATE_TABLES: Set[str] = {
    "index_daily",
    "stock_daily",
    "foreign_flow_daily",
    "intraday_stream_events",
}

ALLOWED_KEY_COLUMNS: Set[str] = {
    "index_code",
    "symbol",
    "symbol_or_index",
    "event_type",
    "topic",
}

ALLOWED_ALL_TABLES: Set[str] = {
    "securities_master",
    "index_daily",
    "stock_daily",
    "foreign_flow_daily",
    "intraday_stream_events",
    "ingestion_runs",
}


# ==============================================================================
# 2. CÂU LỆNH DDL KHỞI TẠO 6 BẢNG & CHỈ MỤC
# ==============================================================================

SCHEMA_DDL: Tuple[str, ...] = (
    """
    CREATE TABLE IF NOT EXISTS securities_master (
        symbol          TEXT PRIMARY KEY,
        exchange        TEXT NOT NULL,
        stock_name      TEXT,
        stock_en_name   TEXT,
        icb_code        TEXT,
        icb_name        TEXT,
        cw_underlying   TEXT,
        listed_share    INTEGER,
        is_common_stock INTEGER NOT NULL DEFAULT 0,
        is_core_30      INTEGER NOT NULL DEFAULT 0,
        data_source     TEXT NOT NULL,
        updated_at_vn   TEXT NOT NULL
    );
    """,
    "CREATE INDEX IF NOT EXISTS idx_sec_exchange_common ON securities_master (exchange, is_common_stock);",
    "CREATE INDEX IF NOT EXISTS idx_sec_core_30 ON securities_master (is_core_30);",
    """
    CREATE TABLE IF NOT EXISTS index_daily (
        id                   INTEGER PRIMARY KEY AUTOINCREMENT,
        timestamp_vn         TEXT NOT NULL,
        trading_date         TEXT NOT NULL,
        session_status       TEXT NOT NULL,
        data_source          TEXT NOT NULL,
        index_code           TEXT NOT NULL,
        index_value          REAL NOT NULL,
        index_open           REAL,
        index_high           REAL,
        index_low            REAL,
        index_ref            REAL,
        index_change_pct     REAL,
        advancers_count      INTEGER,
        decliners_count      INTEGER,
        unchanged_count      INTEGER,
        ceiling_count        INTEGER,
        floor_count          INTEGER,
        total_matched_vol    INTEGER,
        total_matched_val    REAL,
        total_putthrough_val REAL,
        UNIQUE (index_code, trading_date, data_source)
    );
    """,
    "CREATE INDEX IF NOT EXISTS idx_index_daily_code_date ON index_daily (index_code, trading_date);",
    "CREATE INDEX IF NOT EXISTS idx_index_daily_date ON index_daily (trading_date);",
    """
    CREATE TABLE IF NOT EXISTS stock_daily (
        id               INTEGER PRIMARY KEY AUTOINCREMENT,
        timestamp_vn     TEXT NOT NULL,
        trading_date     TEXT NOT NULL,
        session_status   TEXT NOT NULL,
        data_source      TEXT NOT NULL,
        symbol           TEXT NOT NULL,
        exchange         TEXT NOT NULL,
        ref_price        REAL,
        ceiling_price    REAL,
        floor_price      REAL,
        open_price       REAL,
        high_price       REAL,
        low_price        REAL,
        close_price      REAL NOT NULL,
        matched_vol      INTEGER,
        matched_val      REAL,
        best_bid_price_1 REAL,
        best_bid_vol_1   INTEGER,
        best_ask_price_1 REAL,
        best_ask_vol_1   INTEGER,
        UNIQUE (symbol, trading_date, data_source)
    );
    """,
    "CREATE INDEX IF NOT EXISTS idx_stock_daily_sym_date ON stock_daily (symbol, trading_date);",
    "CREATE INDEX IF NOT EXISTS idx_stock_daily_date_exch ON stock_daily (trading_date, exchange);",
    """
    CREATE TABLE IF NOT EXISTS foreign_flow_daily (
        id                    INTEGER PRIMARY KEY AUTOINCREMENT,
        timestamp_vn          TEXT NOT NULL,
        trading_date          TEXT NOT NULL,
        session_status        TEXT NOT NULL,
        data_source           TEXT NOT NULL,
        symbol                TEXT NOT NULL,
        foreign_buy_vol       INTEGER,
        foreign_sell_vol      INTEGER,
        foreign_net_vol       INTEGER,
        foreign_buy_val       REAL,
        foreign_sell_val      REAL,
        foreign_net_val       REAL,
        foreign_room_remain   INTEGER,
        inflow_advancers_val  REAL,
        outflow_decliners_val REAL,
        UNIQUE (symbol, trading_date, data_source)
    );
    """,
    "CREATE INDEX IF NOT EXISTS idx_ff_daily_sym_date ON foreign_flow_daily (symbol, trading_date);",
    "CREATE INDEX IF NOT EXISTS idx_ff_daily_date ON foreign_flow_daily (trading_date);",
    """
    CREATE TABLE IF NOT EXISTS intraday_stream_events (
        id                   INTEGER PRIMARY KEY AUTOINCREMENT,
        received_at_vn       TEXT NOT NULL,
        timestamp_vn         TEXT NOT NULL,
        trading_date         TEXT NOT NULL,
        session_status       TEXT NOT NULL,
        data_source          TEXT NOT NULL,
        topic                TEXT NOT NULL,
        event_type           TEXT NOT NULL,
        symbol_or_index      TEXT,
        index_value          REAL,
        index_change_pct     REAL,
        advancers_count      INTEGER,
        decliners_count      INTEGER,
        unchanged_count      INTEGER,
        ceiling_count        INTEGER,
        floor_count          INTEGER,
        total_matched_vol    INTEGER,
        total_matched_val    REAL,
        total_putthrough_val REAL,
        close_price          REAL,
        matched_vol          INTEGER,
        matched_val          REAL,
        best_bid_price_1     REAL,
        best_bid_vol_1       INTEGER,
        best_ask_price_1     REAL,
        best_ask_vol_1       INTEGER,
        foreign_buy_vol      INTEGER,
        foreign_sell_vol     INTEGER,
        foreign_net_vol      INTEGER,
        foreign_buy_val      REAL,
        foreign_sell_val     REAL,
        foreign_net_val      REAL,
        foreign_room_remain  INTEGER,
        payload_hash         TEXT NOT NULL,
        UNIQUE (trading_date, timestamp_vn, topic, payload_hash)
    );
    """,
    "CREATE INDEX IF NOT EXISTS idx_stream_date_type ON intraday_stream_events (trading_date, event_type);",
    "CREATE INDEX IF NOT EXISTS idx_stream_sym_ts ON intraday_stream_events (symbol_or_index, timestamp_vn);",
    "CREATE INDEX IF NOT EXISTS idx_stream_ts ON intraday_stream_events (timestamp_vn);",
    """
    CREATE TABLE IF NOT EXISTS ingestion_runs (
        run_id             INTEGER PRIMARY KEY AUTOINCREMENT,
        started_at_vn      TEXT NOT NULL,
        finished_at_vn     TEXT NOT NULL,
        run_type           TEXT NOT NULL,
        data_source        TEXT NOT NULL,
        status             TEXT NOT NULL,
        records_received   INTEGER NOT NULL DEFAULT 0,
        records_valid      INTEGER NOT NULL DEFAULT 0,
        records_upserted   INTEGER NOT NULL DEFAULT 0,
        records_dropped    INTEGER NOT NULL DEFAULT 0,
        records_duplicated INTEGER NOT NULL DEFAULT 0,
        notes              TEXT
    );
    """,
    "CREATE INDEX IF NOT EXISTS idx_runs_started ON ingestion_runs (started_at_vn);",
)


# ==============================================================================
# 3. LỚP QUẢN LÝ CƠ SỞ DỮ LIỆU MARKETDATABASE
# ==============================================================================


class MarketDatabase:
    """
    Quản lý cơ sở dữ liệu SQLite (WAL mode) cho toàn bộ dữ liệu lịch sử
    và luồng thời gian thực của dự án Nhịp thị trường Việt Nam (HOSE).
    """

    def __init__(
        self,
        db_path: Optional[Path] = None,
        config: Optional[AppConfig] = None,
        timeout: float = 30.0,
        auto_init: bool = True,
    ) -> None:
        self._config: AppConfig = config or load_config()
        self._logger = setup_logging(logger_name="market_pulse.db", config=self._config)
        self._db_path: Path = Path(db_path or self._config.sqlite_db_path).resolve()
        self._timeout: float = float(timeout)
        self._tz_name: str = self._config.timeframe.timezone_name

        self._db_path.parent.mkdir(parents=True, exist_ok=True)
        if auto_init:
            self.init_schema()

    @property
    def db_path(self) -> Path:
        return self._db_path

    @contextmanager
    def connect(self) -> Iterator[sqlite3.Connection]:
        """
        Mở kết nối SQLite an toàn với WAL mode, foreign_keys=ON và timeout=30s.
        Tự động commit khi thành công và rollback khi có ngoại lệ.
        """
        conn = sqlite3.connect(
            str(self._db_path),
            timeout=self._timeout,
            detect_types=0,
        )
        conn.row_factory = sqlite3.Row
        try:
            conn.execute("PRAGMA journal_mode=WAL;")
            conn.execute("PRAGMA foreign_keys=ON;")
            conn.execute("PRAGMA synchronous=NORMAL;")
            conn.execute(f"PRAGMA busy_timeout={int(self._timeout * 1000)};")
            yield conn
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    def init_schema(self) -> None:
        """Khởi tạo toàn bộ 6 bảng và chỉ mục nếu chưa tồn tại."""
        with self.connect() as conn:
            for statement in SCHEMA_DDL:
                conn.execute(statement)

    # --------------------------------------------------------------------------
    # Các phương thức Upsert & Batch Insert
    # --------------------------------------------------------------------------

    def upsert_securities(self, rows: Sequence[Dict[str, Any]]) -> int:
        """Ghi hoặc cập nhật danh mục chứng khoán vào bảng `securities_master`."""
        if not rows:
            return 0

        sql = """
            INSERT INTO securities_master (
                symbol, exchange, stock_name, stock_en_name, icb_code, icb_name,
                cw_underlying, listed_share, is_common_stock, is_core_30,
                data_source, updated_at_vn
            ) VALUES (
                :symbol, :exchange, :stock_name, :stock_en_name, :icb_code, :icb_name,
                :cw_underlying, :listed_share, :is_common_stock, :is_core_30,
                :data_source, :updated_at_vn
            )
            ON CONFLICT(symbol) DO UPDATE SET
                exchange        = excluded.exchange,
                stock_name      = excluded.stock_name,
                stock_en_name   = excluded.stock_en_name,
                icb_code        = excluded.icb_code,
                icb_name        = excluded.icb_name,
                cw_underlying   = excluded.cw_underlying,
                listed_share    = excluded.listed_share,
                is_common_stock = excluded.is_common_stock,
                is_core_30      = excluded.is_core_30,
                data_source     = excluded.data_source,
                updated_at_vn   = excluded.updated_at_vn;
        """
        payload = [
            {col: row.get(col) for col in SECURITIES_MASTER_COLUMNS}
            for row in rows
        ]
        with self.connect() as conn:
            conn.executemany(sql, payload)
        return len(payload)

    def upsert_index_daily(self, rows: Sequence[Dict[str, Any]]) -> int:
        """Ghi hoặc cập nhật dữ liệu chỉ số ngày vào bảng `index_daily`."""
        if not rows:
            return 0

        cols_sql = ", ".join(INDEX_CANONICAL_COLUMNS)
        placeholders_sql = ", ".join(f":{col}" for col in INDEX_CANONICAL_COLUMNS)
        update_cols = [
            col
            for col in INDEX_CANONICAL_COLUMNS
            if col not in {"index_code", "trading_date", "data_source"}
        ]
        update_sql = ", ".join(f"{col} = excluded.{col}" for col in update_cols)

        sql = f"""
            INSERT INTO index_daily ({cols_sql})
            VALUES ({placeholders_sql})
            ON CONFLICT(index_code, trading_date, data_source) DO UPDATE SET
                {update_sql};
        """
        payload = [
            {col: row.get(col) for col in INDEX_CANONICAL_COLUMNS}
            for row in rows
        ]
        with self.connect() as conn:
            conn.executemany(sql, payload)
        return len(payload)

    def upsert_stock_daily(self, rows: Sequence[Dict[str, Any]]) -> int:
        """Ghi hoặc cập nhật dữ liệu cổ phiếu ngày vào bảng `stock_daily`."""
        if not rows:
            return 0

        cols_sql = ", ".join(STOCK_CANONICAL_COLUMNS)
        placeholders_sql = ", ".join(f":{col}" for col in STOCK_CANONICAL_COLUMNS)
        update_cols = [
            col
            for col in STOCK_CANONICAL_COLUMNS
            if col not in {"symbol", "trading_date", "data_source"}
        ]
        update_sql = ", ".join(f"{col} = excluded.{col}" for col in update_cols)

        sql = f"""
            INSERT INTO stock_daily ({cols_sql})
            VALUES ({placeholders_sql})
            ON CONFLICT(symbol, trading_date, data_source) DO UPDATE SET
                {update_sql};
        """
        payload = [
            {col: row.get(col) for col in STOCK_CANONICAL_COLUMNS}
            for row in rows
        ]
        with self.connect() as conn:
            conn.executemany(sql, payload)
        return len(payload)

    def upsert_foreign_flow_daily(self, rows: Sequence[Dict[str, Any]]) -> int:
        """Ghi hoặc cập nhật dữ liệu dòng tiền & khối ngoại vào bảng `foreign_flow_daily`."""
        if not rows:
            return 0

        cols_sql = ", ".join(FOREIGN_FLOW_CANONICAL_COLUMNS)
        placeholders_sql = ", ".join(f":{col}" for col in FOREIGN_FLOW_CANONICAL_COLUMNS)
        update_cols = [
            col
            for col in FOREIGN_FLOW_CANONICAL_COLUMNS
            if col not in {"symbol", "trading_date", "data_source"}
        ]
        update_sql = ", ".join(f"{col} = excluded.{col}" for col in update_cols)

        sql = f"""
            INSERT INTO foreign_flow_daily ({cols_sql})
            VALUES ({placeholders_sql})
            ON CONFLICT(symbol, trading_date, data_source) DO UPDATE SET
                {update_sql};
        """
        payload = [
            {col: row.get(col) for col in FOREIGN_FLOW_CANONICAL_COLUMNS}
            for row in rows
        ]
        with self.connect() as conn:
            conn.executemany(sql, payload)
        return len(payload)

    def insert_stream_events_batch(
        self, rows: Sequence[Dict[str, Any]]
    ) -> Tuple[int, int]:
        """
        Ghi hàng loạt sự kiện WebSocket vào `intraday_stream_events`.
        Sử dụng `INSERT OR IGNORE` kết hợp khóa duy nhất `(trading_date, timestamp_vn,
        topic, payload_hash)` để bỏ qua thông điệp lặp y hệt trong cùng 1 giây nhưng
        vẫn giữ mọi thay đổi sổ lệnh/khớp lệnh.

        Trả về `(inserted_count, duplicated_ignored_count)`.
        """
        if not rows:
            return 0, 0

        cols_sql = ", ".join(STREAM_EVENT_COLUMNS)
        placeholders_sql = ", ".join(f":{col}" for col in STREAM_EVENT_COLUMNS)
        sql = f"""
            INSERT OR IGNORE INTO intraday_stream_events ({cols_sql})
            VALUES ({placeholders_sql});
        """
        payload = [
            {col: row.get(col) for col in STREAM_EVENT_COLUMNS}
            for row in rows
        ]
        with self.connect() as conn:
            before = conn.total_changes
            conn.executemany(sql, payload)
            inserted = conn.total_changes - before

        duplicated = max(0, len(payload) - inserted)
        return inserted, duplicated

    def log_ingestion_run(
        self,
        run_type: str,
        data_source: str,
        status: str,
        started_at_vn: str,
        finished_at_vn: Optional[str] = None,
        records_received: int = 0,
        records_valid: int = 0,
        records_upserted: int = 0,
        records_dropped: int = 0,
        records_duplicated: int = 0,
        notes: str = "",
    ) -> int:
        """Ghi nhật ký kiểm soát chất lượng từng đợt nạp vào bảng `ingestion_runs`."""
        finish_ts = finished_at_vn or format_timestamp_vn(
            now_vn(self._tz_name), tz_name=self._tz_name
        )
        sql = """
            INSERT INTO ingestion_runs (
                started_at_vn, finished_at_vn, run_type, data_source, status,
                records_received, records_valid, records_upserted,
                records_dropped, records_duplicated, notes
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
        """
        with self.connect() as conn:
            cursor = conn.execute(
                sql,
                (
                    started_at_vn,
                    finish_ts,
                    run_type,
                    data_source,
                    status,
                    int(records_received),
                    int(records_valid),
                    int(records_upserted),
                    int(records_dropped),
                    int(records_duplicated),
                    notes,
                ),
            )
            return int(cursor.lastrowid or 0)

    # --------------------------------------------------------------------------
    # Truy vấn kiểm tra trạng thái nạp (Resumable) & Thống kê tổng quan
    # --------------------------------------------------------------------------

    def get_existing_dates(
        self,
        table_name: str,
        key_column: Optional[str] = None,
        key_value: Optional[str] = None,
        data_source: Optional[str] = None,
    ) -> Set[str]:
        """Trả về tập các ngày giao dịch (`YYYY-MM-DD`) đã lưu trong bảng chỉ định."""
        if table_name not in ALLOWED_DATE_TABLES:
            raise ValueError(f"Tên bảng không hợp lệ: {table_name!r}")

        clauses: List[str] = []
        params: List[Any] = []

        if key_column is not None and key_value is not None:
            if key_column not in ALLOWED_KEY_COLUMNS:
                raise ValueError(f"Tên cột khóa không hợp lệ: {key_column!r}")
            clauses.append(f"{key_column} = ?")
            params.append(key_value)

        if data_source is not None:
            clauses.append("data_source = ?")
            params.append(data_source)

        where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        sql = f"SELECT DISTINCT trading_date FROM {table_name} {where_sql};"

        with self.connect() as conn:
            rows = conn.execute(sql, params).fetchall()
        return {str(row["trading_date"]) for row in rows if row["trading_date"]}

    def get_latest_date(
        self,
        table_name: str,
        key_column: Optional[str] = None,
        key_value: Optional[str] = None,
        data_source: Optional[str] = None,
    ) -> Optional[str]:
        """Trả về ngày giao dịch gần nhất (`YYYY-MM-DD`) hiện có trong bảng."""
        dates = self.get_existing_dates(
            table_name=table_name,
            key_column=key_column,
            key_value=key_value,
            data_source=data_source,
        )
        return max(dates) if dates else None

    def get_common_hose_symbols(self, core_30_only: bool = False) -> List[str]:
        """Lấy danh sách cổ phiếu thường sàn HOSE đã phân loại trong `securities_master`."""
        if core_30_only:
            sql = """
                SELECT symbol FROM securities_master
                WHERE exchange = 'HOSE' AND is_common_stock = 1 AND is_core_30 = 1
                ORDER BY symbol ASC;
            """
        else:
            sql = """
                SELECT symbol FROM securities_master
                WHERE exchange = 'HOSE' AND is_common_stock = 1
                ORDER BY symbol ASC;
            """
        with self.connect() as conn:
            rows = conn.execute(sql).fetchall()
        return [str(row["symbol"]) for row in rows]

    def query_dataframe(
        self, sql: str, params: Sequence[Any] = ()
    ) -> pd.DataFrame:
        """Thực thi câu lệnh SELECT chỉ đọc và trả về Pandas DataFrame."""
        normalized = sql.strip().upper()
        if not normalized.startswith("SELECT"):
            raise ValueError("`query_dataframe` chỉ cho phép câu lệnh SELECT chỉ đọc.")
        with self.connect() as conn:
            return pd.read_sql_query(sql, conn, params=list(params))

    def get_database_summary(self) -> Dict[str, Any]:
        """
        Tổng hợp trạng thái hiện tại của toàn bộ 6 bảng SQLite:
        số dòng, khoảng ngày min/max, số phiên giao dịch đã lưu và các lần nạp gần nhất.
        """
        db_size_mb = (
            round(self._db_path.stat().st_size / (1024.0 * 1024.0), 3)
            if self._db_path.exists()
            else 0.0
        )

        with self.connect() as conn:
            sec_row = conn.execute(
                """
                SELECT
                    COUNT(*) AS total_rows,
                    SUM(CASE WHEN is_common_stock = 1 THEN 1 ELSE 0 END) AS common_stocks,
                    SUM(CASE WHEN is_core_30 = 1 THEN 1 ELSE 0 END) AS core_30_stocks,
                    MAX(updated_at_vn) AS last_updated_vn
                FROM securities_master;
                """
            ).fetchone()

            idx_row = conn.execute(
                """
                SELECT
                    COUNT(*) AS total_rows,
                    COUNT(DISTINCT trading_date) AS sessions_count,
                    MIN(trading_date) AS min_date,
                    MAX(trading_date) AS max_date,
                    SUM(CASE WHEN advancers_count IS NOT NULL THEN 1 ELSE 0 END) AS rows_with_breadth
                FROM index_daily;
                """
            ).fetchone()

            stk_row = conn.execute(
                """
                SELECT
                    COUNT(*) AS total_rows,
                    COUNT(DISTINCT symbol) AS distinct_symbols,
                    COUNT(DISTINCT trading_date) AS sessions_count,
                    MIN(trading_date) AS min_date,
                    MAX(trading_date) AS max_date
                FROM stock_daily;
                """
            ).fetchone()

            ff_row = conn.execute(
                """
                SELECT
                    COUNT(*) AS total_rows,
                    COUNT(DISTINCT symbol) AS distinct_symbols,
                    COUNT(DISTINCT trading_date) AS sessions_count,
                    MIN(trading_date) AS min_date,
                    MAX(trading_date) AS max_date
                FROM foreign_flow_daily;
                """
            ).fetchone()

            stream_row = conn.execute(
                """
                SELECT
                    COUNT(*) AS total_rows,
                    COUNT(DISTINCT trading_date) AS sessions_count,
                    MIN(trading_date) AS min_date,
                    MAX(trading_date) AS max_date,
                    MIN(timestamp_vn) AS min_ts_vn,
                    MAX(timestamp_vn) AS max_ts_vn
                FROM intraday_stream_events;
                """
            ).fetchone()

            stream_by_type_rows = conn.execute(
                """
                SELECT event_type, COUNT(*) AS cnt
                FROM intraday_stream_events
                GROUP BY event_type
                ORDER BY cnt DESC;
                """
            ).fetchall()

            runs_count_row = conn.execute(
                "SELECT COUNT(*) AS total_runs FROM ingestion_runs;"
            ).fetchone()

            recent_runs_rows = conn.execute(
                """
                SELECT
                    run_id, started_at_vn, finished_at_vn, run_type, data_source,
                    status, records_received, records_valid, records_upserted,
                    records_dropped, records_duplicated, notes
                FROM ingestion_runs
                ORDER BY run_id DESC
                LIMIT 10;
                """
            ).fetchall()

            sources_rows = conn.execute(
                """
                SELECT DISTINCT data_source FROM (
                    SELECT data_source FROM index_daily
                    UNION
                    SELECT data_source FROM stock_daily
                    UNION
                    SELECT data_source FROM intraday_stream_events
                );
                """
            ).fetchall()

        return {
            "checked_at_vn": format_timestamp_vn(
                now_vn(self._tz_name), tz_name=self._tz_name
            ),
            "db_path": str(self._db_path),
            "db_size_mb": db_size_mb,
            "data_sources_present": [str(r["data_source"]) for r in sources_rows],
            "tables": {
                "securities_master": {
                    "rows": int(sec_row["total_rows"] or 0),
                    "common_stocks": int(sec_row["common_stocks"] or 0),
                    "core_30_stocks": int(sec_row["core_30_stocks"] or 0),
                    "last_updated_vn": sec_row["last_updated_vn"],
                },
                "index_daily": {
                    "rows": int(idx_row["total_rows"] or 0),
                    "sessions": int(idx_row["sessions_count"] or 0),
                    "min_date": idx_row["min_date"],
                    "max_date": idx_row["max_date"],
                    "rows_with_breadth": int(idx_row["rows_with_breadth"] or 0),
                },
                "stock_daily": {
                    "rows": int(stk_row["total_rows"] or 0),
                    "distinct_symbols": int(stk_row["distinct_symbols"] or 0),
                    "sessions": int(stk_row["sessions_count"] or 0),
                    "min_date": stk_row["min_date"],
                    "max_date": stk_row["max_date"],
                },
                "foreign_flow_daily": {
                    "rows": int(ff_row["total_rows"] or 0),
                    "distinct_symbols": int(ff_row["distinct_symbols"] or 0),
                    "sessions": int(ff_row["sessions_count"] or 0),
                    "min_date": ff_row["min_date"],
                    "max_date": ff_row["max_date"],
                },
                "intraday_stream_events": {
                    "rows": int(stream_row["total_rows"] or 0),
                    "sessions": int(stream_row["sessions_count"] or 0),
                    "min_date": stream_row["min_date"],
                    "max_date": stream_row["max_date"],
                    "min_timestamp_vn": stream_row["min_ts_vn"],
                    "max_timestamp_vn": stream_row["max_ts_vn"],
                    "by_event_type": {
                        str(r["event_type"]): int(r["cnt"]) for r in stream_by_type_rows
                    },
                },
                "ingestion_runs": {
                    "rows": int(runs_count_row["total_runs"] or 0),
                },
            },
            "recent_runs": [dict(r) for r in recent_runs_rows],
        }