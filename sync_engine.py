"""数据库同步引擎 — SQLite → MySQL 实时同步

核心机制：
  1. 为每个需要同步的 SQLite 表创建触发器（INSERT/UPDATE/DELETE）
  2. 触发器将变更记录写入 _sync_queue 表
  3. 后台任务读取队列推送到 MySQL
  4. 断线时积压在队列，恢复后按序补推
  5. 冲突时本地优先覆盖 MySQL（INSERT ... ON DUPLICATE KEY UPDATE）
"""

import asyncio
import json
import os
import sqlite3
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Optional

# 顶层导入 pymysql：AstrBot 加载插件时若依赖缺失会触发自动安装
# （依赖恢复机制以"模块导入失败"为信号，延迟导入会绕过该机制）
import pymysql

from astrbot.api import logger

# ============================================================
# 配置区
# ============================================================

# 需要同步的数据库文件（相对于 data 目录）
# 格式：{ 相对路径: { "prefix": MySQL 表名前缀 } }
SYNC_DATABASES: dict[str, dict] = {
    "data_v4.db": {"prefix": "d4"},
    "plugin_data/astrbot_plugin_cost_control/supplement.db": {"prefix": "cc"},
    "plugin_data/astrbot_plugin_gamepush/gamepush.sqlite3": {"prefix": "gp"},
    "plugin_data/astrbot_plugin_angel_memory/pmemory/store.sqlite3": {"prefix": "am"},
    "plugin_data/astrbot_plugin_angel_heart/caption_cache.db": {"prefix": "ah"},
    "plugin_data/astrbot_plugin_angel_memory/memory_center/index/simple_memory.db": {"prefix": "sm"},
    "knowledge_base/kb.db": {"prefix": "kb"},
}

# 要排除的表（向量库等）
EXCLUDE_TABLES: set[str] = {
    "sqlite_sequence",
    "sqlite_master",
    "_sync_queue",
}

# 队列积压上限
QUEUE_MAX = 10000

# 全量同步每批行数
FULL_SYNC_BATCH = 1000

# 同步轮询间隔（秒）
SYNC_INTERVAL = 1.0

# 批量推送条数
PUSH_BATCH = 200

# 全量同步批量 upsert 行数（多行 VALUES 一次往返）
UPSERT_BATCH = 100

# 单个变更事件的最大重试次数，超过后放弃并标记同步（防止坏数据无限重试）
MAX_EVENT_RETRY = 3

# SQLite busy timeout（秒）：本地库由主程序与多个插件共用写，
# 默认只等 5 秒，写入繁忙时会报 "database is locked"
SQLITE_BUSY_TIMEOUT = 30.0


def _sqlite_connect(db_path: str, readonly: bool = False) -> sqlite3.Connection:
    """创建 SQLite 连接并设置 busy_timeout（等锁而不是立刻失败）"""
    if readonly:
        conn = sqlite3.connect(
            f"file:{db_path}?mode=ro", uri=True, timeout=SQLITE_BUSY_TIMEOUT
        )
    else:
        conn = sqlite3.connect(db_path, timeout=SQLITE_BUSY_TIMEOUT)
    conn.execute(f"PRAGMA busy_timeout = {int(SQLITE_BUSY_TIMEOUT * 1000)}")
    return conn

# ============================================================
# 数据结构
# ============================================================


class SyncTask:
    """一条待同步的变更"""

    def __init__(
        self,
        db_path: str,
        table: str,
        mysql_table: str,
        row_id: Any,
        op: str,  # INSERT / UPDATE / DELETE
        timestamp: float = 0,
    ):
        self.db_path = db_path
        self.table = table
        self.mysql_table = mysql_table
        self.row_id = row_id
        self.op = op
        self.timestamp = timestamp or time.time()


@dataclass
class SyncStatus:
    """同步状态"""

    is_running: bool = False
    mysql_connected: bool = False
    last_sync_time: float = 0
    last_error: str = ""
    queue_length: int = 0
    total_pushed: int = 0
    total_failed: int = 0
    initial_sync_done: bool = False
    monitored_tables: int = 0
    monitored_dbs: int = 0

    def to_dict(self) -> dict:
        return {
            "is_running": self.is_running,
            "mysql_connected": self.mysql_connected,
            "last_sync_time": self.last_sync_time,
            "last_error": self.last_error,
            "queue_length": self.queue_length,
            "total_pushed": self.total_pushed,
            "total_failed": self.total_failed,
            "initial_sync_done": self.initial_sync_done,
            "monitored_tables": self.monitored_tables,
            "monitored_dbs": self.monitored_dbs,
        }


# ============================================================
# MySQL 写入器
# ============================================================


class MySQLWriter:
    """负责 MySQL 连接和数据写入"""

    def __init__(
        self,
        host: str,
        port: int,
        user: str,
        password: str,
        database: str,
    ):
        self.host = host
        self.port = port
        self.user = user
        self.password = password
        self.database = database
        self._conn = None
        # pymysql 连接不是线程安全的：所有连接操作（含 ping/connect）都必须在锁内，
        # 否则 ping 与正在执行的查询并发会打乱包序号，pymysql 会强制关闭连接
        self._lock = threading.RLock()

    def connect(self, log_failure: bool = True) -> bool:
        """建立连接（log_failure=False 时静默失败，用于高频重试路径）"""
        with self._lock:
            old = self._conn
            self._conn = None
            if old is not None:
                try:
                    old.close()
                except Exception:
                    pass
            try:
                self._conn = pymysql.connect(
                    host=self.host,
                    port=self.port,
                    user=self.user,
                    password=self.password,
                    database=self.database,
                    charset="utf8mb4",
                    autocommit=False,
                    connect_timeout=10,
                    read_timeout=30,
                    write_timeout=30,
                )
                logger.info(f"MySQL 已连接: {self.host}:{self.port}/{self.database}")
                return True
            except Exception as e:
                if log_failure:
                    logger.error(f"MySQL 连接失败: {e}")
                self._conn = None
                return False

    def disconnect(self):
        with self._lock:
            if self._conn:
                try:
                    self._conn.close()
                except Exception:
                    pass
                self._conn = None

    @property
    def is_connected(self) -> bool:
        with self._lock:
            if self._conn is None:
                return False
            try:
                self._conn.ping(reconnect=False)
                return True
            except Exception:
                return False

    def ensure_connection(self, log_failure: bool = True) -> bool:
        with self._lock:
            if self.is_connected:
                return True
            return self.connect(log_failure=log_failure)

    def _escape_identifier(self, name: str) -> str:
        """转义 MySQL 标识符"""
        return f"`{name.replace('`', '``')}`"

    def _sqlite_type_to_mysql(self, col_type: str) -> str:
        """SQLite 类型映射到 MySQL"""
        t = (col_type or "TEXT").upper()
        if "INT" in t:
            return "BIGINT"
        if "REAL" in t or "FLOA" in t or "DOUB" in t:
            return "DOUBLE"
        if "BOOL" in t:
            return "TINYINT(1)"
        if "DATETIME" in t or "TIMESTAMP" in t:
            return "DATETIME(6)"
        if "BLOB" in t:
            return "LONGBLOB"
        if "CHAR" in t or "CLOB" in t or "TEXT" in t or t == "":
            return "LONGTEXT"
        return "LONGTEXT"

    def _id_mysql_type(self, col_type: str) -> str:
        """id 主键列的类型映射（id 可能是整数、字符串或浮点，需与 SQLite 实际类型匹配）"""
        t = (col_type or "").upper()
        if "INT" in t:
            return "BIGINT"
        if "REAL" in t or "FLOA" in t or "DOUB" in t:
            return "DOUBLE"
        # TEXT/CHAR/BLOB 等：MySQL 主键不能用 TEXT，用 VARCHAR（utf8mb4 索引上限 191）
        return "VARCHAR(191)"

    def ensure_table(
        self,
        mysql_table: str,
        sqlite_columns: list[tuple[str, str, bool, Any]],
        pk_cols: list[str] | None = None,
    ):
        """确保 MySQL 端表存在且结构正确（主键不符或旧表 schema 有问题自动重建）。

        主键策略与行标识一致：id 列 > SQLite 真实主键 > _sync_rowid 兜底列。
        """
        with self._lock:
            cur = self._conn.cursor()
            col_names = [c[0] for c in sqlite_columns]
            has_id = "id" in col_names
            pk_cols = list(pk_cols or [])
            use_rowid = not has_id and not pk_cols
            if has_id:
                key_cols = ["id"]
            elif pk_cols:
                key_cols = pk_cols
            else:
                key_cols = ["_sync_rowid"]

            id_sqlite_type = ""
            for name, col_type, _notnull, _default in sqlite_columns:
                if name == "id":
                    id_sqlite_type = col_type or ""

            # 构建建表 SQL（主键列强制 NOT NULL 并用主键安全类型）
            cols_sql = []
            for name, col_type, notnull, default in sqlite_columns:
                mysql_type = self._sqlite_type_to_mysql(col_type)
                if name in key_cols:
                    mysql_type = self._id_mysql_type(col_type)
                    notnull = True
                null_sql = "NOT NULL" if notnull else "NULL"
                cols_sql.append(
                    f"{self._escape_identifier(name)} {mysql_type} {null_sql}"
                )
            if use_rowid:
                cols_sql.append("`_sync_rowid` BIGINT NOT NULL")
            pk_list = ", ".join(self._escape_identifier(c) for c in key_cols)
            pk_sql = f", PRIMARY KEY ({pk_list})"
            sql = (
                f"CREATE TABLE IF NOT EXISTS {self._escape_identifier(mysql_table)} "
                f"({', '.join(cols_sql)}{pk_sql}) "
                f"ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci"
            )

            # 检查表是否存在
            cur.execute(
                "SELECT COUNT(*) FROM information_schema.tables "
                "WHERE table_schema = %s AND table_name = %s",
                (self.database, mysql_table),
            )
            exists = cur.fetchone()[0] > 0

            if exists:
                need_rebuild = False
                # 主键必须与行标识策略一致（含无主键旧表迁移到 _sync_rowid）
                cur.execute(
                    "SELECT column_name FROM information_schema.key_column_usage "
                    "WHERE table_schema = %s AND table_name = %s "
                    "AND constraint_name = 'PRIMARY' ORDER BY ordinal_position",
                    (self.database, mysql_table),
                )
                actual_pk = [r[0] for r in cur.fetchall()]
                if sorted(actual_pk) != sorted(key_cols):
                    need_rebuild = True

                # id 列类型必须与 SQLite 实际类型匹配
                if not need_rebuild and has_id:
                    cur.execute(
                        "SELECT column_type, is_nullable FROM information_schema.columns "
                        "WHERE table_schema = %s AND table_name = %s AND column_name = 'id'",
                        (self.database, mysql_table),
                    )
                    row = cur.fetchone()
                    expected = self._id_mysql_type(id_sqlite_type)
                    actual = (row[0].split("(")[0].strip().upper() if row else "")
                    expected_base = expected.split("(")[0].strip().upper()
                    if row and (actual != expected_base or row[1] == 'YES'):
                        need_rebuild = True

                if need_rebuild:
                    # schema 不对，删掉重建（本地优先，全量会重新灌入）
                    cur.execute(f"DROP TABLE {self._escape_identifier(mysql_table)}")
                    self._conn.commit()
                    exists = False
                    logger.info(f"MySQL 重建表(修复schema): {mysql_table}")

            if not exists:
                cur.execute(sql)
                self._conn.commit()
                logger.info(f"MySQL 建表: {mysql_table}")
            else:
                # 补缺失的列
                cur.execute(
                    "SELECT column_name FROM information_schema.columns "
                    "WHERE table_schema = %s AND table_name = %s",
                    (self.database, mysql_table),
                )
                existing_cols = {r[0] for r in cur.fetchall()}
                for name, col_type, notnull, default in sqlite_columns:
                    if name not in existing_cols:
                        mysql_type = self._sqlite_type_to_mysql(col_type)
                        null_sql = "NOT NULL" if notnull else "NULL"
                        cur.execute(
                            f"ALTER TABLE {self._escape_identifier(mysql_table)} "
                            f"ADD COLUMN {self._escape_identifier(name)} {mysql_type} {null_sql}"
                        )
                        logger.info(f"MySQL 补列: {mysql_table}.{name}")
                self._conn.commit()

    def upsert_row(self, mysql_table: str, columns: list[str], values: list[Any]):
        """写入或更新一行（本地优先覆盖）"""
        with self._lock:
            cur = self._conn.cursor()
            cols_sql = ", ".join(self._escape_identifier(c) for c in columns)
            vals_sql = ", ".join(["%s"] * len(values))
            updates = ", ".join(
                f"{self._escape_identifier(c)}=VALUES({self._escape_identifier(c)})"
                for c in columns
            )
            sql = (
                f"INSERT INTO {self._escape_identifier(mysql_table)} ({cols_sql}) "
                f"VALUES ({vals_sql}) "
                f"ON DUPLICATE KEY UPDATE {updates}"
            )
            cur.execute(sql, values)

    def upsert_rows(self, mysql_table: str, columns: list[str], rows: list[list[Any]]):
        """批量写入或更新多行（本地优先覆盖，多行 VALUES 单次往返）"""
        if not rows:
            return
        with self._lock:
            cur = self._conn.cursor()
            cols_sql = ", ".join(self._escape_identifier(c) for c in columns)
            one_row = "(" + ", ".join(["%s"] * len(columns)) + ")"
            values_sql = ", ".join([one_row] * len(rows))
            updates = ", ".join(
                f"{self._escape_identifier(c)}=VALUES({self._escape_identifier(c)})"
                for c in columns
            )
            sql = (
                f"INSERT INTO {self._escape_identifier(mysql_table)} ({cols_sql}) "
                f"VALUES {values_sql} "
                f"ON DUPLICATE KEY UPDATE {updates}"
            )
            flat_values = [v for row in rows for v in row]
            cur.execute(sql, flat_values)

    def delete_row(self, mysql_table: str, where_sql: str, id_val: Any):
        """按行标识删除一行（where_sql 为匹配条件，如 `id` = %s）"""
        with self._lock:
            cur = self._conn.cursor()
            cur.execute(
                f"DELETE FROM {self._escape_identifier(mysql_table)} "
                f"WHERE {where_sql}",
                (id_val,),
            )

    def commit(self):
        with self._lock:
            if self._conn:
                self._conn.commit()

    def rollback(self):
        with self._lock:
            if self._conn:
                self._conn.rollback()


# ============================================================
# 同步引擎
# ============================================================


class SyncEngine:
    """核心同步引擎"""

    def __init__(
        self,
        data_dir: str,
        mysql_config: dict[str, Any],
    ):
        self.data_dir = data_dir
        self.status = SyncStatus()
        self._queue: asyncio.Queue = asyncio.Queue(maxsize=QUEUE_MAX * 2)
        self._running = False
        self._sync_task: Optional[asyncio.Task] = None
        self._db_table_cache: dict[str, list[tuple]] = {}  # db_path -> table info
        self._db_table_names: dict[str, list[str]] = {}  # db_path -> table names
        self._db_table_pk: dict[str, dict[str, list[str]]] = {}  # db_path -> table -> 主键列(有序)
        self._event_fail_counts: dict[int, int] = {}  # queue_id -> 连续失败次数
        # 全量/单库同步与增量同步循环互斥：它们共用同一个 pymysql 连接，
        # 并发执行会打乱协议状态（曾导致 InterfaceError(0, '')）
        self._op_lock = asyncio.Lock()

        # MySQL writer
        self.writer = MySQLWriter(**mysql_config)

        # 已安装触发器的表
        self._triggered_tables: set[str] = set()

    # ----------------------------------------------------------
    # 初始化
    # ----------------------------------------------------------

    def _pk_cols_of(self, rel_path: str, table: str) -> list[str]:
        """获取表的真实主键列（有序）"""
        return self._db_table_pk.get(rel_path, {}).get(table, [])

    def _row_key_sqlite_expr(self, table: str, rel_path: str, alias: str) -> str:
        """SQLite 侧行标识表达式（alias 为 NEW / OLD）。

        三级策略：id 列 > 真实主键（多列拼接）> rowid 兜底。
        注意：WITHOUT ROWID 表没有 rowid，必须用真实主键，否则触发器报
        "no such column: OLD.rowid" 并破坏原插件业务。
        """
        cols = self._db_table_cache.get(rel_path, {}).get(table, [])
        col_names = [c[0] for c in cols]
        pk_cols = self._pk_cols_of(rel_path, table)
        if "id" in col_names:
            return f'CAST({alias}."id" AS TEXT)'
        if pk_cols:
            parts = [f'CAST({alias}."{c}" AS TEXT)' for c in pk_cols]
            return " || '|' || ".join(parts)
        return f"CAST({alias}.rowid AS TEXT)"

    def _mysql_key_where(self, table: str, rel_path: str) -> str:
        """MySQL 侧行标识匹配条件（接受单个 %s 参数，与触发器标识表达式对应）"""
        cols = self._db_table_cache.get(rel_path, {}).get(table, [])
        col_names = [c[0] for c in cols]
        pk_cols = self._pk_cols_of(rel_path, table)
        if "id" in col_names:
            return "`id` = %s"
        if len(pk_cols) == 1:
            return f"`{pk_cols[0]}` = %s"
        if pk_cols:
            inner = ", ".join(f"CAST(`{c}` AS CHAR)" for c in pk_cols)
            return f"CONCAT_WS('|', {inner}) = %s"
        return "`_sync_rowid` = %s"

    def _uses_rowid_key(self, rel_path: str, table: str) -> bool:
        """无 id 列且无真实主键的表：用 rowid 标识，MySQL 端落 _sync_rowid 列"""
        cols = self._db_table_cache.get(rel_path, {}).get(table, [])
        return "id" not in [c[0] for c in cols] and not self._pk_cols_of(rel_path, table)

    def discover_tables(self):
        """扫描所有需要同步的数据库和表"""
        total_tables = 0
        total_dbs = 0

        for rel_path, cfg in SYNC_DATABASES.items():
            db_path = os.path.join(self.data_dir, rel_path)
            if not os.path.exists(db_path):
                logger.warning(f"数据库不存在，跳过: {rel_path}")
                continue

            try:
                conn = _sqlite_connect(db_path, readonly=True)
                cur = conn.cursor()
                cur.execute(
                    "SELECT name FROM sqlite_master WHERE type='table' "
                    "AND name NOT LIKE 'sqlite_%'"
                )
                tables = [
                    r[0]
                    for r in cur.fetchall()
                    if r[0] not in EXCLUDE_TABLES
                ]

                self._db_table_names[rel_path] = tables
                self._db_table_cache[rel_path] = {}

                for table in tables:
                    cur.execute(f'PRAGMA table_info("{table}")')
                    raw_cols = cur.fetchall()
                    # PRAGMA table_info: (cid, name, type, notnull, dflt_value, pk)
                    # 转换为 (name, type, notnull, default) 4元组
                    cols = [
                        (r[1], r[2], bool(r[3]), r[4])
                        for r in raw_cols
                    ]
                    self._db_table_cache[rel_path][table] = cols
                    # 收集真实主键列（pk 序号 > 0，按序号排序；WITHOUT ROWID 表必需）
                    self._db_table_pk.setdefault(rel_path, {})[table] = [
                        r[1] for r in sorted(raw_cols, key=lambda r: r[5]) if r[5] > 0
                    ]
                    total_tables += 1

                conn.close()
                total_dbs += 1

            except Exception as e:
                logger.error(f"扫描数据库失败 {rel_path}: {e}")

        self.status.monitored_tables = total_tables
        self.status.monitored_dbs = total_dbs
        logger.info(f"发现 {total_dbs} 个数据库, {total_tables} 张表需要同步")

    # ----------------------------------------------------------
    # 触发器安装
    # ----------------------------------------------------------

    def install_triggers(self):
        """为每个表安装 SQLite 触发器"""
        triggered = 0

        for rel_path, tables in self._db_table_names.items():
            db_path = os.path.join(self.data_dir, rel_path)
            prefix = SYNC_DATABASES[rel_path]["prefix"]

            try:
                conn = _sqlite_connect(db_path)
                conn.execute("PRAGMA journal_mode=WAL")
                cur = conn.cursor()

                # 确保 _sync_queue 表存在
                cur.execute(
                    """
                    CREATE TABLE IF NOT EXISTS _sync_queue (
                        id INTEGER PRIMARY KEY AUTOINCREMENT,
                        tbl TEXT NOT NULL,
                        mysql_tbl TEXT NOT NULL,
                        row_id TEXT NOT NULL,
                        op TEXT NOT NULL,
                        ts REAL NOT NULL,
                        synced INTEGER DEFAULT 0
                    )
                    """
                )
                cur.execute(
                    "CREATE INDEX IF NOT EXISTS idx_sync_queue_unsynced "
                    "ON _sync_queue(synced, id)"
                )
                conn.commit()

                for table in tables:
                    mysql_table = f"{prefix}_{table}"
                    # 行标识：id 列 > 真实主键 > rowid（WITHOUT ROWID 表无 rowid，必须用主键）
                    id_expr = self._row_key_sqlite_expr(table, rel_path, "NEW")
                    id_expr_old = self._row_key_sqlite_expr(table, rel_path, "OLD")

                    # INSERT 触发器
                    trigger_key = f"{rel_path}::{table}"
                    if trigger_key in self._triggered_tables:
                        continue

                    cur.execute(
                        f'DROP TRIGGER IF EXISTS "_sync_ins_{table}"'
                    )
                    cur.execute(
                        f"""
                        CREATE TRIGGER "_sync_ins_{table}"
                        AFTER INSERT ON "{table}"
                        BEGIN
                            INSERT INTO _sync_queue (tbl, mysql_tbl, row_id, op, ts)
                            VALUES ('{table}', '{mysql_table}', {id_expr}, 'INSERT', strftime('%s','now'));
                        END
                        """
                    )

                    # UPDATE 触发器
                    cur.execute(
                        f'DROP TRIGGER IF EXISTS "_sync_upd_{table}"'
                    )
                    cur.execute(
                        f"""
                        CREATE TRIGGER "_sync_upd_{table}"
                        AFTER UPDATE ON "{table}"
                        BEGIN
                            INSERT INTO _sync_queue (tbl, mysql_tbl, row_id, op, ts)
                            VALUES ('{table}', '{mysql_table}', {id_expr}, 'UPDATE', strftime('%s','now'));
                        END
                        """
                    )

                    # DELETE 触发器
                    cur.execute(
                        f'DROP TRIGGER IF EXISTS "_sync_del_{table}"'
                    )
                    cur.execute(
                        f"""
                        CREATE TRIGGER "_sync_del_{table}"
                        AFTER DELETE ON "{table}"
                        BEGIN
                            INSERT INTO _sync_queue (tbl, mysql_tbl, row_id, op, ts)
                            VALUES ('{table}', '{mysql_table}', {id_expr_old}, 'DELETE', strftime('%s','now'));
                        END
                        """
                    )

                    self._triggered_tables.add(trigger_key)
                    triggered += 1

                conn.commit()
                conn.close()

            except Exception as e:
                logger.error(f"安装触发器失败 {rel_path}: {e}")

        logger.info(f"已安装 {triggered} 个触发器")

    # ----------------------------------------------------------
    # 初始全量同步
    # ----------------------------------------------------------

    async def full_sync(self):
        """初始全量同步：把所有已有数据推到 MySQL"""
        # 与增量同步循环/单库同步互斥：共用同一个 pymysql 连接，
        # 并发操作会破坏包序号状态（pymysql 会强制关闭连接 → InterfaceError(0, '')）
        async with self._op_lock:
            logger.info("开始初始全量同步...")
            if not await asyncio.to_thread(
                self.writer.ensure_connection, log_failure=True
            ):
                self.status.mysql_connected = False
                self.status.last_error = "MySQL 连接失败"
                logger.error("全量同步失败：MySQL 未连接")
                return
            self.status.mysql_connected = True
            total_rows = 0

            for rel_path, tables in self._db_table_names.items():
                db_path = os.path.join(self.data_dir, rel_path)
                prefix = SYNC_DATABASES[rel_path]["prefix"]

                conn = None
                try:
                    conn = _sqlite_connect(db_path, readonly=True)
                    conn.row_factory = sqlite3.Row
                    cur = conn.cursor()

                    for table in tables:
                        mysql_table = f"{prefix}_{table}"
                        cols_info = self._db_table_cache[rel_path].get(table, [])
                        if not cols_info:
                            continue

                        col_names = [c[0] for c in cols_info]
                        use_rowid = self._uses_rowid_key(rel_path, table)
                        if use_rowid:
                            col_names = col_names + ["_sync_rowid"]

                        # 确保 MySQL 表存在
                        await asyncio.to_thread(
                            self.writer.ensure_table,
                            mysql_table, cols_info, self._pk_cols_of(rel_path, table),
                        )

                        # 分批读取并批量推送
                        offset = 0
                        while True:
                            extra_sql = ", rowid AS _sync_rowid" if use_rowid else ""
                            cur.execute(
                                f'SELECT *{extra_sql} FROM "{table}" LIMIT ? OFFSET ?',
                                (FULL_SYNC_BATCH, offset),
                            )
                            rows = cur.fetchall()
                            if not rows:
                                break

                            batch: list[list[Any]] = []
                            for row in rows:
                                batch.append([row[c] for c in col_names])
                                if len(batch) >= UPSERT_BATCH:
                                    await asyncio.to_thread(
                                        self.writer.upsert_rows, mysql_table, col_names, batch
                                    )
                                    batch = []
                            if batch:
                                await asyncio.to_thread(
                                    self.writer.upsert_rows, mysql_table, col_names, batch
                                )

                            await asyncio.to_thread(self.writer.commit)
                            total_rows += len(rows)
                            offset += FULL_SYNC_BATCH

                            # 让出控制权
                            await asyncio.sleep(0)

                except Exception as e:
                    logger.error(f"全量同步失败 {rel_path}: {e}")
                    try:
                        await asyncio.to_thread(self.writer.rollback)
                    except Exception as rb_err:
                        logger.warning(f"全量同步回滚失败(忽略): {rb_err}")
                finally:
                    if conn is not None:
                        try:
                            conn.close()
                        except Exception:
                            pass

            self.status.initial_sync_done = True
            logger.info(f"全量同步完成，共推送 {total_rows} 行")

    # ----------------------------------------------------------
    # 增量同步（触发器队列）
    # ----------------------------------------------------------

    async def _read_queue(self) -> list[dict]:
        """从所有库的 _sync_queue 读取未同步的变更"""
        events = []

        for rel_path in self._db_table_names:
            db_path = os.path.join(self.data_dir, rel_path)
            if not os.path.exists(db_path):
                continue

            try:
                conn = _sqlite_connect(db_path, readonly=True)
                cur = conn.cursor()
                cur.execute(
                    "SELECT id, tbl, mysql_tbl, row_id, op, ts "
                    "FROM _sync_queue WHERE synced = 0 ORDER BY id LIMIT ?",
                    (PUSH_BATCH,),
                )
                for r in cur.fetchall():
                    events.append(
                        {
                            "queue_id": r[0],
                            "table": r[1],
                            "mysql_table": r[2],
                            "row_id": r[3],
                            "op": r[4],
                            "ts": r[5],
                            "db_path": rel_path,
                        }
                    )
                conn.close()
            except Exception as e:
                logger.debug(f"读取队列失败 {rel_path}: {e}")

        return events

    def _mark_synced(self, db_path: str, queue_ids: list[int]):
        """标记队列中的记录为已同步"""
        if not queue_ids:
            return
        full_path = os.path.join(self.data_dir, db_path)
        max_attempts = 2
        for attempt in range(1, max_attempts + 1):
            conn = None
            try:
                conn = _sqlite_connect(full_path)
                cur = conn.cursor()
                placeholders = ",".join(["?"] * len(queue_ids))
                cur.execute(
                    f"UPDATE _sync_queue SET synced = 1 WHERE id IN ({placeholders})",
                    queue_ids,
                )
                conn.commit()
                # 清理已同步的旧记录（保留最近100条）
                cur.execute(
                    "DELETE FROM _sync_queue WHERE synced = 1 "
                    "AND id < (SELECT MAX(id) FROM _sync_queue) - 100"
                )
                conn.commit()
                return
            except sqlite3.OperationalError as e:
                if "locked" in str(e).lower() and attempt < max_attempts:
                    logger.warning(
                        f"标记同步状态失败(第{attempt}次，将重试) {db_path}: {e}"
                    )
                    time.sleep(1)
                    continue
                logger.error(f"标记同步状态失败 {db_path}: {e}")
                return
            except Exception as e:
                logger.error(f"标记同步状态失败 {db_path}: {e}")
                return
            finally:
                if conn is not None:
                    try:
                        conn.close()
                    except Exception:
                        pass

    def _get_row_from_sqlite(
        self, db_path: str, table: str, row_id: str
    ) -> Optional[dict]:
        """从 SQLite 读取一行数据"""
        full_path = os.path.join(self.data_dir, db_path)
        try:
            conn = _sqlite_connect(full_path, readonly=True)
            conn.row_factory = sqlite3.Row
            cur = conn.cursor()

            # 按行标识查询：id 列 > 真实主键（多列拼接匹配）> rowid
            cols = self._db_table_cache.get(db_path, {}).get(table, [])
            col_names = [c[0] for c in cols]
            pk_cols = self._pk_cols_of(db_path, table)
            if "id" in col_names:
                cur.execute(f'SELECT * FROM "{table}" WHERE id = ?', (row_id,))
            elif pk_cols:
                if len(pk_cols) == 1:
                    where = f'"{pk_cols[0]}" = ?'
                else:
                    expr = " || '|' || ".join(f'CAST("{c}" AS TEXT)' for c in pk_cols)
                    where = f"{expr} = ?"
                cur.execute(f'SELECT * FROM "{table}" WHERE {where}', (row_id,))
            else:
                cur.execute(f'SELECT * FROM "{table}" WHERE rowid = ?', (int(row_id),))

            row = cur.fetchone()
            conn.close()
            result = dict(row) if row else None
            if result is not None and self._uses_rowid_key(db_path, table):
                # rowid 标识的表：MySQL 端落 _sync_rowid 列
                result["_sync_rowid"] = row_id
            return result
        except Exception as e:
            logger.debug(f"读取行失败 {db_path}.{table}#{row_id}: {e}")
            return None

    async def _process_events(self, events: list[dict]):
        """处理一批变更事件"""
        if not events:
            return

        if not await asyncio.to_thread(self.writer.ensure_connection, log_failure=False):
            self.status.mysql_connected = False
            self.status.last_error = "MySQL 连接失败"
            return

        self.status.mysql_connected = True

        # 按 db_path 分组处理
        by_db: dict[str, list[dict]] = {}
        for ev in events:
            by_db.setdefault(ev["db_path"], []).append(ev)

        for db_path, evs in by_db.items():
            synced_ids = []
            for ev in evs:
                for attempt in (1, 2):
                    try:
                        if ev["op"] == "DELETE":
                            await asyncio.to_thread(
                                self.writer.delete_row,
                                ev["mysql_table"],
                                self._mysql_key_where(ev["table"], db_path),
                                ev["row_id"],
                            )
                        else:
                            row = self._get_row_from_sqlite(
                                db_path, ev["table"], ev["row_id"]
                            )
                            if row:
                                cols = list(row.keys())
                                vals = list(row.values())
                                await asyncio.to_thread(
                                    self.writer.upsert_row,
                                    ev["mysql_table"], cols, vals,
                                )
                            elif ev["op"] == "UPDATE":
                                # 行不存在了（可能被删），按删除处理
                                await asyncio.to_thread(
                                    self.writer.delete_row,
                                    ev["mysql_table"],
                                    self._mysql_key_where(ev["table"], db_path),
                                    ev["row_id"],
                                )

                        synced_ids.append(ev["queue_id"])
                        self.status.total_pushed += 1
                        self._event_fail_counts.pop(ev["queue_id"], None)
                        break

                    except Exception as e:
                        err = str(e)
                        # 目标表不存在（1146）：自动建表后重试一次
                        if attempt == 1 and ("doesn't exist" in err or "1146" in err):
                            try:
                                cols_info = self._db_table_cache.get(db_path, {}).get(ev["table"], [])
                                if cols_info:
                                    await asyncio.to_thread(
                                        self.writer.ensure_table,
                                        ev["mysql_table"], cols_info,
                                        self._pk_cols_of(db_path, ev["table"]),
                                    )
                                    logger.info(f"自动建表后重试: {ev['mysql_table']}")
                                    continue
                            except Exception as e2:
                                logger.error(f"自动建表失败 {ev['mysql_table']}: {e2}")

                        self.status.total_failed += 1
                        self.status.last_error = err
                        fails = self._event_fail_counts.get(ev["queue_id"], 0) + 1
                        self._event_fail_counts[ev["queue_id"]] = fails
                        if fails >= MAX_EVENT_RETRY:
                            # 超过重试上限：放弃该事件并标记同步，防止坏数据无限重试
                            synced_ids.append(ev["queue_id"])
                            self._event_fail_counts.pop(ev["queue_id"], None)
                            logger.error(
                                f"放弃同步事件 {ev['table']}#{ev['row_id']}（已失败{fails}次）: {e}"
                            )
                        else:
                            logger.error(
                                f"同步失败 {ev['table']}#{ev['row_id']}（第{fails}次，将重试）: {e}"
                            )
                        break

            await asyncio.to_thread(self.writer.commit)
            await asyncio.to_thread(self._mark_synced, db_path, synced_ids)

        self.status.last_sync_time = time.time()

    # ----------------------------------------------------------
    # 后台同步循环
    # ----------------------------------------------------------

    async def _full_sync_single_db(self, rel_path: str):
        """全量同步单个数据库"""
        async with self._op_lock:
            if rel_path not in self._db_table_names:
                return
            if not await asyncio.to_thread(
                self.writer.ensure_connection, log_failure=True
            ):
                self.status.mysql_connected = False
                self.status.last_error = "MySQL 连接失败"
                logger.error(f"单库全量同步失败 {rel_path}: MySQL 未连接")
                return
            self.status.mysql_connected = True

            db_path = os.path.join(self.data_dir, rel_path)
            prefix = SYNC_DATABASES[rel_path]["prefix"]

            conn = None
            try:
                conn = _sqlite_connect(db_path, readonly=True)
                conn.row_factory = sqlite3.Row
                cur = conn.cursor()

                for table in self._db_table_names[rel_path]:
                    mysql_table = f"{prefix}_{table}"
                    cols_info = self._db_table_cache[rel_path].get(table, [])
                    if not cols_info:
                        continue
                    col_names = [c[0] for c in cols_info]
                    use_rowid = self._uses_rowid_key(rel_path, table)
                    if use_rowid:
                        col_names = col_names + ["_sync_rowid"]

                    await asyncio.to_thread(
                        self.writer.ensure_table,
                        mysql_table, cols_info, self._pk_cols_of(rel_path, table),
                    )

                    offset = 0
                    while True:
                        extra_sql = ", rowid AS _sync_rowid" if use_rowid else ""
                        cur.execute(
                            f'SELECT *{extra_sql} FROM "{table}" LIMIT ? OFFSET ?',
                            (FULL_SYNC_BATCH, offset),
                        )
                        rows = cur.fetchall()
                        if not rows:
                            break
                        batch: list[list[Any]] = []
                        for row in rows:
                            batch.append([row[c] for c in col_names])
                            if len(batch) >= UPSERT_BATCH:
                                await asyncio.to_thread(
                                    self.writer.upsert_rows, mysql_table, col_names, batch
                                )
                                batch = []
                        if batch:
                            await asyncio.to_thread(
                                self.writer.upsert_rows, mysql_table, col_names, batch
                            )
                        await asyncio.to_thread(self.writer.commit)
                        offset += FULL_SYNC_BATCH
                        await asyncio.sleep(0)

                logger.info(f"单库全量同步完成: {rel_path}")

            except Exception as e:
                logger.error(f"单库全量同步失败 {rel_path}: {e}")
                try:
                    await asyncio.to_thread(self.writer.rollback)
                except Exception as rb_err:
                    logger.warning(f"单库全量同步回滚失败(忽略): {rb_err}")
            finally:
                if conn is not None:
                    try:
                        conn.close()
                    except Exception:
                        pass

    async def _sync_loop(self):
        """主同步循环（带断线退避）"""
        logger.info("同步循环已启动")
        consecutive_failures = 0
        while self._running:
            try:
                # 与全量/单库同步互斥，避免并发使用同一个 pymysql 连接
                async with self._op_lock:
                    # 先确保 MySQL 连接：失败统一退避重试，日志只报前几次（防止刷屏）
                    if not await asyncio.to_thread(
                        self.writer.ensure_connection, log_failure=consecutive_failures < 3
                    ):
                        self.status.mysql_connected = False
                        self.status.last_error = "MySQL 连接失败"
                        consecutive_failures += 1
                        wait = 30 * min(consecutive_failures, 4)
                        if consecutive_failures <= 3:
                            logger.warning(f"MySQL 未连接，{wait}秒后重试...")
                        await asyncio.sleep(wait)
                        continue

                    self.status.mysql_connected = True
                    consecutive_failures = 0

                    events = await self._read_queue()
                    if events:
                        await self._process_events(events)

                    self.status.queue_length = sum(
                        self._get_unsynced_count(rel) for rel in self._db_table_names
                    )

                    await asyncio.sleep(SYNC_INTERVAL)

            except asyncio.CancelledError:
                break
            except Exception as e:
                consecutive_failures += 1
                if consecutive_failures <= 3:
                    logger.error(f"同步循环异常: {e}")
                self.status.last_error = str(e)
                await asyncio.sleep(min(30 * consecutive_failures, 120))

        logger.info("同步循环已停止")

    def _get_unsynced_count(self, db_path: str) -> int:
        full_path = os.path.join(self.data_dir, db_path)
        try:
            conn = _sqlite_connect(full_path, readonly=True)
            cur = conn.cursor()
            cur.execute("SELECT COUNT(*) FROM _sync_queue WHERE synced = 0")
            n = cur.fetchone()[0]
            conn.close()
            return n
        except Exception:
            return 0

    # ----------------------------------------------------------
    # 对外接口
    # ----------------------------------------------------------

    async def start(self):
        """启动同步引擎"""
        if self._running:
            return

        self._running = True
        self.status.is_running = True

        # 1. 扫描数据库和表
        self.discover_tables()

        # 2. 连接 MySQL
        self.status.mysql_connected = await asyncio.to_thread(self.writer.connect)

        # 3. 建表 + 初始全量同步
        if self.status.mysql_connected:
            try:
                await self.full_sync()
            except Exception as e:
                logger.error(f"全量同步异常: {e}")
                self.status.last_error = str(e)

        # 4. 安装触发器
        self.install_triggers()

        # 5. 启动同步循环
        self._sync_task = asyncio.create_task(self._sync_loop())
        self.status.is_running = True

        logger.info("数据库同步引擎已启动")

    async def stop(self):
        """停止同步引擎"""
        self._running = False
        if self._sync_task:
            self._sync_task.cancel()
            try:
                await self._sync_task
            except asyncio.CancelledError:
                pass
        await asyncio.to_thread(self.writer.disconnect)
        self.status.is_running = False
        logger.info("数据库同步引擎已停止")

    def get_status(self) -> dict:
        """获取同步状态"""
        self.status.queue_length = sum(
            self._get_unsynced_count(rel) for rel in self._db_table_names
        )
        return self.status.to_dict()
