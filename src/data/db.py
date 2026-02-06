"""SQLite データベース管理

WALモードでの高速書き込み + 全テーブルスキーマ定義。
ticks, sessions, outcomes, ohlc, api_behavior_log の5テーブル。
"""

from __future__ import annotations

import sqlite3
from pathlib import Path


_SCHEMA_SQL = """
-- 1秒ティック（BOストライク + 原資産 + 相関銘柄）
CREATE TABLE IF NOT EXISTS ticks (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    timestamp TEXT NOT NULL,
    received_at TEXT NOT NULL,
    session_id TEXT,
    epic TEXT NOT NULL,
    instrument_type TEXT NOT NULL,
    strike_price REAL,
    direction TEXT,
    bid REAL,
    offer REAL,
    mid_price REAL,
    market_state TEXT,
    UNIQUE(timestamp, epic)
);
CREATE INDEX IF NOT EXISTS idx_ticks_session ON ticks(session_id, timestamp);
CREATE INDEX IF NOT EXISTS idx_ticks_type_time ON ticks(instrument_type, timestamp);

-- セッション管理
CREATE TABLE IF NOT EXISTS sessions (
    session_id TEXT PRIMARY KEY,
    underlying_instrument TEXT NOT NULL,
    session_start TEXT NOT NULL,
    session_end TEXT NOT NULL,
    settlement_price REAL,
    n_strikes INTEGER,
    n_positions INTEGER,
    strike_prices TEXT,
    epics TEXT,
    status TEXT DEFAULT 'active'
);

-- 判定結果（14ポジション分のラベル）
CREATE TABLE IF NOT EXISTS outcomes (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    session_id TEXT NOT NULL,
    epic TEXT NOT NULL,
    strike_price REAL NOT NULL,
    direction TEXT NOT NULL,
    won INTEGER NOT NULL,
    entry_offer REAL,
    final_bid REAL,
    payout_ratio REAL,
    settlement_price REAL,
    distance_to_strike REAL,
    UNIQUE(session_id, epic)
);

-- OHLC足（マルチタイムフレーム）
CREATE TABLE IF NOT EXISTS ohlc (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    session_id TEXT,
    epic TEXT NOT NULL,
    instrument_type TEXT NOT NULL,
    strike_price REAL,
    direction TEXT,
    timeframe TEXT NOT NULL,
    bar_open_time TEXT NOT NULL,
    open REAL,
    high REAL,
    low REAL,
    close REAL,
    volume INTEGER,
    UNIQUE(epic, timeframe, bar_open_time)
);

-- IG API挙動ログ（監査役特別指示）
CREATE TABLE IF NOT EXISTS api_behavior_log (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    timestamp TEXT NOT NULL,
    session_id TEXT,
    event_type TEXT NOT NULL,
    epic TEXT,
    details TEXT,
    time_to_expiry_sec REAL
);
CREATE INDEX IF NOT EXISTS idx_api_log_session
    ON api_behavior_log(session_id, timestamp);
"""


def get_connection(db_path: str) -> sqlite3.Connection:
    """WALモード有効化済みのSQLite接続を返す。"""
    path = Path(db_path)
    path.parent.mkdir(parents=True, exist_ok=True)

    conn = sqlite3.connect(str(path), timeout=30.0)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA synchronous=NORMAL")
    conn.execute("PRAGMA cache_size=-64000")  # 64MB
    conn.execute("PRAGMA busy_timeout=5000")
    conn.row_factory = sqlite3.Row
    return conn


def init_db(db_path: str) -> None:
    """全テーブルを作成する。既存テーブルはスキップ。"""
    conn = get_connection(db_path)
    try:
        conn.executescript(_SCHEMA_SQL)
        conn.commit()
    finally:
        conn.close()


def insert_ticks_batch(conn: sqlite3.Connection, rows: list[dict]) -> int:
    """ティックデータをバッチINSERTする。

    重複（UNIQUE制約違反）は無視する。
    Returns: 挿入された行数。
    """
    if not rows:
        return 0

    sql = """
        INSERT OR IGNORE INTO ticks
            (timestamp, received_at, session_id, epic, instrument_type,
             strike_price, direction, bid, offer, mid_price, market_state)
        VALUES
            (:timestamp, :received_at, :session_id, :epic, :instrument_type,
             :strike_price, :direction, :bid, :offer, :mid_price, :market_state)
    """
    cursor = conn.executemany(sql, rows)
    conn.commit()
    return cursor.rowcount


def insert_api_behavior(
    conn: sqlite3.Connection,
    timestamp: str,
    event_type: str,
    session_id: str | None = None,
    epic: str | None = None,
    details: str | None = None,
    time_to_expiry_sec: float | None = None,
) -> None:
    """API挙動イベントを記録する。"""
    conn.execute(
        """
        INSERT INTO api_behavior_log
            (timestamp, session_id, event_type, epic, details, time_to_expiry_sec)
        VALUES (?, ?, ?, ?, ?, ?)
        """,
        (timestamp, session_id, event_type, epic, details, time_to_expiry_sec),
    )
    conn.commit()
