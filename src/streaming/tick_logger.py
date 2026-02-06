"""非同期ティックログ記録

監査指摘#2: Lightstreamerのイベントループをブロックしないために
multiprocessing.Queue + 専用DBライタープロセスを使用する。

アーキテクチャ:
  [Lightstreamerスレッド] → Queue.put() (ノンブロッキング)
       ↓
  [DBライタープロセス] → 100行バッファ or 5秒間隔 → バッチINSERT
"""

from __future__ import annotations

import json
import logging
import multiprocessing as mp
import signal
import time
from datetime import datetime, timezone
from multiprocessing import Process, Queue
from typing import Any

from src.config import StreamConfig
from src.data.db import get_connection, insert_api_behavior, insert_ticks_batch
from src.streaming.ig_streamer import TickEvent

logger = logging.getLogger(__name__)

# キューに送るメッセージタイプ
_MSG_TICK = "tick"
_MSG_API_EVENT = "api_event"
_MSG_SHUTDOWN = "shutdown"
_MSG_FLUSH = "flush"


class TickLogger:
    """非同期ティックロガー

    Lightstreamer コールバックから呼ばれる log_tick() は
    Queue.put() のみ（マイクロ秒オーダー）。
    実際のDB書き込みは専用プロセスが行う。
    """

    def __init__(self, config: StreamConfig) -> None:
        self.config = config
        self._queue: Queue = Queue(maxsize=10000)
        self._writer_process: Process | None = None
        self._stats = {"enqueued": 0, "dropped": 0}

    def start(self) -> None:
        """DBライタープロセスを起動する。"""
        self._writer_process = Process(
            target=_db_writer_loop,
            args=(
                self._queue,
                self.config.db_path,
                self.config.tick_buffer_size,
                self.config.flush_interval_sec,
            ),
            daemon=True,
            name="db-writer",
        )
        self._writer_process.start()
        logger.info(
            f"DBライタープロセス起動 (PID={self._writer_process.pid}, "
            f"buffer={self.config.tick_buffer_size}, "
            f"flush={self.config.flush_interval_sec}s)"
        )

    def stop(self) -> None:
        """DBライタープロセスを停止する。"""
        if self._writer_process and self._writer_process.is_alive():
            logger.info("DBライタープロセス停止中...")
            self._queue.put((_MSG_SHUTDOWN, None))
            self._writer_process.join(timeout=10)
            if self._writer_process.is_alive():
                logger.warning("DBライタープロセスを強制終了")
                self._writer_process.terminate()
        logger.info(
            f"TickLogger 統計: enqueued={self._stats['enqueued']}, "
            f"dropped={self._stats['dropped']}"
        )

    def log_tick(self, event: TickEvent) -> None:
        """ティックイベントをキューに投入する（ノンブロッキング）。"""
        try:
            self._queue.put_nowait((_MSG_TICK, event.to_db_row()))
            self._stats["enqueued"] += 1
        except mp.queues.Full:
            self._stats["dropped"] += 1
            if self._stats["dropped"] % 100 == 1:
                logger.warning(
                    f"キュー満杯: {self._stats['dropped']} ティック取りこぼし"
                )

    def log_api_event(
        self,
        event_type: str,
        session_id: str | None = None,
        epic: str | None = None,
        details: dict | None = None,
        time_to_expiry_sec: float | None = None,
    ) -> None:
        """API挙動イベントをキューに投入する。"""
        now = datetime.now(timezone.utc).isoformat(timespec="milliseconds")
        msg = {
            "timestamp": now,
            "session_id": session_id,
            "event_type": event_type,
            "epic": epic,
            "details": json.dumps(details) if details else None,
            "time_to_expiry_sec": time_to_expiry_sec,
        }
        try:
            self._queue.put_nowait((_MSG_API_EVENT, msg))
        except mp.queues.Full:
            logger.warning(f"API イベント取りこぼし: {event_type}")

    def flush(self) -> None:
        """ライタープロセスに即座フラッシュを要求する。"""
        try:
            self._queue.put_nowait((_MSG_FLUSH, None))
        except mp.queues.Full:
            pass

    @property
    def stats(self) -> dict:
        return dict(self._stats)

    @property
    def is_running(self) -> bool:
        return self._writer_process is not None and self._writer_process.is_alive()


def _db_writer_loop(
    queue: Queue,
    db_path: str,
    buffer_size: int,
    flush_interval: float,
) -> None:
    """専用DBライタープロセスのメインループ。

    キューからメッセージを受け取り、バッファに溜めてバッチINSERTする。
    """
    # SIGINTを無視（親プロセスが制御する）
    signal.signal(signal.SIGINT, signal.SIG_IGN)

    conn = get_connection(db_path)
    buffer: list[dict] = []
    last_flush = time.monotonic()
    total_written = 0
    total_api_events = 0

    logger.info(f"DBライター開始: buffer_size={buffer_size}, flush={flush_interval}s")

    try:
        while True:
            # キューからメッセージを取得（タイムアウト付き）
            try:
                msg_type, payload = queue.get(timeout=1.0)
            except Exception:
                # タイムアウト → フラッシュチェック
                msg_type, payload = None, None

            if msg_type == _MSG_SHUTDOWN:
                # 残りバッファをフラッシュして終了
                if buffer:
                    _flush_buffer(conn, buffer)
                    total_written += len(buffer)
                    buffer.clear()
                logger.info(f"DBライター正常終了: {total_written} ticks, {total_api_events} events")
                break

            elif msg_type == _MSG_TICK:
                buffer.append(payload)

            elif msg_type == _MSG_API_EVENT:
                try:
                    insert_api_behavior(conn, **payload)
                    total_api_events += 1
                except Exception:
                    logger.exception("APIイベント書き込みエラー")

            elif msg_type == _MSG_FLUSH:
                if buffer:
                    _flush_buffer(conn, buffer)
                    total_written += len(buffer)
                    buffer.clear()
                    last_flush = time.monotonic()
                continue

            # フラッシュ条件: バッファサイズ到達 or 時間経過
            now = time.monotonic()
            if len(buffer) >= buffer_size or (now - last_flush >= flush_interval and buffer):
                n = _flush_buffer(conn, buffer)
                total_written += n
                buffer.clear()
                last_flush = now

                if total_written % 1000 == 0 and total_written > 0:
                    logger.info(f"DBライター: {total_written} ticks 書き込み済み")

    except Exception:
        logger.exception("DBライター異常終了")
    finally:
        # 最終フラッシュ
        if buffer:
            try:
                _flush_buffer(conn, buffer)
            except Exception:
                pass
        conn.close()


def _flush_buffer(conn: Any, buffer: list[dict]) -> int:
    """バッファをDBに書き込む。"""
    try:
        n = insert_ticks_batch(conn, buffer)
        return n
    except Exception:
        logger.exception(f"バッチINSERTエラー ({len(buffer)} 行)")
        return 0
