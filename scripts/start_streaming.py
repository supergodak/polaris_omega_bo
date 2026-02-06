#!/usr/bin/env python3
"""IG証券ストリーミングデータ収集

14 BOポジション + 1原資産 + 2相関銘柄 = 17 EPICを同時にログする。
Ctrl+C で graceful shutdown。

Usage:
    python scripts/start_streaming.py
    python scripts/start_streaming.py --verbose
"""

from __future__ import annotations

import argparse
import logging
import signal
import sys
import time
from pathlib import Path

# プロジェクトルートをパスに追加
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.config import StreamConfig
from src.data.db import init_db
from src.streaming.ig_client import IGClient
from src.streaming.ig_streamer import IGStreamer, TickEvent
from src.streaming.session_manager import SessionManager
from src.streaming.tick_logger import TickLogger

logger = logging.getLogger(__name__)

# Graceful shutdown フラグ
_shutdown_requested = False


def _signal_handler(signum, frame):
    global _shutdown_requested
    if _shutdown_requested:
        logger.warning("二度目のシグナル受信。強制終了。")
        sys.exit(1)
    _shutdown_requested = True
    logger.info("シャットダウン要求受信。処理完了後に停止します...")


def main() -> None:
    parser = argparse.ArgumentParser(description="IG ストリーミングログ収集")
    parser.add_argument("--verbose", "-v", action="store_true")
    args = parser.parse_args()

    # ログ設定
    log_format = "%(asctime)s [%(levelname)s] %(name)s: %(message)s"
    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format=log_format,
        handlers=[
            logging.StreamHandler(),
            logging.FileHandler(
                Path(__file__).resolve().parent.parent / "logs" / "streaming.log",
                encoding="utf-8",
            ),
        ],
    )

    # シグナルハンドラ設定
    signal.signal(signal.SIGINT, _signal_handler)
    signal.signal(signal.SIGTERM, _signal_handler)

    # 設定読み込み
    config = StreamConfig()
    if not config.api_key:
        logger.error(".env ファイルに IG_API_KEY が設定されていません。")
        sys.exit(1)

    # DB初期化
    logger.info(f"DB初期化: {config.db_path}")
    init_db(config.db_path)

    # コンポーネント初期化
    ig_client = IGClient(config)
    tick_logger = TickLogger(config)

    try:
        # 1. API認証
        logger.info("=" * 60)
        logger.info("polaris_omega_bo ストリーミング開始")
        logger.info("=" * 60)
        ig_client.authenticate()

        # 2. TickLogger（DBライタープロセス）起動
        tick_logger.start()

        # 3. ストリーマー作成
        def on_tick(event: TickEvent) -> None:
            tick_logger.log_tick(event)
            session_mgr.on_tick(event)

        def on_state_change(epic: str, new_state: str, old_state: str | None) -> None:
            session_mgr.on_state_change(epic, new_state, old_state)

        streamer = IGStreamer(
            ig_service=ig_client.ig_service,
            config=config,
            on_tick=on_tick,
            on_state_change=on_state_change,
        )

        # 4. セッションマネージャ作成
        session_mgr = SessionManager(
            ig_client=ig_client,
            streamer=streamer,
            tick_logger=tick_logger,
            config=config,
        )

        # 5. Lightstreamer接続
        streamer.connect()

        # 6. 相関銘柄サブスクライブ（これは常時固定）
        streamer.subscribe_correlated(config.correlated_epics)
        logger.info(f"相関銘柄 {len(config.correlated_epics)} 件をサブスクライブ")

        # 7. 初回セッション検索・サブスクライブ
        session = session_mgr.initialize()
        if session:
            logger.info(
                f"初回セッション: {session.session_id} "
                f"({session.n_positions} ポジション, "
                f"{session.n_strikes} ストライク)"
            )
        else:
            logger.warning(
                "初回セッション検出失敗。市場時間外の可能性。"
                "EPIC検索を継続します..."
            )

        # 8. メインループ
        logger.info("メインループ開始 (Ctrl+C で停止)")
        last_rotation_check = time.time()
        last_health_check = time.time()
        tick_count_at_last_report = 0
        last_report_time = time.time()

        while not _shutdown_requested:
            now = time.time()

            # EPIC ローテーションチェック
            if now - last_rotation_check >= config.epic_discovery_interval_sec:
                last_rotation_check = now
                try:
                    new_session = session_mgr.check_rotation()
                    if new_session:
                        logger.info(f"セッション切替完了: {new_session.session_id}")
                except Exception:
                    logger.exception("EPIC ローテーションチェックエラー")

            # ヘルスチェック
            if now - last_health_check >= config.health_check_sec:
                last_health_check = now
                stats = tick_logger.stats
                current_count = stats["enqueued"]
                elapsed = now - last_report_time

                if elapsed > 0:
                    ticks_per_sec = (current_count - tick_count_at_last_report) / elapsed
                else:
                    ticks_per_sec = 0

                logger.info(
                    f"ヘルスチェック: "
                    f"ticks={current_count}, "
                    f"dropped={stats['dropped']}, "
                    f"rate={ticks_per_sec:.1f}/sec, "
                    f"subs={streamer.subscription_count}"
                )

                tick_count_at_last_report = current_count
                last_report_time = now

                # ティック受信が0の場合の警告
                if ticks_per_sec == 0 and streamer.subscription_count > 0:
                    logger.warning(
                        "ティック受信が0件。接続状態を確認してください。"
                    )
                    tick_logger.log_api_event(
                        event_type="NO_TICKS",
                        session_id=(
                            session_mgr.current_session.session_id
                            if session_mgr.current_session
                            else None
                        ),
                        details={"subscription_count": streamer.subscription_count},
                    )

            time.sleep(1.0)

    except KeyboardInterrupt:
        pass
    except Exception:
        logger.exception("予期しないエラー")
    finally:
        logger.info("シャットダウン中...")

        # クリーンアップ（逆順）
        try:
            tick_logger.flush()
        except Exception:
            pass

        try:
            streamer.disconnect()
        except Exception:
            pass

        try:
            session_mgr.close()
        except Exception:
            pass

        try:
            tick_logger.stop()
        except Exception:
            pass

        logger.info("polaris_omega_bo ストリーミング終了")


if __name__ == "__main__":
    main()
