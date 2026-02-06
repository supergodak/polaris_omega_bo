"""セッション管理・判定結果記録・API挙動ログ

回号切り替え検知 → 判定結果を outcomes に記録 → 新EPICを discover → resubscribe。
監査役特別指示: 判定直前2分間の価格配信停止タイミングを api_behavior_log に記録。
"""

from __future__ import annotations

import json
import logging
import sqlite3
import time
from datetime import datetime, timezone

from src.config import StreamConfig
from src.data.db import get_connection
from src.streaming.ig_client import IGClient
from src.streaming.ig_streamer import IGStreamer, TickEvent
from src.streaming.market_discovery import MarketDiscovery, SessionInfo
from src.streaming.tick_logger import TickLogger

logger = logging.getLogger(__name__)


class SessionManager:
    """BOセッション（回号）のライフサイクル管理

    責務:
    1. 定期的にEPIC検索し、回号切り替えを検知
    2. 回号切り替え時に旧セッションの判定結果を記録
    3. 新セッションのEPICで ig_streamer を resubscribe
    4. 判定直前のAPI挙動（配信停止、スプレッド急拡大）をログ
    """

    def __init__(
        self,
        ig_client: IGClient,
        streamer: IGStreamer,
        tick_logger: TickLogger,
        config: StreamConfig,
    ) -> None:
        self.ig_client = ig_client
        self.streamer = streamer
        self.tick_logger = tick_logger
        self.config = config
        self.discovery = MarketDiscovery(ig_client)

        self._current_session: SessionInfo | None = None
        self._db_conn: sqlite3.Connection | None = None

        # スプレッド異常検知用
        self._normal_spreads: dict[str, float] = {}  # epic → 直近の平均スプレッド
        self._spread_history: dict[str, list[float]] = {}  # epic → 直近N個のスプレッド

    def initialize(self) -> SessionInfo | None:
        """初回セッション検索・サブスクライブを行う。

        Returns:
            検出したセッション情報。見つからなければ None。
        """
        self._db_conn = get_connection(self.config.db_path)

        session = self.discovery.discover_active_sessions()
        if session is None:
            logger.warning("初回セッション検出失敗。市場時間外の可能性。")
            return None

        self._register_session(session)
        self._subscribe_session(session)
        self._current_session = session

        logger.info(
            f"初回セッション開始: {session.session_id} "
            f"({session.n_positions} ポジション)"
        )
        return session

    def check_rotation(self) -> SessionInfo | None:
        """回号切り替えをチェックし、必要なら resubscribe する。

        Returns:
            新セッション（切り替わった場合）。変更なしなら None。
        """
        new_session = self.discovery.discover_active_sessions()

        if not self.discovery.has_session_changed(new_session):
            return None

        logger.info(f"回号切り替え検知")

        # 旧セッションの判定結果を記録
        if self._current_session:
            self._settle_session(self._current_session)
            self.tick_logger.log_api_event(
                event_type="EPIC_ROTATE",
                session_id=self._current_session.session_id,
                details={
                    "old_session": self._current_session.session_id,
                    "new_session": new_session.session_id if new_session else None,
                },
            )

        if new_session is None:
            self._current_session = None
            return None

        # 新セッションに切り替え
        self.streamer.unsubscribe_bo_strikes()
        self._register_session(new_session)
        self._subscribe_session(new_session)
        self._current_session = new_session

        logger.info(
            f"新セッション開始: {new_session.session_id} "
            f"({new_session.n_positions} ポジション)"
        )
        return new_session

    def on_tick(self, event: TickEvent) -> None:
        """ティックイベントのフック（スプレッド異常検知用）。

        tick_logger.log_tick() の後に呼ばれる。
        """
        if event.instrument_type != "BO_STRIKE":
            return
        if event.bid is None or event.offer is None:
            return

        spread = event.offer - event.bid
        epic = event.epic

        # スプレッド履歴を更新
        history = self._spread_history.setdefault(epic, [])
        history.append(spread)
        if len(history) > 60:  # 直近60秒分
            history.pop(0)

        # 平均スプレッドを更新
        if len(history) >= 10:
            avg = sum(history) / len(history)
            self._normal_spreads[epic] = avg

            # 異常検知: 通常の N 倍以上のスプレッド
            threshold = avg * self.config.spread_spike_multiplier
            if spread > threshold and avg > 0:
                time_to_expiry = self._calc_time_to_expiry()
                self.tick_logger.log_api_event(
                    event_type="SPREAD_SPIKE",
                    session_id=event.session_id,
                    epic=epic,
                    details={
                        "spread": spread,
                        "avg_spread": avg,
                        "multiplier": spread / avg,
                        "bid": event.bid,
                        "offer": event.offer,
                    },
                    time_to_expiry_sec=time_to_expiry,
                )

    def on_state_change(
        self, epic: str, new_state: str, old_state: str | None
    ) -> None:
        """MARKET_STATE 変更を api_behavior_log に記録する。"""
        session_id = self._current_session.session_id if self._current_session else None
        time_to_expiry = self._calc_time_to_expiry()

        self.tick_logger.log_api_event(
            event_type="STATE_CHANGE",
            session_id=session_id,
            epic=epic,
            details={
                "old_state": old_state,
                "new_state": new_state,
            },
            time_to_expiry_sec=time_to_expiry,
        )

        # 判定直前の配信停止を特別にログ
        if time_to_expiry is not None and time_to_expiry <= 120:
            if new_state in ("CLOSED", "EDITS_ONLY"):
                self.tick_logger.log_api_event(
                    event_type="FEED_PAUSE",
                    session_id=session_id,
                    epic=epic,
                    details={
                        "state": new_state,
                        "time_to_expiry_sec": time_to_expiry,
                    },
                    time_to_expiry_sec=time_to_expiry,
                )
                logger.warning(
                    f"判定直前の配信停止検知: {epic} → {new_state} "
                    f"(残り{time_to_expiry:.0f}秒)"
                )

    @property
    def current_session(self) -> SessionInfo | None:
        return self._current_session

    def _register_session(self, session: SessionInfo) -> None:
        """セッションをDBに登録する。"""
        if self._db_conn is None:
            return
        try:
            self._db_conn.execute(
                """
                INSERT OR REPLACE INTO sessions
                    (session_id, underlying_instrument, session_start, session_end,
                     n_strikes, n_positions, strike_prices, epics, status)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    session.session_id,
                    session.underlying_instrument,
                    session.session_start,
                    session.session_end,
                    session.n_strikes,
                    session.n_positions,
                    json.dumps(session.strike_prices),
                    json.dumps(session.all_epics),
                    "active",
                ),
            )
            self._db_conn.commit()
        except Exception:
            logger.exception("セッション登録エラー")

    def _subscribe_session(self, session: SessionInfo) -> None:
        """セッションのBOストライクをサブスクライブする。"""
        metadata = {}
        for strike in session.strikes:
            metadata[strike.epic] = {
                "strike_price": strike.strike_price,
                "direction": strike.direction,
            }

        self.streamer.subscribe_bo_strikes(
            epics=session.all_epics,
            metadata=metadata,
            session_id=session.session_id,
        )

    def _settle_session(self, session: SessionInfo) -> None:
        """セッション判定結果を outcomes テーブルに記録する。

        判定直前の最終BID/OFFER とセッション中間時点の購入価格を記録。
        """
        if self._db_conn is None:
            return

        logger.info(f"セッション判定結果を記録: {session.session_id}")

        try:
            # 各ストライクの最終ティックを取得
            for strike in session.strikes:
                row = self._db_conn.execute(
                    """
                    SELECT bid, offer, mid_price
                    FROM ticks
                    WHERE session_id = ? AND epic = ?
                    ORDER BY timestamp DESC LIMIT 1
                    """,
                    (session.session_id, strike.epic),
                ).fetchone()

                if row is None:
                    continue

                final_bid = row["bid"]
                final_offer = row["offer"]

                # セッション中間時点の購入価格（entry_offer）
                mid_row = self._db_conn.execute(
                    """
                    SELECT offer
                    FROM ticks
                    WHERE session_id = ? AND epic = ?
                    ORDER BY timestamp
                    LIMIT 1 OFFSET (
                        SELECT COUNT(*) / 2 FROM ticks
                        WHERE session_id = ? AND epic = ?
                    )
                    """,
                    (session.session_id, strike.epic,
                     session.session_id, strike.epic),
                ).fetchone()

                entry_offer = mid_row["offer"] if mid_row else final_offer

                # 判定結果: final_bid >= 50 → 的中の近似判定
                # （正式な settlement_price は別途取得が必要）
                won = 1 if final_bid is not None and final_bid >= 50.0 else 0

                payout_ratio = 100.0 / entry_offer if entry_offer and entry_offer > 0 else None

                self._db_conn.execute(
                    """
                    INSERT OR REPLACE INTO outcomes
                        (session_id, epic, strike_price, direction, won,
                         entry_offer, final_bid, payout_ratio,
                         settlement_price, distance_to_strike)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        session.session_id,
                        strike.epic,
                        strike.strike_price,
                        strike.direction,
                        won,
                        entry_offer,
                        final_bid,
                        payout_ratio,
                        None,  # settlement_price（要別途取得）
                        None,  # distance_to_strike（要算出）
                    ),
                )

            # セッションステータスを更新
            self._db_conn.execute(
                "UPDATE sessions SET status = 'settled' WHERE session_id = ?",
                (session.session_id,),
            )
            self._db_conn.commit()
            logger.info(
                f"判定結果記録完了: {session.session_id} "
                f"({session.n_positions} ポジション)"
            )
        except Exception:
            logger.exception("判定結果記録エラー")

    def _calc_time_to_expiry(self) -> float | None:
        """現在のセッションの判定までの残り秒数を計算する。"""
        if self._current_session is None:
            return None
        try:
            end_str = self._current_session.session_end
            end_dt = datetime.fromisoformat(end_str.replace("Z", "+00:00"))
            now = datetime.now(timezone.utc)
            delta = (end_dt - now).total_seconds()
            return max(0.0, delta)
        except Exception:
            return None

    def close(self) -> None:
        """リソースをクリーンアップする。"""
        if self._db_conn:
            self._db_conn.close()
            self._db_conn = None
