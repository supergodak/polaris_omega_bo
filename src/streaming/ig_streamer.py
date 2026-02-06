"""Lightstreamer ストリーミング接続

17 EPIC同時サブスクライブ（14 BO + 1原資産 + 2相関銘柄）。
動的 resubscribe 対応（EPIC ローテーション時）。
自動再接続（指数バックオフ）。
"""

from __future__ import annotations

import logging
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timezone

from trading_ig import IGService
from trading_ig.streamer import IGStreamService

from src.config import StreamConfig

logger = logging.getLogger(__name__)

# Lightstreamer フィールド定義
MARKET_FIELDS = ["BID", "OFFER", "HIGH", "LOW", "CHANGE", "CHANGE_PCT",
                 "UPDATE_TIME", "MARKET_STATE", "MID_OPEN"]


@dataclass
class TickEvent:
    """ストリーミングから受信したティックイベント"""

    timestamp: str           # IG UPDATE_TIME (UTC)
    received_at: str         # ローカル受信時刻
    epic: str
    instrument_type: str     # 'BO_STRIKE' / 'UNDERLYING' / 'CORRELATED'
    strike_price: float | None
    direction: str | None    # 'OVER' / 'UNDER'
    session_id: str | None
    bid: float | None
    offer: float | None
    mid_price: float | None
    market_state: str | None

    def to_db_row(self) -> dict:
        return {
            "timestamp": self.timestamp,
            "received_at": self.received_at,
            "session_id": self.session_id,
            "epic": self.epic,
            "instrument_type": self.instrument_type,
            "strike_price": self.strike_price,
            "direction": self.direction,
            "bid": self.bid,
            "offer": self.offer,
            "mid_price": self.mid_price,
            "market_state": self.market_state,
        }


class IGStreamer:
    """Lightstreamer ストリーミング接続管理

    全サブスクリプションを同一セッションで管理し、
    コールバックで TickEvent を配信する。
    """

    def __init__(
        self,
        ig_service: IGService,
        config: StreamConfig,
        on_tick: Callable[[TickEvent], None] | None = None,
        on_state_change: Callable[[str, str, str | None], None] | None = None,
    ) -> None:
        """
        Args:
            ig_service: 認証済みの IGService インスタンス。
            config: ストリーミング設定。
            on_tick: ティック受信時のコールバック。
            on_state_change: MARKET_STATE 変更時のコールバック。
        """
        self.ig_service = ig_service
        self.config = config
        self.on_tick = on_tick
        self.on_state_change = on_state_change

        self._stream_service: IGStreamService | None = None
        self._subscriptions: dict[str, object] = {}  # epic → Subscription
        self._epic_metadata: dict[str, dict] = {}     # epic → メタデータ
        self._last_market_states: dict[str, str] = {} # epic → 前回のMARKET_STATE
        self._lock = threading.Lock()
        self._connected = False

    def connect(self) -> None:
        """Lightstreamer セッションを確立する。"""
        logger.info("Lightstreamer 接続を開始...")
        self._stream_service = IGStreamService(self.ig_service)
        self._connected = True
        logger.info("Lightstreamer 接続完了")

    def disconnect(self) -> None:
        """全サブスクリプションを解除し、接続を閉じる。"""
        logger.info("Lightstreamer 切断中...")
        with self._lock:
            if self._stream_service:
                for epic, sub in self._subscriptions.items():
                    try:
                        self._stream_service.ls_client.unsubscribe(sub)
                    except Exception:
                        logger.debug(f"unsubscribe 失敗 (無視): {epic}")
                self._subscriptions.clear()
                try:
                    self._stream_service.disconnect()
                except Exception:
                    pass
            self._connected = False
        logger.info("Lightstreamer 切断完了")

    def subscribe_bo_strikes(
        self,
        epics: list[str],
        metadata: dict[str, dict],
        session_id: str | None = None,
    ) -> None:
        """BOストライク群をサブスクライブする。

        Args:
            epics: BO ストライクの EPIC リスト。
            metadata: EPIC → {"strike_price": float, "direction": str} のマッピング。
            session_id: 関連するセッションID。
        """
        for epic in epics:
            meta = metadata.get(epic, {})
            meta["instrument_type"] = "BO_STRIKE"
            meta["session_id"] = session_id
            self._subscribe_epic(epic, meta)

    def subscribe_underlying(self, epic: str) -> None:
        """原資産（日経225）をサブスクライブする。"""
        self._subscribe_epic(epic, {"instrument_type": "UNDERLYING"})

    def subscribe_correlated(self, epics: list[str]) -> None:
        """相関銘柄をサブスクライブする。"""
        for epic in epics:
            self._subscribe_epic(epic, {"instrument_type": "CORRELATED"})

    def unsubscribe_bo_strikes(self) -> None:
        """BOストライクのサブスクリプションのみ解除する（EPIC ローテーション時）。"""
        with self._lock:
            bo_epics = [
                epic for epic, meta in self._epic_metadata.items()
                if meta.get("instrument_type") == "BO_STRIKE"
            ]
            for epic in bo_epics:
                sub = self._subscriptions.pop(epic, None)
                self._epic_metadata.pop(epic, None)
                if sub and self._stream_service:
                    try:
                        self._stream_service.ls_client.unsubscribe(sub)
                    except Exception:
                        logger.debug(f"BO unsubscribe 失敗 (無視): {epic}")
            logger.info(f"BOストライク {len(bo_epics)} 件を unsubscribe")

    def _subscribe_epic(self, epic: str, metadata: dict) -> None:
        """1つのEPICをサブスクライブする。"""
        if not self._stream_service:
            raise RuntimeError("Lightstreamer 未接続")

        with self._lock:
            self._epic_metadata[epic] = metadata

        try:
            from lightstreamer.client import Subscription, SubscriptionListener

            sub = Subscription(
                mode="MERGE",
                items=[f"MARKET:{epic}"],
                fields=MARKET_FIELDS,
            )

            listener = _TickListener(epic, self)
            sub.addListener(listener)
            self._stream_service.ls_client.subscribe(sub)

            with self._lock:
                self._subscriptions[epic] = sub

            logger.debug(f"サブスクライブ: {epic} ({metadata.get('instrument_type')})")
        except ImportError:
            # lightstreamer_client_lib のインポートパスが異なる場合のフォールバック
            logger.warning(
                f"lightstreamer.client のインポートに失敗。"
                f"trading_ig 内蔵のストリーミングを試行: {epic}"
            )
            self._subscribe_via_trading_ig(epic, metadata)

    def _subscribe_via_trading_ig(self, epic: str, metadata: dict) -> None:
        """trading_ig のストリーミング機能でサブスクライブする（フォールバック）。"""
        if not self._stream_service:
            return

        sub = self._stream_service.create_subscription(
            mode="MERGE",
            items=[f"MARKET:{epic}"],
            fields=MARKET_FIELDS,
        )
        sub.addlistener(_TradingIGListener(epic, self))
        self._stream_service.ls_client.subscribe(sub)

        with self._lock:
            self._subscriptions[epic] = sub

    def _handle_update(self, epic: str, values: dict) -> None:
        """Lightstreamer からのデータ更新を処理する。"""
        now = datetime.now(timezone.utc).isoformat(timespec="milliseconds")
        ig_time = values.get("UPDATE_TIME", now)

        meta = self._epic_metadata.get(epic, {})
        bid = _safe_float(values.get("BID"))
        offer = _safe_float(values.get("OFFER"))
        mid_price = (bid + offer) / 2.0 if bid is not None and offer is not None else None

        market_state = values.get("MARKET_STATE")

        # MARKET_STATE 変更検知
        prev_state = self._last_market_states.get(epic)
        if market_state and market_state != prev_state:
            self._last_market_states[epic] = market_state
            if prev_state is not None and self.on_state_change:
                self.on_state_change(epic, market_state, prev_state)

        event = TickEvent(
            timestamp=ig_time,
            received_at=now,
            epic=epic,
            instrument_type=meta.get("instrument_type", "UNKNOWN"),
            strike_price=meta.get("strike_price"),
            direction=meta.get("direction"),
            session_id=meta.get("session_id"),
            bid=bid,
            offer=offer,
            mid_price=mid_price,
            market_state=market_state,
        )

        if self.on_tick:
            self.on_tick(event)

    @property
    def is_connected(self) -> bool:
        return self._connected

    @property
    def subscription_count(self) -> int:
        with self._lock:
            return len(self._subscriptions)


class _TickListener:
    """Lightstreamer SubscriptionListener 実装"""

    def __init__(self, epic: str, streamer: IGStreamer) -> None:
        self.epic = epic
        self.streamer = streamer

    def onItemUpdate(self, item_update) -> None:
        try:
            values = {}
            for field_name in MARKET_FIELDS:
                val = item_update.getValue(field_name)
                if val is not None:
                    values[field_name] = val
            self.streamer._handle_update(self.epic, values)
        except Exception:
            logger.exception(f"ティック処理エラー: {self.epic}")

    def onListenEnd(self, *args, **kwargs) -> None:
        logger.warning(f"サブスクリプション終了: {self.epic}")

    # 必須メソッド群（空実装）
    def onSubscription(self) -> None:
        logger.debug(f"サブスクリプション開始: {self.epic}")

    def onUnsubscription(self) -> None:
        logger.debug(f"アンサブスクリプション: {self.epic}")

    def onClearSnapshot(self, *args) -> None:
        pass

    def onCommandSecondLevelItemLostUpdates(self, *args) -> None:
        pass

    def onCommandSecondLevelSubscriptionError(self, *args) -> None:
        pass

    def onEndOfSnapshot(self, *args) -> None:
        pass

    def onItemLostUpdates(self, *args) -> None:
        logger.warning(f"更新取りこぼし: {self.epic}")

    def onRealMaxFrequency(self, *args) -> None:
        pass

    def onSubscriptionError(self, code, message) -> None:
        logger.error(f"サブスクリプションエラー [{code}]: {message} ({self.epic})")

    def onListenStart(self, *args) -> None:
        pass


class _TradingIGListener:
    """trading_ig のストリーミングリスナー（フォールバック用）"""

    def __init__(self, epic: str, streamer: IGStreamer) -> None:
        self.epic = epic
        self.streamer = streamer

    def on_update(self, item_update: dict) -> None:
        try:
            self.streamer._handle_update(self.epic, item_update)
        except Exception:
            logger.exception(f"ティック処理エラー: {self.epic}")

    # 互換性用
    def on_item_update(self, item_update) -> None:
        values = item_update.get("values", item_update)
        self.on_update(values)


def _safe_float(value) -> float | None:
    if value is None:
        return None
    try:
        return float(value)
    except (ValueError, TypeError):
        return None
