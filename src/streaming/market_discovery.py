"""EPIC検索・ストライク価格一覧取得（常駐監視モード対応）

監査指摘#1: EPICは回号（2時間）ごとに全て無効→新規生成される。
market_discovery を常駐プロセスとして動作させ、回号切り替わり時に
自動的に新EPIC を検索し、ストリーミングのサブスクリプションを更新する。
"""

from __future__ import annotations

import json
import logging
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone

from src.streaming.ig_client import IGClient, MarketInfo

logger = logging.getLogger(__name__)


@dataclass
class StrikeInfo:
    """個別ストライク（ポジション）情報"""

    epic: str
    strike_price: float
    direction: str  # "OVER" or "UNDER"
    instrument_name: str = ""
    bid: float | None = None
    offer: float | None = None
    market_status: str | None = None


@dataclass
class SessionInfo:
    """BOセッション（回号）情報"""

    session_id: str
    underlying_instrument: str
    session_start: str  # ISO 8601
    session_end: str    # ISO 8601（判定時刻）
    strikes: list[StrikeInfo] = field(default_factory=list)

    @property
    def n_strikes(self) -> int:
        """ユニークなストライク価格の数"""
        return len({s.strike_price for s in self.strikes})

    @property
    def n_positions(self) -> int:
        """全ポジション数（ストライク × OVER/UNDER）"""
        return len(self.strikes)

    @property
    def strike_prices(self) -> list[float]:
        return sorted({s.strike_price for s in self.strikes})

    @property
    def all_epics(self) -> list[str]:
        return [s.epic for s in self.strikes]

    def to_db_row(self) -> dict:
        return {
            "session_id": self.session_id,
            "underlying_instrument": self.underlying_instrument,
            "session_start": self.session_start,
            "session_end": self.session_end,
            "n_strikes": self.n_strikes,
            "n_positions": self.n_positions,
            "strike_prices": json.dumps(self.strike_prices),
            "epics": json.dumps(self.all_epics),
            "status": "active",
        }


class MarketDiscovery:
    """日経225バイナリーオプションのEPIC検索・管理

    常駐監視モード: discover_active_sessions() を定期呼び出しし、
    新しい回号のEPICを自動検出する。
    """

    def __init__(self, ig_client: IGClient) -> None:
        self.ig_client = ig_client
        self._current_session: SessionInfo | None = None
        self._last_discovery_time: float = 0.0

    @property
    def current_session(self) -> SessionInfo | None:
        return self._current_session

    def discover_active_sessions(
        self, search_term: str | None = None
    ) -> SessionInfo | None:
        """現在アクティブなBOセッションを検索し、ストライク情報を返す。

        Returns:
            SessionInfo（アクティブなセッションがある場合）、なければ None。
        """
        self._last_discovery_time = time.time()

        try:
            bo_markets = self.ig_client.get_binary_option_markets(search_term)
        except Exception:
            logger.exception("BO市場検索に失敗")
            return None

        if not bo_markets:
            logger.warning("アクティブなBOマーケットが見つかりません")
            return None

        # 各EPICの詳細を取得してストライク情報を構築
        strikes: list[StrikeInfo] = []
        session_end = ""
        underlying = ""

        for market in bo_markets:
            try:
                detail = self.ig_client.fetch_market_detail(market.epic)
                strike_info = self._parse_market_detail(market, detail)
                if strike_info:
                    strikes.append(strike_info)

                    # セッション情報を抽出（最初の1件から）
                    if not session_end:
                        session_end, underlying = self._extract_session_info(detail)

            except Exception:
                logger.warning(f"市場詳細取得失敗: {market.epic}", exc_info=True)
                continue

            # API レート制限対策: 100ms間隔
            time.sleep(0.1)

        if not strikes:
            logger.warning("有効なストライク情報が取得できませんでした")
            return None

        # セッションID生成（判定時刻ベース）
        now = datetime.now(timezone.utc).isoformat()
        session_id = f"BO_{session_end.replace(':', '').replace('-', '').replace('T', '_')[:15]}"
        if not session_end:
            session_id = f"BO_{now.replace(':', '').replace('-', '')[:15]}"
            session_end = now

        session = SessionInfo(
            session_id=session_id,
            underlying_instrument=underlying or "JAPAN225",
            session_start=now,
            session_end=session_end,
            strikes=strikes,
        )

        old_session = self._current_session
        self._current_session = session

        if old_session and old_session.session_id != session.session_id:
            logger.info(
                f"セッション切り替え: {old_session.session_id} → {session.session_id}"
            )
        logger.info(
            f"セッション検出: {session.session_id} "
            f"({session.n_strikes}ストライク, {session.n_positions}ポジション)"
        )
        return session

    def has_session_changed(self, new_session: SessionInfo | None) -> bool:
        """現在のセッションから切り替わったか判定する。"""
        if new_session is None:
            return False
        if self._current_session is None:
            return True
        return self._current_session.session_id != new_session.session_id

    def _parse_market_detail(
        self, market: MarketInfo, detail: dict
    ) -> StrikeInfo | None:
        """市場詳細レスポンスからStrikeInfoを抽出する。

        IG APIのレスポンス形式はバイナリー商品によって異なるため、
        柔軟にパースする。
        """
        # 名前からストライク価格と方向を推測
        name = market.instrument_name or ""
        strike_price = self._extract_strike_price(name, detail)
        direction = self._extract_direction(name)

        if strike_price is None:
            logger.debug(f"ストライク価格を特定できません: {name}")
            return None

        # スナップショット価格
        snapshot = {}
        if isinstance(detail, dict):
            snapshot = detail.get("snapshot", {})
        elif hasattr(detail, "get"):
            snapshot = detail.get("snapshot", {})

        return StrikeInfo(
            epic=market.epic,
            strike_price=strike_price,
            direction=direction,
            instrument_name=name,
            bid=self._safe_float(snapshot.get("bid")),
            offer=self._safe_float(snapshot.get("offer")),
            market_status=snapshot.get("marketStatus"),
        )

    def _extract_strike_price(self, name: str, detail: dict) -> float | None:
        """商品名またはAPIレスポンスからストライク価格を抽出する。

        例: "Japan 225 38500 Over" → 38500.0
        """
        import re

        # 名前から数値を抽出（5桁以上の数字 = ストライク価格候補）
        numbers = re.findall(r"\b(\d{4,6}(?:\.\d+)?)\b", name)
        for num_str in numbers:
            val = float(num_str)
            if 20000 <= val <= 50000:  # 日経225の現実的な範囲
                return val

        # detail から直接取得を試みる
        if isinstance(detail, dict):
            instrument = detail.get("instrument", {})
            if isinstance(instrument, dict):
                strike = instrument.get("strikePrice")
                if strike is not None:
                    return float(strike)

        return None

    def _extract_direction(self, name: str) -> str:
        """商品名から OVER/UNDER を判定する。"""
        name_lower = name.lower()
        if "under" in name_lower or "below" in name_lower or "下" in name_lower:
            return "UNDER"
        return "OVER"  # デフォルトはOVER

    def _extract_session_info(self, detail: dict) -> tuple[str, str]:
        """APIレスポンスからセッション終了時刻と原資産名を抽出する。"""
        session_end = ""
        underlying = ""

        if isinstance(detail, dict):
            instrument = detail.get("instrument", {})
            if isinstance(instrument, dict):
                session_end = instrument.get("expiry", "")
                underlying = instrument.get("marketId", "")

        return session_end, underlying

    @staticmethod
    def _safe_float(value) -> float | None:
        if value is None:
            return None
        try:
            return float(value)
        except (ValueError, TypeError):
            return None
