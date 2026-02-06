"""IG Securities REST APIクライアント

trading_ig.IGService をラップし、認証・市場検索・詳細取得を提供する。
"""

from __future__ import annotations

import logging
from dataclasses import dataclass

from trading_ig import IGService

from src.config import StreamConfig

logger = logging.getLogger(__name__)


@dataclass
class MarketInfo:
    """市場情報の軽量データクラス"""

    epic: str
    instrument_name: str
    instrument_type: str
    expiry: str | None = None
    bid: float | None = None
    offer: float | None = None
    market_status: str | None = None


class IGClient:
    """IG Securities REST APIクライアント"""

    def __init__(self, config: StreamConfig) -> None:
        self.config = config
        self.ig_service = IGService(
            username=config.username,
            password=config.password,
            api_key=config.api_key,
            acc_type=config.acc_type.upper(),
            acc_number=config.acc_number or None,
        )
        self._authenticated = False

    def authenticate(self) -> None:
        """REST APIセッションを作成する。"""
        logger.info("IG API 認証を開始...")
        self.ig_service.create_session()
        self._authenticated = True
        logger.info("IG API 認証成功")

    @property
    def is_authenticated(self) -> bool:
        return self._authenticated

    def search_markets(self, search_term: str | None = None) -> list[MarketInfo]:
        """市場を検索し、MarketInfo のリストを返す。

        Args:
            search_term: 検索キーワード。None の場合は config の値を使用。
        """
        self._ensure_authenticated()
        term = search_term or self.config.underlying_search_term
        logger.info(f"市場検索: '{term}'")

        result = self.ig_service.search_markets(term)

        markets = []
        if hasattr(result, "iterrows"):
            # DataFrame
            for _, row in result.iterrows():
                markets.append(MarketInfo(
                    epic=row.get("epic", ""),
                    instrument_name=row.get("instrumentName", ""),
                    instrument_type=row.get("instrumentType", ""),
                    expiry=row.get("expiry"),
                ))
        elif isinstance(result, dict) and "markets" in result:
            for m in result["markets"]:
                markets.append(MarketInfo(
                    epic=m.get("epic", ""),
                    instrument_name=m.get("instrumentName", ""),
                    instrument_type=m.get("instrumentType", ""),
                    expiry=m.get("expiry"),
                ))

        logger.info(f"検索結果: {len(markets)} 件")
        return markets

    def fetch_market_detail(self, epic: str) -> dict:
        """個別マーケットの詳細情報を取得する。

        Returns:
            IG APIの生レスポンス（dict形式）。
        """
        self._ensure_authenticated()
        logger.debug(f"市場詳細取得: {epic}")
        return self.ig_service.fetch_market_by_epic(epic)

    def get_binary_option_markets(
        self, search_term: str | None = None
    ) -> list[MarketInfo]:
        """バイナリーオプション市場のみをフィルタリングして返す。

        instrumentType が 'BINARY' または 'SPRINT_MARKET' の市場を抽出。
        """
        all_markets = self.search_markets(search_term)
        bo_markets = [
            m for m in all_markets
            if m.instrument_type in ("BINARY", "SPRINT_MARKET", "BUNGEES")
            or "binary" in m.instrument_name.lower()
            or "バイナリー" in m.instrument_name
        ]
        logger.info(
            f"バイナリーオプション市場: {len(bo_markets)}/{len(all_markets)} 件"
        )
        return bo_markets

    def _ensure_authenticated(self) -> None:
        if not self._authenticated:
            self.authenticate()
