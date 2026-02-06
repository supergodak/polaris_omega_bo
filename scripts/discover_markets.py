#!/usr/bin/env python3
"""IG証券 市場検索ユーティリティ

日経225バイナリーオプションのEPIC一覧を取得し、
ストライク価格・方向・現在値を表示する。

Usage:
    python scripts/discover_markets.py
    python scripts/discover_markets.py --search "Japan 225"
    python scripts/discover_markets.py --all   # BO以外も表示
"""

from __future__ import annotations

import argparse
import logging
import sys
from pathlib import Path

# プロジェクトルートをパスに追加
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.config import StreamConfig
from src.streaming.ig_client import IGClient
from src.streaming.market_discovery import MarketDiscovery


def main() -> None:
    parser = argparse.ArgumentParser(description="IG証券 市場検索")
    parser.add_argument("--search", default=None, help="検索キーワード")
    parser.add_argument("--all", action="store_true", help="全市場を表示")
    parser.add_argument("--verbose", "-v", action="store_true")
    args = parser.parse_args()

    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )

    config = StreamConfig()
    if not config.api_key:
        print("ERROR: .env ファイルに IG_API_KEY が設定されていません。")
        print("  cp .env.example .env  して認証情報を記入してください。")
        sys.exit(1)

    client = IGClient(config)

    print("=" * 60)
    print("IG証券 市場検索")
    print("=" * 60)

    # 認証
    try:
        client.authenticate()
    except Exception as e:
        print(f"ERROR: 認証失敗: {e}")
        sys.exit(1)

    # 全市場検索
    if args.all:
        markets = client.search_markets(args.search)
        print(f"\n検索結果: {len(markets)} 件\n")
        for m in markets:
            print(f"  EPIC: {m.epic}")
            print(f"    名前: {m.instrument_name}")
            print(f"    種類: {m.instrument_type}")
            print(f"    期限: {m.expiry}")
            print()
        return

    # BOマーケット検索
    discovery = MarketDiscovery(client)
    session = discovery.discover_active_sessions(args.search)

    if session is None:
        print("\nアクティブなBOセッションが見つかりません。")
        print("市場時間外の可能性があります。--all オプションで全市場を検索できます。")
        return

    print(f"\nセッション: {session.session_id}")
    print(f"原資産: {session.underlying_instrument}")
    print(f"判定時刻: {session.session_end}")
    print(f"ストライク数: {session.n_strikes}")
    print(f"ポジション数: {session.n_positions}")
    print()

    print("ストライク一覧:")
    print("-" * 60)
    for s in sorted(session.strikes, key=lambda x: (x.strike_price, x.direction)):
        status = s.market_status or "?"
        bid_str = f"{s.bid:.1f}" if s.bid is not None else "---"
        offer_str = f"{s.offer:.1f}" if s.offer is not None else "---"
        print(
            f"  {s.strike_price:>8.0f} {s.direction:<5s}  "
            f"BID={bid_str:>5s}  OFFER={offer_str:>5s}  "
            f"[{status}]  {s.epic}"
        )

    print()
    print(f"全EPIC ({session.n_positions}件):")
    for epic in session.all_epics:
        print(f"  {epic}")


if __name__ == "__main__":
    main()
