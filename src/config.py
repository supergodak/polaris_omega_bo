"""polaris_omega_bo 全体設定

ボートレースの polaris_boat_scout/src/neural/config.py を
バイナリーオプション用に適応。
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path

from dotenv import load_dotenv

# プロジェクトルート
PROJECT_ROOT = Path(__file__).resolve().parent.parent
load_dotenv(PROJECT_ROOT / ".env")


# ---------------------------------------------------------------------------
# Streaming / IG API
# ---------------------------------------------------------------------------
@dataclass
class StreamConfig:
    """IG Securities API + ストリーミング設定"""

    # 認証（.env から読み込み）
    api_key: str = field(default_factory=lambda: os.getenv("IG_API_KEY", ""))
    username: str = field(default_factory=lambda: os.getenv("IG_USERNAME", ""))
    password: str = field(default_factory=lambda: os.getenv("IG_PASSWORD", ""))
    acc_type: str = field(default_factory=lambda: os.getenv("IG_ACC_TYPE", "LIVE"))
    acc_number: str = field(default_factory=lambda: os.getenv("IG_ACC_NUMBER", ""))

    # 対象銘柄
    underlying_search_term: str = "Japan 225"

    # 相関銘柄 EPIC（IG APIの実EPICに後で置換）
    correlated_epics: list[str] = field(default_factory=lambda: [
        "IX.D.NASDAQ.IFD.IP",   # ナスダック100
        "CS.D.USDJPY.CFD.IP",   # USD/JPY
    ])

    # ストリーミング制御
    tick_buffer_size: int = 100          # バッチINSERT閾値（行数）
    flush_interval_sec: float = 5.0      # 定期フラッシュ間隔
    reconnect_base_sec: float = 30.0     # 再接続ベース待機時間
    reconnect_max_sec: float = 300.0     # 再接続最大待機時間
    health_check_sec: float = 60.0       # ヘルスチェック間隔

    # EPIC動的ローテーション
    epic_discovery_interval_sec: float = 120.0  # EPIC検索間隔（2分）

    # スプレッド異常検知
    spread_spike_multiplier: float = 3.0  # 通常スプレッドの何倍で異常とみなすか

    # DB
    db_path: str = field(
        default_factory=lambda: str(PROJECT_ROOT / "data" / "db" / "binary_options.db")
    )


# ---------------------------------------------------------------------------
# Model (Sub-phase B)
# ---------------------------------------------------------------------------
@dataclass
class BOModelConfig:
    """バイナリーオプション用 Neural Ranker モデル設定

    polaris_boat_scout の ModelConfig を基に、可変ストライク数対応を追加。
    """

    # Shared Encoder
    d_model: int = 64
    encoder_hidden: int = 128
    encoder_dropout: float = 0.3

    # Strike Position Embedding（LaneEmbedding 代替）
    d_strike: int = 8
    max_positions: int = 32   # 最大ポジション数（14実ポジション + パディング余裕）

    # Self-Attention
    n_heads: int = 4
    n_attention_layers: int = 1
    attention_feedforward: int = 128
    attention_dropout: float = 0.3

    # Head A (Strike Win / EV Score)
    head_a_hidden: int = 32

    # Head B (Resale / EV Deterioration Detection)
    head_b_hidden: int = 32
    head_b_enabled: bool = False  # Phase 2 で有効化

    # 特徴量数（テクニカル18 + 時間5 + ストライク3 + BO価格7 + 相関3 = 36）
    n_features: int = 36


# ---------------------------------------------------------------------------
# Training (Sub-phase B)
# ---------------------------------------------------------------------------
@dataclass
class BOTrainingConfig:
    """訓練設定（polaris_boat_scout の TrainingConfig を継承）"""

    lr: float = 1e-3
    weight_decay: float = 0.01
    warmup_epochs: int = 5
    scheduler_t0: int = 20
    scheduler_t_mult: int = 2
    batch_size: int = 128       # セッション数（ボートレースの256より少ない想定）
    max_epochs: int = 100
    early_stopping_patience: int = 10
    listnet_temperature: float = 1.0
    slippage_loss_weight: float = 0.3
    huber_delta: float = 0.1
    max_grad_norm: float = 1.0
    device: str = "auto"        # "auto" / "mps" / "cpu"
    num_workers: int = 4


# ---------------------------------------------------------------------------
# Data (Sub-phase B)
# ---------------------------------------------------------------------------
@dataclass
class BODataConfig:
    """データパイプライン設定"""

    db_path: str = field(
        default_factory=lambda: str(PROJECT_ROOT / "data" / "db" / "binary_options.db")
    )
    cache_path: str = field(
        default_factory=lambda: str(PROJECT_ROOT / "data" / "cache" / "features_cache.pkl")
    )
    tensor_path: str = field(
        default_factory=lambda: str(PROJECT_ROOT / "data" / "cache" / "neural_train_data.pt")
    )
    dtype: str = "float32"

    # 特徴量カラム（36個）
    feature_columns: list[str] = field(default_factory=lambda: [
        # テクニカル指標 (18)
        "rsi_1min", "rsi_5min", "rsi_15min",
        "macd_signal_1min", "macd_signal_5min", "macd_signal_15min",
        "macd_hist_1min", "macd_hist_5min", "macd_hist_15min",
        "atr_1min", "atr_5min", "atr_15min",
        "bb_width_1min", "bb_width_5min", "bb_width_15min",
        "ma_deviation_1min", "ma_deviation_5min", "ma_deviation_15min",
        # 時間減衰 + Greeks擬似 (5)
        "time_to_expiry_sec", "time_to_expiry_ratio", "time_decay_sqrt",
        "neural_delta", "neural_theta",
        # ストライク関連 (3)
        "distance_to_strike", "distance_to_strike_atr", "direction_flag",
        # BO価格 + 暗黙IV代替 (7)
        "mid_price", "spread", "velocity_10s", "velocity_60s", "acceleration",
        "spread_ratio", "implied_move",
        # 相関銘柄 (3)
        "nasdaq_return_5min", "nasdaq_return_15min", "usdjpy_return_5min",
    ])

    # セッション内（ポジション間）で Z-score 正規化する特徴量
    group_norm_features: list[str] = field(default_factory=lambda: [
        "rsi_1min", "rsi_5min", "rsi_15min",
        "macd_signal_1min", "macd_signal_5min", "macd_signal_15min",
        "macd_hist_1min", "macd_hist_5min", "macd_hist_15min",
        "mid_price", "spread",
        "velocity_10s", "velocity_60s",
        "spread_ratio", "implied_move",
    ])
