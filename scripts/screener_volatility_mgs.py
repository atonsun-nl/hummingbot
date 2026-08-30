import os
from typing import Dict, List

import pandas as pd
import pandas_ta as ta  # noqa: F401
from pydantic import Field

from hummingbot.client.ui.interface_utils import format_df_for_printout
from hummingbot.connector.connector_base import ConnectorBase
from hummingbot.core.data_type.common import MarketDict
from hummingbot.data_feed.candles_feed.candles_factory import CandlesFactory
from hummingbot.data_feed.candles_feed.data_types import CandlesConfig
from hummingbot.strategy.strategy_v2_base import StrategyV2Base, StrategyV2ConfigBase


class VolatilityScreenerMGSConfig(StrategyV2ConfigBase):
    script_file_name: str = os.path.basename(__file__)
    controllers_config: List[str] = []

    exchange: str = Field(
        default="binance_perpetual",
        json_schema_extra={"prompt": "Exchange (e.g. binance_perpetual): ", "prompt_on_new": True}
    )
    trading_pairs: List[str] = Field(
        default=[
            "BTC-USDT", "ETH-USDT", "SOL-USDT", "BNB-USDT", "XRP-USDT",
            "DOGE-USDT", "ADA-USDT", "AVAX-USDT", "LINK-USDT", "DOT-USDT",
            "WLD-USDT", "SUI-USDT", "PEPE-USDT", "NEAR-USDT", "APT-USDT",
            "ARB-USDT", "OP-USDT", "INJ-USDT", "TIA-USDT", "SEI-USDT",
        ],
        json_schema_extra={"prompt": "Trading pairs (comma separated): ", "prompt_on_new": True}
    )

    # === Фильтры под MultiGridStrike ===
    min_natr: float = Field(
        default=0.45,
        json_schema_extra={"prompt": "Min NATR % for MultigridStrike (e.g. 0.45): ", "prompt_on_new": True}
    )
    max_natr: float = Field(
        default=1.25,
        json_schema_extra={"prompt": "Max NATR % for MultigridStrike (e.g. 1.25): ", "prompt_on_new": True}
    )

    def update_markets(self, markets: MarketDict) -> MarketDict:
        # Только читаем свечи, рынки для торговли не нужны
        return markets


class VolatilityScreenerMGS(StrategyV2Base):
    """
    Volatility Screener, оптимизированный под выбор пар для MultiGridStrike.
    Фильтрует пары по NATR и показывает только подходящие.
    """

    # Настройки свечей
    intervals = ["5m"]                 # 5m лучше для скальпа, чем 3m
    max_records = 500
    natr_length = 14                   # классический NATR
    volatility_interval = 100          # для BB

    # Что показывать
    columns_to_show = [
        "trading_pair",
        "natr",
        "bbands_width_pct",
        "bbands_percentage",
        "close",
        "recommendation"
    ]
    sort_values_by = ["natr"]
    top_n = 30

    # Как часто присылать отчёт (секунды)
    report_interval = 60 * 20          # каждые 20 минут

    def __init__(self, connectors: Dict[str, ConnectorBase], config: VolatilityScreenerMGSConfig):
        super().__init__(connectors, config)
        self.config = config
        self.last_time_reported = 0

        combinations = [
            (pair, interval)
            for pair in config.trading_pairs
            for interval in self.intervals
        ]

        self.candles = {}
        for pair, interval in combinations:
            key = f"{pair}_{interval}"
            candle = CandlesFactory.get_candle(
                CandlesConfig(
                    connector=config.exchange,
                    trading_pair=pair,
                    interval=interval,
                    max_records=self.max_records
                )
            )
            candle.start()
            self.candles[key] = candle

    def on_tick(self):
        # Ждём, пока все свечи будут готовы
        not_ready = [
            key for key, candle in self.candles.items()
            if not candle.ready
        ]
        if not_ready:
            if self.current_timestamp % 30 == 0:  # не спамим
                self.logger().info(f"Waiting candles... still missing: {len(not_ready)}")
            return

        # Периодический отчёт
        if self.current_timestamp - self.last_time_reported >= self.report_interval:
            self.last_time_reported = self.current_timestamp
            report = self.get_formatted_market_analysis()
            self.notify_hb_app(report)
            self.logger().info("\n" + report)

    def on_stop(self):
        for candle in self.candles.values():
            candle.stop()

    def get_market_analysis(self) -> pd.DataFrame:
        rows = []

        for key, candle in self.candles.items():
            df = candle.candles_df.copy()
            if df is None or len(df) < max(self.natr_length, self.volatility_interval) + 5:
                continue

            trading_pair = key.split("_")[0]

            # NATR
            df["natr"] = ta.natr(df["high"], df["low"], df["close"], length=self.natr_length)

            # Bollinger Bands
            df.ta.bbands(length=self.volatility_interval, std=2.0, append=True)
            bb_width_col = f"BBB_{self.volatility_interval}_2.0_2.0"
            bb_pct_col = f"BBP_{self.volatility_interval}_2.0_2.0"

            last = df.iloc[-1]

            natr_val = float(last["natr"]) if pd.notna(last["natr"]) else None
            bb_width = float(last[bb_width_col]) if bb_width_col in df.columns and pd.notna(last[bb_width_col]) else None
            bb_pct = float(last[bb_pct_col]) if bb_pct_col in df.columns and pd.notna(last[bb_pct_col]) else None
            close = float(last["close"])

            # Рекомендация под MultiGridStrike
            recommendation = self._get_recommendation(natr_val)

            rows.append({
                "trading_pair": trading_pair,
                "natr": round(natr_val, 3) if natr_val is not None else None,
                "bbands_width_pct": round(bb_width, 3) if bb_width is not None else None,
                "bbands_percentage": round(bb_pct, 3) if bb_pct is not None else None,
                "close": close,
                "recommendation": recommendation,
            })

        if not rows:
            return pd.DataFrame()

        df_out = pd.DataFrame(rows)
        df_out = df_out.sort_values(by="natr", ascending=False)
        return df_out

    def _get_recommendation(self, natr: float | None) -> str:
        if natr is None:
            return "N/A"

        min_n = self.config.min_natr
        max_n = self.config.max_natr

        if min_n <= natr <= max_n:
            if 0.55 <= natr <= 0.95:
                return "GOOD (ideal)"
            return "OK"
        elif natr < min_n:
            return "LOW vol"
        else:
            return "HIGH vol"

    def get_formatted_market_analysis(self) -> str:
        df = self.get_market_analysis()
        if df.empty:
            return "No data yet..."

        # Полный топ
        full_table = format_df_for_printout(
            df[self.columns_to_show].head(self.top_n),
            table_format="psql"
        )

        # Только подходящие под MultiGridStrike
        mask = df["recommendation"].isin(["GOOD (ideal)", "OK"])
        suitable = df[mask].copy()

        lines = []
        lines.append("=" * 72)
        lines.append(f" VOLATILITY SCREENER for MultiGridStrike | {self.config.exchange}")
        lines.append(f" NATR filter: {self.config.min_natr}% — {self.config.max_natr}%  |  Interval: {self.intervals[0]}")
        lines.append("=" * 72)
        lines.append("")
        lines.append("ALL PAIRS (sorted by NATR):")
        lines.append(full_table)
        lines.append("")

        if suitable.empty:
            lines.append("⚠ No pairs currently fit the NATR range for MultiGridStrike.")
        else:
            lines.append(f"✅ SUITABLE for MultiGridStrike ({len(suitable)} pairs):")
            suitable_table = format_df_for_printout(
                suitable[self.columns_to_show],
                table_format="psql"
            )
            lines.append(suitable_table)
            lines.append("")
            lines.append("Recommended next steps:")
            lines.append("  1. Take top 3–5 pairs from the SUITABLE list")
            lines.append("  2. Run optimization notebook on them")
            lines.append("  3. Backtest + Monte Carlo")
            lines.append("  4. Choose 1–2 pairs for live")

        lines.append("")
        lines.append("=" * 72)
        return "\n".join(lines)

    def format_status(self) -> str:
        if not all(c.ready for c in self.candles.values()):
            ready = sum(1 for c in self.candles.values() if c.ready)
            total = len(self.candles)
            return f"Candles loading... {ready}/{total} ready"

        return self.get_formatted_market_analysis()