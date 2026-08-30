import asyncio
import os
import time
from decimal import Decimal
from typing import Dict, List, Optional, Set, Tuple

from pydantic import Field

from hummingbot.client.config.config_data_types import ClientFieldData
from hummingbot.connector.connector_base import ConnectorBase
from hummingbot.core.utils.async_utils import safe_ensure_future
from hummingbot.data_feed.candles_feed.candles_factory import CandlesFactory, UnsupportedConnectorException
from hummingbot.data_feed.candles_feed.data_types import CandlesConfig, HistoricalCandlesConfig
from hummingbot.strategy.strategy_v2_base import StrategyV2Base, StrategyV2ConfigBase


# Seed pair used only to bootstrap both connectors so they start their network
# and populate the trading-pair symbol map. Must exist on both exchanges.
SEED_PAIR = "BTC-USDT"


class ScanPoolBuilderConfig(StrategyV2ConfigBase):
    script_file_name: str = Field(default_factory=lambda: os.path.basename(__file__))
    candles_config: List[CandlesConfig] = []
    controllers_config: List[str] = []
    markets: Dict[str, Set[str]] = {}

    maker_connector: str = Field(
        default="kucoin",
        client_data=ClientFieldData(
            prompt=lambda e: "Maker connector (volume measured here): ",
            prompt_on_new=True,
        ))
    taker_connector: str = Field(
        default="binance",
        client_data=ClientFieldData(
            prompt=lambda e: "Taker connector (intersected for common pairs): ",
            prompt_on_new=True,
        ))
    quote_asset: str = Field(
        default="USDT",
        client_data=ClientFieldData(
            prompt=lambda e: "Quote asset filter (e.g. USDT): ",
            prompt_on_new=True,
        ))
    min_quote_volume_24h_usd: Decimal = Field(
        default=Decimal("5000000"),
        client_data=ClientFieldData(
            prompt=lambda e: "Min 24h quote volume USD (default 5_000_000): ",
            prompt_on_new=True,
        ))
    max_quote_volume_24h_usd: Decimal = Field(
        default=Decimal("500000000"),
        client_data=ClientFieldData(
            prompt=lambda e: "Max 24h quote volume USD (default 500_000_000): ",
            prompt_on_new=True,
        ))
    check_taker_volume: bool = Field(
        default=True,
        client_data=ClientFieldData(
            prompt=lambda e: "Also require taker exchange volume inside the same range? (true/false): ",
            prompt_on_new=True,
        ))
    output_filename: str = Field(
        default="scan_pool.txt",
        client_data=ClientFieldData(
            prompt=lambda e: "Output filename (will be written to Hummingbot CWD): ",
            prompt_on_new=True,
        ))
    concurrency: int = Field(
        default=8,
        client_data=ClientFieldData(
            prompt=lambda e: "Parallel REST requests (8 is safe): ",
            prompt_on_new=True,
        ))


class ScanPoolBuilder(StrategyV2Base):
    """
    One-shot utility: list trading pairs common to maker & taker exchanges,
    measure 24h quote volume via hourly candles, filter by the configured
    range, print the result and save it to a file for manual copy into
    v2_xemm_*_scanner scan_pairs.

    Usage in Hummingbot CLI:
        start --script scan_pool_builder.py

    Wait ~1-3 minutes (depending on number of pairs and rate limits).
    When it finishes it prints "SCAN COMPLETE" and writes <output_filename>.
    """

    @classmethod
    def init_markets(cls, config: ScanPoolBuilderConfig):
        # Seed pair is enough to start both connectors so we can ask them for
        # the full trading pair list. We never place an order here.
        cls.markets = {
            config.maker_connector: {SEED_PAIR},
            config.taker_connector: {SEED_PAIR},
        }

    def __init__(self, connectors: Dict[str, ConnectorBase], config: ScanPoolBuilderConfig):
        super().__init__(connectors, config)
        self.config: ScanPoolBuilderConfig = config
        self._scan_started: bool = False
        self._scan_finished: bool = False
        self._results: List[Tuple[str, Decimal, Decimal]] = []  # (pair, maker_vol, taker_vol)
        self._status_message: str = "Waiting for connectors to be ready..."

    # ---------------------------------------------------------------- ticks

    def on_tick(self):
        # Kick off the one-shot scan as soon as both connectors are up.
        if self._scan_started:
            return
        if self._is_stop_triggered:
            return
        if not all(c.ready for c in self.connectors.values()):
            return
        self._scan_started = True
        safe_ensure_future(self._run_scan())

    # ------------------------------------------------------------ scan core

    async def _run_scan(self):
        try:
            self._status_message = "Listing all trading pairs on both exchanges..."
            self.logger().info(self._status_message)
            maker_pairs, taker_pairs = await asyncio.gather(
                self.connectors[self.config.maker_connector].all_trading_pairs(),
                self.connectors[self.config.taker_connector].all_trading_pairs(),
            )
            quote = self.config.quote_asset.upper()
            common = sorted(
                p for p in set(maker_pairs) & set(taker_pairs)
                if p.upper().endswith(f"-{quote}")
            )
            self._status_message = (
                f"Found {len(maker_pairs)} maker pairs, {len(taker_pairs)} taker pairs, "
                f"{len(common)} common with quote={quote}. Fetching 24h volume..."
            )
            self.logger().info(self._status_message)

            semaphore = asyncio.Semaphore(max(1, self.config.concurrency))

            async def measure(pair: str) -> Tuple[str, Optional[Decimal], Optional[Decimal]]:
                async with semaphore:
                    maker_vol = await self._fetch_24h_quote_volume(
                        self.config.maker_connector, pair)
                    taker_vol = None
                    if self.config.check_taker_volume:
                        taker_vol = await self._fetch_24h_quote_volume(
                            self.config.taker_connector, pair)
                return pair, maker_vol, taker_vol

            measured = await asyncio.gather(
                *(measure(p) for p in common), return_exceptions=False
            )

            kept: List[Tuple[str, Decimal, Decimal]] = []
            for pair, mv, tv in measured:
                if mv is None:
                    continue
                if not (self.config.min_quote_volume_24h_usd <= mv <= self.config.max_quote_volume_24h_usd):
                    continue
                if self.config.check_taker_volume:
                    if tv is None:
                        continue
                    if not (self.config.min_quote_volume_24h_usd <= tv <= self.config.max_quote_volume_24h_usd):
                        continue
                kept.append((pair, mv, tv if tv is not None else Decimal("0")))

            kept.sort(key=lambda r: r[1], reverse=True)
            self._results = kept
            self._write_output(kept)
            self._status_message = (
                f"SCAN COMPLETE. {len(kept)} pairs match the volume range "
                f"[{self.config.min_quote_volume_24h_usd:,.0f} .. "
                f"{self.config.max_quote_volume_24h_usd:,.0f}]. "
                f"Written to {self.config.output_filename}."
            )
            self.logger().info(self._status_message)
            self._scan_finished = True
        except Exception as e:
            self._status_message = f"Scan failed: {e}"
            self.logger().exception(self._status_message)
            self._scan_finished = True

    async def _fetch_24h_quote_volume(
        self, connector_name: str, trading_pair: str
    ) -> Optional[Decimal]:
        """Return the 24h quote volume in quote asset units, or None on failure.

        Measured as sum(close * volume) over the last 24 hourly candles, which
        works on every exchange regardless of whether it populates the
        `quote_asset_volume` column of its candle feed.
        """
        try:
            feed = CandlesFactory.get_candle(
                CandlesConfig(
                    connector=connector_name,
                    trading_pair=trading_pair,
                    interval="1h",
                    max_records=30,
                )
            )
        except UnsupportedConnectorException:
            self.logger().warning(
                f"{connector_name} has no candle feed in CandlesFactory; "
                "cannot compute volume."
            )
            return None
        except Exception as e:
            self.logger().debug(f"Cannot init candle feed for {connector_name}/{trading_pair}: {e}")
            return None

        try:
            now = int(time.time())
            cfg = HistoricalCandlesConfig(
                connector_name=connector_name,
                trading_pair=trading_pair,
                interval="1h",
                start_time=now - 25 * 3600,
                end_time=now,
            )
            df = await feed.get_historical_candles(cfg)
            if df is None or df.empty:
                return None
            tail = df.tail(24)
            if len(tail) < 12:
                return None
            quote_vol = (tail["close"].astype(float) * tail["volume"].astype(float)).sum()
            return Decimal(str(quote_vol))
        except Exception as e:
            self.logger().debug(
                f"Skip {connector_name}/{trading_pair}: {e.__class__.__name__}: {e}"
            )
            return None
        finally:
            try:
                await feed.stop_network()
            except Exception:
                pass

    # -------------------------------------------------------------- output

    def _write_output(self, rows: List[Tuple[str, Decimal, Decimal]]) -> None:
        pairs_csv = ",".join(p for p, _, _ in rows)
        path = os.path.abspath(self.config.output_filename)
        try:
            with open(path, "w", encoding="utf-8") as f:
                f.write("# Scan pool builder output\n")
                f.write(f"# maker={self.config.maker_connector} taker={self.config.taker_connector} "
                        f"quote={self.config.quote_asset}\n")
                f.write(f"# volume range: {self.config.min_quote_volume_24h_usd:,.0f} .. "
                        f"{self.config.max_quote_volume_24h_usd:,.0f}\n")
                f.write(f"# check_taker_volume={self.config.check_taker_volume}\n")
                f.write(f"# total matched: {len(rows)}\n\n")
                f.write("# Per-pair detail (sorted by maker 24h quote volume desc):\n")
                for pair, mv, tv in rows:
                    if self.config.check_taker_volume:
                        f.write(f"#   {pair:<18} maker_vol={mv:>18,.0f}  taker_vol={tv:>18,.0f}\n")
                    else:
                        f.write(f"#   {pair:<18} maker_vol={mv:>18,.0f}\n")
                f.write("\n# scan_pairs (copy into Hummingbot config):\n")
                f.write(pairs_csv + "\n")
        except Exception as e:
            self.logger().error(f"Could not write output file {path}: {e}")

    # ------------------------------------------------------------ status UI

    def format_status(self) -> str:
        original = super().format_status()
        lines = []
        lines.append("\n" + "=" * 80)
        lines.append("  SCAN POOL BUILDER")
        lines.append("=" * 80)
        lines.append(f"  Maker: {self.config.maker_connector} | "
                     f"Taker: {self.config.taker_connector} | Quote: {self.config.quote_asset}")
        lines.append(
            f"  Volume range: {self.config.min_quote_volume_24h_usd:,.0f} .. "
            f"{self.config.max_quote_volume_24h_usd:,.0f} "
            f"(check_taker={self.config.check_taker_volume})"
        )
        lines.append(f"  Status: {self._status_message}")

        if self._results:
            lines.append(f"\n  MATCHED PAIRS ({len(self._results)}):")
            if self.config.check_taker_volume:
                lines.append(
                    f"  {'#':<4} {'Pair':<18} {'Maker 24h vol':>18} {'Taker 24h vol':>18}"
                )
            else:
                lines.append(f"  {'#':<4} {'Pair':<18} {'Maker 24h vol':>18}")
            for i, (pair, mv, tv) in enumerate(self._results[:50], 1):
                if self.config.check_taker_volume:
                    lines.append(f"  {i:<4} {pair:<18} {mv:>18,.0f} {tv:>18,.0f}")
                else:
                    lines.append(f"  {i:<4} {pair:<18} {mv:>18,.0f}")
            if len(self._results) > 50:
                lines.append(f"  ... (+{len(self._results) - 50} more, see {self.config.output_filename})")

            lines.append("\n  scan_pairs (ready to paste):")
            pairs_csv = ",".join(p for p, _, _ in self._results)
            # Wrap every 6 pairs per visual line for readability.
            pieces = pairs_csv.split(",")
            for i in range(0, len(pieces), 6):
                lines.append("    " + ",".join(pieces[i:i + 6]))

        lines.append("=" * 80 + "\n")
        return original + "\n".join(lines)
