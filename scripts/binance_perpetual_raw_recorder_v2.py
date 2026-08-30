"""Hummingbot V2 wrapper for synchronized Binance and Gate.io raw capture.

The script does not initialize a connector, place orders, or require API keys.
It connects directly to the public perpetual market-data APIs of both venues.
"""

from __future__ import annotations

import asyncio
import os
import time
from pathlib import Path
from typing import Any, Dict

from pydantic import Field, field_validator

from hummingbot import data_path
from hummingbot.connector.connector_base import ConnectorBase
from hummingbot.core.data_type.common import MarketDict
from hummingbot.strategy.strategy_v2_base import StrategyV2Base, StrategyV2ConfigBase
from scripts._binance_perpetual_raw_recorder_v2_core import (
    BinancePerpetualRawRecorder,
    CaptureSettings,
)
from scripts._gate_io_perpetual_raw_recorder_v2_core import (
    GateIoCaptureSettings,
    GateIoPerpetualRawRecorder,
)


class BinancePerpetualRawRecorderV2Config(StrategyV2ConfigBase):
    script_file_name: str = os.path.basename(__file__)
    symbol: str = Field(
        default="WLDUSDT",
        json_schema_extra={"prompt": "Binance USD-M perpetual symbol (for example WLDUSDT): ", "prompt_on_new": True},
    )
    gate_io_enabled: bool = Field(default=True)
    gate_io_symbol: str = Field(
        default="WLD_USDT",
        json_schema_extra={"prompt": "Gate.io perpetual symbol (for example WLD_USDT): ", "prompt_on_new": True},
    )
    output_dir: str = Field(
        default="mini_directional_v2/raw",
        json_schema_extra={
            "prompt": "Output directory (absolute or relative to Hummingbot data/): ",
            "prompt_on_new": True,
        },
    )
    depth_speed_ms: int = Field(default=100)
    gate_io_depth_interval_ms: int = Field(default=100)
    gate_io_depth_levels: int = Field(default=100)
    snapshot_interval_seconds: float = Field(default=1800.0)
    flush_interval_seconds: float = Field(default=5.0)
    fsync_interval_seconds: float = Field(default=60.0)
    gzip_compresslevel: int = Field(default=1)
    queue_max_records: int = Field(default=200_000)
    reconnect_min_seconds: float = Field(default=1.0)
    reconnect_max_seconds: float = Field(default=30.0)
    rest_timeout_seconds: float = Field(default=20.0)
    status_interval_seconds: float = Field(default=60.0)

    @field_validator("symbol", mode="before")
    @classmethod
    def normalize_binance_symbol(cls, value: str) -> str:
        return str(value).strip().upper().replace("-", "")

    @field_validator("gate_io_symbol", mode="before")
    @classmethod
    def normalize_gate_io_symbol(cls, value: str) -> str:
        return str(value).strip().upper().replace("-", "_")

    @field_validator("depth_speed_ms")
    @classmethod
    def validate_depth_speed(cls, value: int) -> int:
        if value not in (100, 500):
            raise ValueError("depth_speed_ms must be 100 or 500")
        return value

    @field_validator("gate_io_depth_interval_ms")
    @classmethod
    def validate_gate_io_depth_interval(cls, value: int) -> int:
        if value not in (20, 100):
            raise ValueError("gate_io_depth_interval_ms must be 20 or 100")
        return value

    @field_validator("gate_io_depth_levels")
    @classmethod
    def validate_gate_io_depth_levels(cls, value: int) -> int:
        if value not in (20, 50, 100):
            raise ValueError("gate_io_depth_levels must be 20, 50, or 100")
        return value

    @field_validator("status_interval_seconds")
    @classmethod
    def validate_status_interval(cls, value: float) -> float:
        if value < 5:
            raise ValueError("status_interval_seconds must be at least 5")
        return value

    def update_markets(self, markets: MarketDict) -> MarketDict:
        # Public direct WebSockets are intentional. No connector or API keys are required.
        return markets


class BinancePerpetualRawRecorderV2(StrategyV2Base):
    def __init__(self, connectors: Dict[str, ConnectorBase], config: BinancePerpetualRawRecorderV2Config):
        super().__init__(connectors, config)
        self.config = config
        configured_output = Path(config.output_dir).expanduser()
        output_root = configured_output if configured_output.is_absolute() else Path(data_path()) / configured_output
        binance_settings = CaptureSettings(
            symbol=config.symbol,
            output_root=output_root,
            depth_speed_ms=config.depth_speed_ms,
            snapshot_interval_seconds=config.snapshot_interval_seconds,
            flush_interval_seconds=config.flush_interval_seconds,
            fsync_interval_seconds=config.fsync_interval_seconds,
            gzip_compresslevel=config.gzip_compresslevel,
            queue_max_records=config.queue_max_records,
            reconnect_min_seconds=config.reconnect_min_seconds,
            reconnect_max_seconds=config.reconnect_max_seconds,
            rest_timeout_seconds=config.rest_timeout_seconds,
        )
        self.recorders: Dict[str, Any] = {
            "binance_perpetual": BinancePerpetualRawRecorder(settings=binance_settings, logger=self.logger()),
        }
        if config.gate_io_enabled:
            gate_io_settings = GateIoCaptureSettings(
                symbol=config.gate_io_symbol,
                output_root=output_root,
                depth_interval_ms=config.gate_io_depth_interval_ms,
                depth_levels=config.gate_io_depth_levels,
                snapshot_interval_seconds=config.snapshot_interval_seconds,
                flush_interval_seconds=config.flush_interval_seconds,
                fsync_interval_seconds=config.fsync_interval_seconds,
                gzip_compresslevel=config.gzip_compresslevel,
                queue_max_records=config.queue_max_records,
                reconnect_min_seconds=config.reconnect_min_seconds,
                reconnect_max_seconds=config.reconnect_max_seconds,
                rest_timeout_seconds=config.rest_timeout_seconds,
            )
            self.recorders["gate_io_perpetual"] = GateIoPerpetualRawRecorder(
                settings=gate_io_settings,
                logger=self.logger(),
            )

        # Backward-compatible alias for code that inspected the original Binance-only wrapper.
        self.recorder = self.recorders["binance_perpetual"]
        for venue, recorder in self.recorders.items():
            incomplete = recorder.writer.incomplete_files()
            if incomplete:
                self.logger().warning(
                    f"{venue}: found {len(incomplete)} uncommitted .inprogress raw capture file(s). "
                    "They will not be treated as committed data."
                )
        self._recorder_tasks = {
            venue: asyncio.create_task(
                self._run_recorder(venue, recorder),
                name=f"{venue}-raw-recorder-v2",
            )
            for venue, recorder in self.recorders.items()
        }
        self._last_status_write = 0.0
        self._fatal_logged: set[str] = set()
        capture_targets = f"Binance {binance_settings.symbol}"
        if config.gate_io_enabled:
            capture_targets += f", Gate.io {config.gate_io_symbol}"
        self.logger().info(
            f"Starting parallel raw capture: {capture_targets}; "
            f"output={binance_settings.output_root}; Binance depth_speed={binance_settings.depth_speed_ms}ms; "
            f"Gate.io depth={config.gate_io_depth_interval_ms}ms/L{config.gate_io_depth_levels}"
        )

    async def _run_recorder(self, venue: str, recorder: Any) -> None:
        try:
            await recorder.run()
        except asyncio.CancelledError:
            raise
        except Exception:
            # The core stores the exact fatal_error and logs the traceback.
            self.logger().error(f"{venue} raw recorder task stopped; inspect its status and logs")
            return

    def on_tick(self) -> None:
        now = time.time()
        if now - self._last_status_write >= self.config.status_interval_seconds:
            for venue, recorder in self.recorders.items():
                try:
                    recorder.write_status_file()
                except Exception:
                    self.logger().exception(f"Unable to update {venue} raw recorder status file")
            self._last_status_write = now
        for venue, recorder in self.recorders.items():
            if recorder.stats.fatal_error and venue not in self._fatal_logged:
                self.logger().error(
                    f"{venue.upper()} RAW CAPTURE IS NOT RUNNING: {recorder.stats.fatal_error}. "
                    "The other venue may still be recording; inspect status before using cross-venue data."
                )
                self._fatal_logged.add(venue)

    async def on_stop(self):
        active_tasks = [task for task in self._recorder_tasks.values() if not task.done()]
        for task in active_tasks:
            task.cancel()
        if active_tasks:
            await asyncio.gather(*active_tasks, return_exceptions=True)
        for venue, recorder in self.recorders.items():
            try:
                recorder.write_status_file()
            except Exception:
                self.logger().exception(f"Unable to write final {venue} raw recorder status")
        await super().on_stop()

    def format_status(self) -> str:
        lines = ["Binance + Gate.io perpetual raw recorder v2"]
        for venue, recorder in self.recorders.items():
            lines.extend(self._format_recorder_status(venue, recorder.status_document()))
        return "\n".join(lines)

    def _format_recorder_status(self, venue: str, status: Dict[str, Any]) -> list[str]:
        depth_age = self._age_seconds(status.get("last_depth_received_at_ns"))
        trade_age = self._age_seconds(status.get("last_trade_received_at_ns"))
        counts = status["records_enqueued"]
        return [
            f"[{venue}]",
            f"  symbol: {status['symbol']}",
            f"  output root: {status['output_root']}",
            f"  current part: {status['current_output_path']}",
            f"  records: depth={counts.get('depth', 0)}, trade={counts.get('trade', 0)}, "
            f"agg_trade={counts.get('agg_trade', 0)}, snapshot={counts.get('snapshot', 0)}, "
            f"ws_control={counts.get('ws_control', 0)}, control={counts.get('control', 0)}",
            f"  last event age: depth={depth_age}, trade={trade_age}",
            f"  sequence gaps: {status['sequence_gaps']}; non-monotonic: {status['non_monotonic_updates']}",
            f"  snapshots: ok={status['snapshots_ok']}, failed={status['snapshots_failed']}",
            f"  queue: {status['queue_size']} (high watermark {status['queue_high_watermark']})",
            f"  orphan .inprogress parts: {len(status['orphan_inprogress_files'])}",
            f"  fatal error: {status['fatal_error']}",
        ]

    @staticmethod
    def _age_seconds(timestamp_ns):
        if timestamp_ns is None:
            return "n/a"
        return f"{max(0.0, (time.time_ns() - int(timestamp_ns)) / 1_000_000_000):.1f}s"
