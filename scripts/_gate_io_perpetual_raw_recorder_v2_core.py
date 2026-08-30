"""Core implementation for the Gate.io perpetual public raw recorder.

Market WebSocket messages and REST depth snapshots retain their exact wire JSON
and SHA-256 before interpreted fields are used for health checks. The module has
no Hummingbot dependency and reuses the crash-safe Binance hourly writer.
"""

from __future__ import annotations

import asyncio
import json
import random
import re
import time
import uuid
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Mapping, Optional

import aiohttp

try:
    from scripts._binance_perpetual_raw_recorder_v2_core import (
        CAPTURE_SCHEMA_VERSION,
        STOP_RECORD,
        HourlyGzipJsonlWriter,
        RecorderStats,
        atomic_write_json,
        make_wire_record,
        sha256_bytes,
    )
except ModuleNotFoundError as exc:
    if exc.name not in {"scripts", "scripts._binance_perpetual_raw_recorder_v2_core"}:
        raise
    from _binance_perpetual_raw_recorder_v2_core import (  # type: ignore[no-redef]
        CAPTURE_SCHEMA_VERSION,
        STOP_RECORD,
        HourlyGzipJsonlWriter,
        RecorderStats,
        atomic_write_json,
        make_wire_record,
        sha256_bytes,
    )


VENUE = "gate_io_perpetual"
WS_SIZE_DECIMAL_HEADER = {"X-Gate-Size-Decimal": "1"}
_SYMBOL_RE = re.compile(r"^[A-Z0-9]+_[A-Z0-9]+$")


@dataclass(frozen=True)
class GateIoCaptureSettings:
    symbol: str
    output_root: Path
    venue: str = field(default=VENUE, init=False)
    depth_interval_ms: int = 100
    depth_levels: int = 100
    snapshot_interval_seconds: float = 1800.0
    flush_interval_seconds: float = 5.0
    fsync_interval_seconds: float = 60.0
    gzip_compresslevel: int = 1
    queue_max_records: int = 200_000
    reconnect_min_seconds: float = 1.0
    reconnect_max_seconds: float = 30.0
    rest_timeout_seconds: float = 20.0

    def __post_init__(self) -> None:
        normalized_symbol = self.symbol.strip().upper().replace("-", "_")
        object.__setattr__(self, "symbol", normalized_symbol)
        object.__setattr__(self, "output_root", Path(self.output_root).expanduser().resolve())
        if not _SYMBOL_RE.fullmatch(normalized_symbol):
            raise ValueError("Gate.io futures symbol must use BASE_QUOTE form, for example WLD_USDT")
        if self.depth_interval_ms not in (20, 100):
            raise ValueError("Gate.io depth_interval_ms must be 20 or 100")
        if self.depth_levels not in (20, 50, 100):
            raise ValueError("Gate.io depth_levels must be 20, 50, or 100")
        if self.depth_interval_ms == 20 and self.depth_levels != 20:
            raise ValueError("Gate.io 20ms order book updates support only 20 levels")
        if self.snapshot_interval_seconds < 60:
            raise ValueError("snapshot_interval_seconds must be at least 60")
        if self.flush_interval_seconds <= 0:
            raise ValueError("flush_interval_seconds must be positive")
        if self.fsync_interval_seconds < self.flush_interval_seconds:
            raise ValueError("fsync_interval_seconds must be >= flush_interval_seconds")
        if not 1 <= self.gzip_compresslevel <= 9:
            raise ValueError("gzip_compresslevel must be in [1, 9]")
        if self.queue_max_records < 1000:
            raise ValueError("queue_max_records must be at least 1000")
        if self.reconnect_min_seconds <= 0 or self.reconnect_max_seconds < self.reconnect_min_seconds:
            raise ValueError("invalid reconnect bounds")
        if self.rest_timeout_seconds <= 0:
            raise ValueError("rest_timeout_seconds must be positive")

    @property
    def websocket_url(self) -> str:
        return "wss://fx-ws.gateio.ws/v4/ws/usdt"

    @property
    def contract_url(self) -> str:
        return f"https://api.gateio.ws/api/v4/futures/usdt/contracts/{self.symbol}"

    @property
    def snapshot_url(self) -> str:
        return "https://api.gateio.ws/api/v4/futures/usdt/order_book"

    @property
    def depth_channel(self) -> str:
        return "futures.order_book_update"

    @property
    def trade_channel(self) -> str:
        return "futures.trades"

    @property
    def depth_frequency(self) -> str:
        return f"{self.depth_interval_ms}ms"

    @property
    def snapshot_params(self) -> dict[str, str]:
        return {
            "contract": self.symbol,
            "limit": str(self.depth_levels),
            "with_id": "true",
        }


def subscription_messages(settings: GateIoCaptureSettings, timestamp_seconds: int) -> list[dict[str, Any]]:
    return [
        {
            "time": int(timestamp_seconds),
            "channel": settings.depth_channel,
            "event": "subscribe",
            "payload": [settings.symbol, settings.depth_frequency, str(settings.depth_levels)],
        },
        {
            "time": int(timestamp_seconds),
            "channel": settings.trade_channel,
            "event": "subscribe",
            "payload": [settings.symbol],
        },
    ]


def classify_gate_io_message(payload: Mapping[str, Any]) -> str:
    if payload.get("event") != "update":
        return "ws_control"
    channel = payload.get("channel")
    if channel == "futures.order_book_update":
        return "depth"
    if channel == "futures.trades":
        return "trade"
    return "ws_control"


class GateIoDepthSequenceTracker:
    """Checks Gate.io's documented U/u overlap rule inside one connection."""

    def __init__(self) -> None:
        self.last_u: Optional[int] = None

    def reset(self) -> None:
        self.last_u = None

    def observe(self, result: Mapping[str, Any]) -> Optional[dict[str, int | str]]:
        first_update_id = int(result["U"])
        final_update_id = int(result["u"])
        if final_update_id < first_update_id:
            raise ValueError("Gate.io depth event has u < U")

        # Gate.io may explicitly push a complete subscribed-depth replacement.
        # It is a new valid anchor, not an incremental continuity violation.
        if result.get("full") is True:
            self.last_u = final_update_id
            return None

        previous = self.last_u
        violation: Optional[dict[str, int | str]] = None
        if previous is not None:
            if final_update_id <= previous:
                violation = {
                    "kind": "non_monotonic_update_id",
                    "previous_u": previous,
                    "current_U": first_update_id,
                    "current_u": final_update_id,
                }
            elif not first_update_id <= previous + 1 <= final_update_id:
                violation = {
                    "kind": "sequence_gap",
                    "previous_u": previous,
                    "current_U": first_update_id,
                    "current_u": final_update_id,
                }
        if previous is None or final_update_id > previous:
            self.last_u = final_update_id
        return violation


class GateIoPerpetualRawRecorder:
    def __init__(self, settings: GateIoCaptureSettings, logger: Any):
        self.settings = settings
        self.logger = logger
        self.stats = RecorderStats()
        self.queue: asyncio.Queue = asyncio.Queue(maxsize=settings.queue_max_records)
        self.writer = HourlyGzipJsonlWriter(settings, logger)
        self._session: Optional[aiohttp.ClientSession] = None
        self._producer_tasks: list[asyncio.Task] = []
        self._writer_task: Optional[asyncio.Task] = None
        self._snapshot_event = asyncio.Event()
        self._snapshot_reasons: set[str] = set()
        self._depth_tracker = GateIoDepthSequenceTracker()
        self._capture_sequence = 0
        self._initial_snapshot_connection_id: Optional[str] = None

    @property
    def status_path(self) -> Path:
        return self.settings.output_root / self.settings.venue / self.settings.symbol / "capture_status.json"

    def status_document(self) -> dict[str, Any]:
        document = self.stats.to_dict(queue_size=self.queue.qsize(), current_output_path=self.writer.current_path)
        inprogress_files = self.writer.incomplete_files()
        orphan_inprogress_files = [path for path in inprogress_files if path != self.writer.current_path]
        document.update({
            "venue": self.settings.venue,
            "symbol": self.settings.symbol,
            "session_id": self.writer.session_id,
            "websocket_url": self.settings.websocket_url,
            "depth_channel": self.settings.depth_channel,
            "trade_channel": self.settings.trade_channel,
            "depth_interval_ms": self.settings.depth_interval_ms,
            "depth_levels": self.settings.depth_levels,
            "output_root": str(self.settings.output_root),
            "inprogress_files": [str(path) for path in inprogress_files],
            "orphan_inprogress_files": [str(path) for path in orphan_inprogress_files],
            "updated_at_utc": datetime.now(timezone.utc).isoformat(),
        })
        return document

    def write_status_file(self) -> None:
        atomic_write_json(self.status_path, self.status_document())

    async def run(self) -> None:
        timeout = aiohttp.ClientTimeout(total=None, connect=self.settings.rest_timeout_seconds, sock_read=None)
        self._writer_task = asyncio.create_task(self.writer.run(self.queue), name="gate-io-raw-writer")
        try:
            async with aiohttp.ClientSession(timeout=timeout) as session:
                self._session = session
                await self._enqueue_control("capture_start", {
                    "settings": {**asdict(self.settings), "output_root": str(self.settings.output_root)},
                    "websocket_url": self.settings.websocket_url,
                    "contract_url": self.settings.contract_url,
                    "snapshot_url": self.settings.snapshot_url,
                    "websocket_headers": WS_SIZE_DECIMAL_HEADER,
                })
                await self._capture_contract()
                self._producer_tasks = [
                    asyncio.create_task(self._stream_forever(), name="gate-io-market-capture"),
                    asyncio.create_task(self._snapshot_loop(), name="gate-io-snapshot-capture"),
                ]
                watched = [self._writer_task, *self._producer_tasks]
                done, _ = await asyncio.wait(watched, return_when=asyncio.FIRST_EXCEPTION)
                for task in done:
                    if task.cancelled():
                        raise asyncio.CancelledError
                    exception = task.exception()
                    if exception is not None:
                        raise exception
                    raise RuntimeError(f"Capture task ended unexpectedly: {task.get_name()}")
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self.stats.fatal_error = f"{type(exc).__name__}: {exc}"
            self.logger.exception("Gate.io raw recorder stopped with a fatal error")
            raise
        finally:
            for task in self._producer_tasks:
                task.cancel()
            if self._producer_tasks:
                await asyncio.gather(*self._producer_tasks, return_exceptions=True)
            if self._writer_task is not None and not self._writer_task.done():
                try:
                    await self._enqueue_control("capture_stop", {"fatal_error": self.stats.fatal_error})
                    await self.queue.put(STOP_RECORD)
                    await self._writer_task
                except Exception as exc:
                    self.stats.fatal_error = self.stats.fatal_error or f"writer shutdown: {type(exc).__name__}: {exc}"
                    self.logger.exception("Unable to commit the final Gate.io raw capture part")
            self._session = None
            try:
                self.write_status_file()
            except Exception:
                self.logger.exception("Unable to write final Gate.io recorder status")

    async def _capture_contract(self) -> None:
        assert self._session is not None
        last_error: Optional[Exception] = None
        for attempt in range(1, 6):
            request_sent_at_ns = time.time_ns()
            try:
                async with self._session.get(self.settings.contract_url) as response:
                    raw_text = await response.text()
                    response.raise_for_status()
                instrument = json.loads(raw_text)
                if not isinstance(instrument, Mapping) or instrument.get("name") != self.settings.symbol:
                    raise ValueError(f"Gate.io contract response does not contain {self.settings.symbol}")
                if instrument.get("in_delisting") is True:
                    raise ValueError(f"Gate.io contract {self.settings.symbol} is in delisting")
                await self._enqueue_control("instrument_contract", {
                    "request_sent_at_ns": request_sent_at_ns,
                    "response_received_at_ns": time.time_ns(),
                    "instrument": dict(instrument),
                    "wire_sha256": sha256_bytes(raw_text.encode("utf-8")),
                    "raw_json": raw_text,
                })
                return
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                last_error = exc
                await self._enqueue_control("contract_error", {
                    "attempt": attempt,
                    "error": f"{type(exc).__name__}: {exc}",
                })
                if attempt < 5:
                    await asyncio.sleep(min(2 ** attempt, 10))
        raise RuntimeError(f"Unable to validate Gate.io instrument after 5 attempts: {last_error}")

    async def _stream_forever(self) -> None:
        assert self._session is not None
        backoff = self.settings.reconnect_min_seconds
        while True:
            connection_id = uuid.uuid4().hex
            message_number = 0
            try:
                await self._enqueue_control("stream_connecting", {
                    "record_type": "gate_io_market",
                    "connection_id": connection_id,
                    "url": self.settings.websocket_url,
                })
                async with self._session.ws_connect(
                    self.settings.websocket_url,
                    headers=WS_SIZE_DECIMAL_HEADER,
                    heartbeat=30.0,
                    autoping=True,
                    max_msg_size=0,
                ) as websocket:
                    self.stats.stream_connections["gate_io_market"] += 1
                    self._depth_tracker.reset()
                    self._initial_snapshot_connection_id = connection_id
                    messages = subscription_messages(self.settings, int(time.time()))
                    for subscription in messages:
                        await websocket.send_json(subscription)
                        await self._enqueue_control("subscription_sent", subscription)
                    await self._enqueue_control("stream_open", {
                        "record_type": "gate_io_market",
                        "connection_id": connection_id,
                        "url": self.settings.websocket_url,
                    })
                    backoff = self.settings.reconnect_min_seconds

                    async for message in websocket:
                        if message.type not in (aiohttp.WSMsgType.TEXT, aiohttp.WSMsgType.BINARY):
                            if message.type == aiohttp.WSMsgType.ERROR:
                                raise websocket.exception() or ConnectionError("WebSocket error")
                            if message.type in (aiohttp.WSMsgType.CLOSE, aiohttp.WSMsgType.CLOSED):
                                break
                            continue

                        received_at_ns = time.time_ns()
                        received_monotonic_ns = time.monotonic_ns()
                        raw_text = message.data if isinstance(message.data, str) else message.data.decode("utf-8")
                        message_number += 1
                        try:
                            payload = json.loads(raw_text)
                            if not isinstance(payload, Mapping):
                                raise ValueError("Gate.io WebSocket payload is not an object")
                            record_type = classify_gate_io_message(payload)
                        except Exception as exc:
                            self.stats.malformed_messages += 1
                            await self._enqueue_wire_record(
                                record_type="ws_control",
                                stream="gate_io_market",
                                connection_id=connection_id,
                                message_number=message_number,
                                received_at_ns=received_at_ns,
                                received_monotonic_ns=received_monotonic_ns,
                                raw_text=raw_text,
                            )
                            await self._enqueue_control("malformed_wire_json", {
                                "connection_id": connection_id,
                                "message_number": message_number,
                                "error": f"{type(exc).__name__}: {exc}",
                            })
                            continue

                        stream = str(payload.get("channel") or "gate_io_ws_control")
                        await self._enqueue_wire_record(
                            record_type=record_type,
                            stream=stream,
                            connection_id=connection_id,
                            message_number=message_number,
                            received_at_ns=received_at_ns,
                            received_monotonic_ns=received_monotonic_ns,
                            raw_text=raw_text,
                        )
                        if record_type == "depth":
                            await self._observe_depth(payload, connection_id, message_number, received_at_ns)
                        elif record_type == "trade":
                            await self._observe_trade(payload, connection_id, message_number, received_at_ns)
                        else:
                            self._observe_ws_control(payload)

                    raise ConnectionError(f"WebSocket closed with code={websocket.close_code}")
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self.stats.stream_reconnects["gate_io_market"] += 1
                self._initial_snapshot_connection_id = None
                await self._enqueue_control("stream_error", {
                    "record_type": "gate_io_market",
                    "connection_id": connection_id,
                    "error": f"{type(exc).__name__}: {exc}",
                    "retry_seconds": backoff,
                })
                self.logger.warning(
                    f"Gate.io market stream interrupted ({type(exc).__name__}: {exc}); retrying in {backoff:.1f}s"
                )
                await asyncio.sleep(backoff + random.random() * min(backoff, 1.0))
                backoff = min(backoff * 2, self.settings.reconnect_max_seconds)

    async def _observe_depth(
        self,
        payload: Mapping[str, Any],
        connection_id: str,
        message_number: int,
        received_at_ns: int,
    ) -> None:
        try:
            result = payload.get("result")
            if (
                payload.get("event") != "update"
                or payload.get("channel") != self.settings.depth_channel
                or not isinstance(result, Mapping)
                or result.get("s") != self.settings.symbol
                or "U" not in result
                or "u" not in result
                or "b" not in result
                or "a" not in result
                or (
                    result.get("l") is not None
                    and int(result["l"]) != self.settings.depth_levels
                )
            ):
                raise ValueError("unexpected Gate.io depth payload")
            violation = self._depth_tracker.observe(result)
            self.stats.last_depth_received_at_ns = received_at_ns
            self.stats.last_depth_event_time_ms = int(result["t"])
            self.stats.last_final_update_id = int(result["u"])

            if self._initial_snapshot_connection_id == connection_id:
                self._initial_snapshot_connection_id = None
                self._request_snapshot("market_connection_first_depth")

            if violation is not None:
                if violation["kind"] == "sequence_gap":
                    self.stats.sequence_gaps += 1
                else:
                    self.stats.non_monotonic_updates += 1
                await self._enqueue_control(str(violation["kind"]), {
                    **violation,
                    "connection_id": connection_id,
                    "message_number": message_number,
                    "event_time_ms": int(result["t"]),
                })
                self._request_snapshot(str(violation["kind"]))
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self.stats.malformed_messages += 1
            await self._enqueue_control("invalid_depth_payload", {
                "connection_id": connection_id,
                "message_number": message_number,
                "error": f"{type(exc).__name__}: {exc}",
            })

    async def _observe_trade(
        self,
        payload: Mapping[str, Any],
        connection_id: str,
        message_number: int,
        received_at_ns: int,
    ) -> None:
        try:
            result = payload.get("result")
            if (
                payload.get("event") != "update"
                or payload.get("channel") != self.settings.trade_channel
                or not isinstance(result, list)
                or not result
            ):
                raise ValueError("unexpected Gate.io trade payload")
            timestamps = []
            for trade in result:
                if not isinstance(trade, Mapping) or trade.get("contract") != self.settings.symbol:
                    raise ValueError("Gate.io trade has an unexpected contract")
                if "id" not in trade or "price" not in trade or "size" not in trade:
                    raise ValueError("Gate.io trade is missing id/price/size")
                timestamps.append(int(trade["create_time_ms"]))
            self.stats.last_trade_received_at_ns = received_at_ns
            self.stats.last_trade_time_ms = max(timestamps)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self.stats.malformed_messages += 1
            await self._enqueue_control("invalid_trade_payload", {
                "connection_id": connection_id,
                "message_number": message_number,
                "error": f"{type(exc).__name__}: {exc}",
            })

    @staticmethod
    def _observe_ws_control(payload: Mapping[str, Any]) -> None:
        if payload.get("error"):
            raise ConnectionError(f"Gate.io WebSocket error: {payload['error']}")
        if payload.get("event") == "subscribe":
            result = payload.get("result")
            if not isinstance(result, Mapping) or result.get("status") != "success":
                raise ConnectionError(f"Gate.io subscription failed: {payload}")

    def _request_snapshot(self, reason: str) -> None:
        self._snapshot_reasons.add(reason)
        self._snapshot_event.set()

    async def _snapshot_loop(self) -> None:
        next_periodic = time.monotonic() + self.settings.snapshot_interval_seconds
        while True:
            timeout = max(0.0, next_periodic - time.monotonic())
            try:
                await asyncio.wait_for(self._snapshot_event.wait(), timeout=timeout)
                self._snapshot_event.clear()
                reasons = sorted(self._snapshot_reasons)
                self._snapshot_reasons.clear()
                reason = ",".join(reasons) if reasons else "requested"
            except asyncio.TimeoutError:
                reason = "periodic"
            try:
                await self._fetch_snapshot(reason)
                next_periodic = time.monotonic() + self.settings.snapshot_interval_seconds
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self.stats.snapshots_failed += 1
                await self._enqueue_control("snapshot_error", {
                    "reason": reason,
                    "error": f"{type(exc).__name__}: {exc}",
                })
                self.logger.warning(f"Gate.io depth snapshot failed ({type(exc).__name__}: {exc}); retrying in 5s")
                await asyncio.sleep(5.0)
                self._request_snapshot("snapshot_retry")

    async def _fetch_snapshot(self, reason: str) -> None:
        assert self._session is not None
        request_sent_at_ns = time.time_ns()
        request_sent_monotonic_ns = time.monotonic_ns()
        async with self._session.get(self.settings.snapshot_url, params=self.settings.snapshot_params) as response:
            raw_text = await response.text()
            response_received_at_ns = time.time_ns()
            response_received_monotonic_ns = time.monotonic_ns()
            response.raise_for_status()
        payload = json.loads(raw_text)
        if (
            not isinstance(payload, Mapping)
            or "id" not in payload
            or not payload.get("bids")
            or not payload.get("asks")
        ):
            raise ValueError("Gate.io depth snapshot is missing id/bids/asks")
        self._capture_sequence += 1
        record = {
            "capture_schema_version": CAPTURE_SCHEMA_VERSION,
            "record_type": "snapshot",
            "venue": self.settings.venue,
            "symbol": self.settings.symbol,
            "stream": "rest_depth",
            "capture_sequence": self._capture_sequence,
            "received_at_ns": response_received_at_ns,
            "received_monotonic_ns": response_received_monotonic_ns,
            "request_sent_at_ns": request_sent_at_ns,
            "request_sent_monotonic_ns": request_sent_monotonic_ns,
            "reason": reason,
            "http_status": response.status,
            "last_update_id": int(payload["id"]),
            "depth_levels": self.settings.depth_levels,
            "wire_sha256": sha256_bytes(raw_text.encode("utf-8")),
            "raw_json": raw_text,
        }
        await self._enqueue(record)
        self.stats.snapshots_ok += 1
        self.stats.last_snapshot_received_at_ns = response_received_at_ns

    async def _enqueue_wire_record(
        self,
        *,
        record_type: str,
        stream: str,
        connection_id: str,
        message_number: int,
        received_at_ns: int,
        received_monotonic_ns: int,
        raw_text: str,
    ) -> None:
        self._capture_sequence += 1
        record = make_wire_record(
            record_type=record_type,
            symbol=self.settings.symbol,
            stream=stream,
            connection_id=connection_id,
            connection_message_number=message_number,
            capture_sequence=self._capture_sequence,
            received_at_ns=received_at_ns,
            received_monotonic_ns=received_monotonic_ns,
            raw_text=raw_text,
            venue=self.settings.venue,
        )
        await self._enqueue(record)

    async def _enqueue_control(self, event: str, payload: Mapping[str, Any]) -> None:
        self._capture_sequence += 1
        record = {
            "capture_schema_version": CAPTURE_SCHEMA_VERSION,
            "record_type": "control",
            "venue": self.settings.venue,
            "symbol": self.settings.symbol,
            "stream": "recorder_control",
            "capture_sequence": self._capture_sequence,
            "received_at_ns": time.time_ns(),
            "received_monotonic_ns": time.monotonic_ns(),
            "event": event,
            "payload": dict(payload),
        }
        await self._enqueue(record)

    async def _enqueue(self, record: dict[str, Any]) -> None:
        await self.queue.put(record)
        record_type = str(record.get("record_type", "unknown"))
        self.stats.records_enqueued[record_type] += 1
        self.stats.queue_high_watermark = max(self.stats.queue_high_watermark, self.queue.qsize())
