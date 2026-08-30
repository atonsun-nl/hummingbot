"""Core implementation for the KuCoin perpetual public raw recorder.

The recorder intentionally stores the received wire JSON before interpreting it.
It reuses the crash-safe hourly writer from the Binance recorder, while keeping
KuCoin token, topic, sequence, and REST snapshot rules venue-specific.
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
from urllib.parse import quote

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
    # Standalone unit tests intentionally put hummingbot/scripts itself on sys.path.
    from _binance_perpetual_raw_recorder_v2_core import (
        CAPTURE_SCHEMA_VERSION,
        STOP_RECORD,
        HourlyGzipJsonlWriter,
        RecorderStats,
        atomic_write_json,
        make_wire_record,
        sha256_bytes,
    )


VENUE = "kucoin_perpetual"
_SYMBOL_RE = re.compile(r"^[A-Z0-9]{5,30}M$")


@dataclass(frozen=True)
class KucoinCaptureSettings:
    symbol: str
    output_root: Path
    venue: str = field(default=VENUE, init=False)
    snapshot_interval_seconds: float = 1800.0
    flush_interval_seconds: float = 5.0
    fsync_interval_seconds: float = 60.0
    gzip_compresslevel: int = 1
    queue_max_records: int = 200_000
    reconnect_min_seconds: float = 1.0
    reconnect_max_seconds: float = 30.0
    rest_timeout_seconds: float = 20.0

    def __post_init__(self) -> None:
        normalized_symbol = self.symbol.upper()
        object.__setattr__(self, "symbol", normalized_symbol)
        object.__setattr__(self, "output_root", Path(self.output_root).expanduser().resolve())
        if not _SYMBOL_RE.fullmatch(normalized_symbol):
            raise ValueError("KuCoin futures symbol must contain uppercase letters/digits and end with M")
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
    def public_token_url(self) -> str:
        return "https://api-futures.kucoin.com/api/v1/bullet-public"

    @property
    def contract_url(self) -> str:
        return f"https://api-futures.kucoin.com/api/v1/contracts/{self.symbol}"

    @property
    def snapshot_url(self) -> str:
        return "https://api-futures.kucoin.com/api/v1/level2/snapshot"

    @property
    def depth_topic(self) -> str:
        return f"/contractMarket/level2:{self.symbol}"

    @property
    def trade_topic(self) -> str:
        return f"/contractMarket/execution:{self.symbol}"


@dataclass(frozen=True)
class KucoinWsBootstrap:
    endpoint: str
    token: str
    ping_interval_seconds: float
    ping_timeout_seconds: float


def parse_public_token_response(payload: Mapping[str, Any]) -> KucoinWsBootstrap:
    if str(payload.get("code")) != "200000":
        raise ValueError(f"KuCoin public-token response code is {payload.get('code')}")
    data = payload.get("data")
    if not isinstance(data, Mapping) or not data.get("token"):
        raise ValueError("KuCoin public-token response is missing data.token")
    servers = data.get("instanceServers")
    if not isinstance(servers, list) or not servers:
        raise ValueError("KuCoin public-token response is missing instanceServers")
    server = next(
        (
            item for item in servers
            if isinstance(item, Mapping)
            and str(item.get("protocol", "websocket")).lower() == "websocket"
            and str(item.get("endpoint", "")).startswith("wss://")
        ),
        None,
    )
    if server is None:
        raise ValueError("KuCoin public-token response has no secure WebSocket server")
    ping_interval_ms = float(server.get("pingInterval", 18_000))
    ping_timeout_ms = float(server.get("pingTimeout", 10_000))
    if ping_interval_ms <= 0 or ping_timeout_ms <= 0:
        raise ValueError("KuCoin WebSocket ping intervals must be positive")
    return KucoinWsBootstrap(
        endpoint=str(server["endpoint"]).rstrip("/"),
        token=str(data["token"]),
        ping_interval_seconds=ping_interval_ms / 1000.0,
        ping_timeout_seconds=ping_timeout_ms / 1000.0,
    )


class KucoinDepthSequenceTracker:
    """Checks the strict sequence chain of the classic Futures L2 topic."""

    def __init__(self) -> None:
        self.last_sequence: Optional[int] = None

    def reset(self) -> None:
        self.last_sequence = None

    def observe(self, sequence: int) -> Optional[dict[str, int | str]]:
        current = int(sequence)
        previous = self.last_sequence
        violation: Optional[dict[str, int | str]] = None
        if previous is not None:
            if current <= previous:
                violation = {
                    "kind": "non_monotonic_update_id",
                    "previous_sequence": previous,
                    "current_sequence": current,
                }
            elif current != previous + 1:
                violation = {
                    "kind": "sequence_gap",
                    "previous_sequence": previous,
                    "current_sequence": current,
                }
        if previous is None or current > previous:
            self.last_sequence = current
        return violation


class KucoinTradeSequenceTracker:
    """Drops no raw data; reports duplicate/out-of-order execution sequences."""

    def __init__(self) -> None:
        self.last_sequence: Optional[int] = None

    def reset(self) -> None:
        self.last_sequence = None

    def observe(self, sequence: int) -> Optional[dict[str, int | str]]:
        current = int(sequence)
        previous = self.last_sequence
        if previous is not None and current <= previous:
            return {
                "kind": "non_monotonic_trade_sequence",
                "previous_sequence": previous,
                "current_sequence": current,
            }
        self.last_sequence = current
        return None


def classify_kucoin_message(payload: Mapping[str, Any]) -> str:
    if payload.get("type") != "message":
        return "ws_control"
    topic = str(payload.get("topic", ""))
    if topic.startswith("/contractMarket/level2:"):
        return "depth"
    if topic.startswith("/contractMarket/execution:"):
        return "trade"
    return "ws_control"


class KucoinPerpetualRawRecorder:
    def __init__(self, settings: KucoinCaptureSettings, logger: Any):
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
        self._depth_tracker = KucoinDepthSequenceTracker()
        self._trade_tracker = KucoinTradeSequenceTracker()
        self._capture_sequence = 0
        self._last_trade_sequence: Optional[int] = None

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
            "depth_topic": self.settings.depth_topic,
            "trade_topic": self.settings.trade_topic,
            "last_trade_sequence": self._last_trade_sequence,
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
        self._writer_task = asyncio.create_task(self.writer.run(self.queue), name="kucoin-raw-writer")
        try:
            async with aiohttp.ClientSession(timeout=timeout) as session:
                self._session = session
                await self._enqueue_control("capture_start", {
                    "settings": {
                        **asdict(self.settings),
                        "output_root": str(self.settings.output_root),
                    },
                    "public_token_url": self.settings.public_token_url,
                    "depth_topic": self.settings.depth_topic,
                    "trade_topic": self.settings.trade_topic,
                })
                await self._capture_contract()
                self._producer_tasks = [
                    asyncio.create_task(self._stream_forever(), name="kucoin-market-capture"),
                    asyncio.create_task(self._snapshot_loop(), name="kucoin-snapshot-capture"),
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
            self.logger.exception("KuCoin raw recorder stopped with a fatal error")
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
                    self.logger.exception("Unable to commit the final KuCoin raw capture part")
            self._session = None
            try:
                self.write_status_file()
            except Exception:
                self.logger.exception("Unable to write final KuCoin recorder status")

    async def _capture_contract(self) -> None:
        assert self._session is not None
        last_error: Optional[Exception] = None
        for attempt in range(1, 6):
            request_sent_at_ns = time.time_ns()
            try:
                async with self._session.get(self.settings.contract_url) as response:
                    raw_text = await response.text()
                    response.raise_for_status()
                payload = json.loads(raw_text)
                if str(payload.get("code")) != "200000" or not isinstance(payload.get("data"), Mapping):
                    raise ValueError("invalid KuCoin contract response")
                instrument = payload["data"]
                if instrument.get("symbol") != self.settings.symbol:
                    raise ValueError(f"KuCoin contract response does not contain {self.settings.symbol}")
                await self._enqueue_control("instrument_contract", {
                    "request_sent_at_ns": request_sent_at_ns,
                    "response_received_at_ns": time.time_ns(),
                    "instrument": dict(instrument),
                    "wire_sha256": sha256_bytes(raw_text.encode("utf-8")),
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
        raise RuntimeError(f"Unable to validate KuCoin instrument after 5 attempts: {last_error}")

    async def _fetch_ws_bootstrap(self) -> KucoinWsBootstrap:
        assert self._session is not None
        async with self._session.post(self.settings.public_token_url) as response:
            raw_text = await response.text()
            response.raise_for_status()
        bootstrap = parse_public_token_response(json.loads(raw_text))
        await self._enqueue_control("ws_bootstrap", {
            "endpoint": bootstrap.endpoint,
            "ping_interval_seconds": bootstrap.ping_interval_seconds,
            "ping_timeout_seconds": bootstrap.ping_timeout_seconds,
            "token_sha256": sha256_bytes(bootstrap.token.encode("utf-8")),
        })
        return bootstrap

    async def _stream_forever(self) -> None:
        assert self._session is not None
        backoff = self.settings.reconnect_min_seconds
        while True:
            connection_id = uuid.uuid4().hex
            message_number = 0
            try:
                bootstrap = await self._fetch_ws_bootstrap()
                url = (
                    f"{bootstrap.endpoint}?token={quote(bootstrap.token, safe='')}"
                    f"&connectId={quote(connection_id, safe='')}"
                )
                await self._enqueue_control("stream_connecting", {
                    "record_type": "kucoin_market",
                    "connection_id": connection_id,
                    "endpoint": bootstrap.endpoint,
                })
                async with self._session.ws_connect(url, autoping=True, max_msg_size=0) as websocket:
                    self.stats.stream_connections["kucoin_market"] += 1
                    self._depth_tracker.reset()
                    # Execution sequence remains monotonic across reconnects. Keep the
                    # tracker state so replayed trades are diagnosed (raw is still kept).
                    self._request_snapshot("market_connection_open")
                    subscriptions = [
                        {
                            "id": uuid.uuid4().hex,
                            "type": "subscribe",
                            "topic": self.settings.depth_topic,
                            "privateChannel": False,
                            "response": True,
                        },
                        {
                            "id": uuid.uuid4().hex,
                            "type": "subscribe",
                            "topic": self.settings.trade_topic,
                            "privateChannel": False,
                            "response": True,
                        },
                    ]
                    for subscription in subscriptions:
                        await websocket.send_json(subscription)
                        await self._enqueue_control("subscription_sent", subscription)
                    await self._enqueue_control("stream_open", {
                        "record_type": "kucoin_market",
                        "connection_id": connection_id,
                        "endpoint": bootstrap.endpoint,
                    })
                    backoff = self.settings.reconnect_min_seconds
                    ping_every = max(5.0, bootstrap.ping_interval_seconds * 0.8)
                    next_ping = time.monotonic() + ping_every
                    while True:
                        timeout = max(0.05, next_ping - time.monotonic())
                        try:
                            message = await asyncio.wait_for(websocket.receive(), timeout=timeout)
                        except asyncio.TimeoutError:
                            ping_payload = {"id": uuid.uuid4().hex, "type": "ping"}
                            await websocket.send_json(ping_payload)
                            await self._enqueue_control("ping_sent", {
                                "connection_id": connection_id,
                                "id": ping_payload["id"],
                            })
                            next_ping = time.monotonic() + ping_every
                            continue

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
                                raise ValueError("KuCoin WebSocket payload is not an object")
                            record_type = classify_kucoin_message(payload)
                        except Exception as exc:
                            self.stats.malformed_messages += 1
                            await self._enqueue_wire_record(
                                record_type="ws_control",
                                stream="kucoin_market",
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

                        stream = str(payload.get("topic") or "kucoin_ws_control")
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

                    raise ConnectionError(f"WebSocket closed with code={websocket.close_code}")
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self.stats.stream_reconnects["kucoin_market"] += 1
                self._request_snapshot("market_connection_interrupted")
                await self._enqueue_control("stream_error", {
                    "record_type": "kucoin_market",
                    "connection_id": connection_id,
                    "error": f"{type(exc).__name__}: {exc}",
                    "retry_seconds": backoff,
                })
                self.logger.warning(
                    f"KuCoin market stream interrupted ({type(exc).__name__}: {exc}); retrying in {backoff:.1f}s"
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
            if payload.get("type") != "message" or payload.get("topic") != self.settings.depth_topic:
                raise ValueError(f"unexpected KuCoin depth topic/type: {payload.get('topic')} {payload.get('type')}")
            data = payload.get("data")
            if not isinstance(data, Mapping) or "sequence" not in data or "change" not in data:
                raise ValueError("KuCoin depth payload is missing data.sequence/change")
            violation = self._depth_tracker.observe(int(data["sequence"]))
            self.stats.last_depth_received_at_ns = received_at_ns
            self.stats.last_depth_event_time_ms = int(data["timestamp"])
            self.stats.last_final_update_id = int(data["sequence"])
            if violation is not None:
                if violation["kind"] == "sequence_gap":
                    self.stats.sequence_gaps += 1
                else:
                    self.stats.non_monotonic_updates += 1
                await self._enqueue_control(str(violation["kind"]), {
                    **violation,
                    "connection_id": connection_id,
                    "message_number": message_number,
                    "event_time_ms": int(data["timestamp"]),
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
            if payload.get("type") != "message" or payload.get("topic") != self.settings.trade_topic:
                raise ValueError(f"unexpected KuCoin trade topic/type: {payload.get('topic')} {payload.get('type')}")
            data = payload.get("data")
            if not isinstance(data, Mapping) or data.get("symbol") != self.settings.symbol:
                raise ValueError("KuCoin trade payload has an unexpected symbol")
            sequence = int(data["sequence"])
            violation = self._trade_tracker.observe(sequence)
            self._last_trade_sequence = max(sequence, self._last_trade_sequence or sequence)
            self.stats.last_trade_received_at_ns = received_at_ns
            self.stats.last_trade_time_ms = int(data["ts"]) // 1_000_000
            if violation is not None:
                self.stats.non_monotonic_updates += 1
                await self._enqueue_control(str(violation["kind"]), {
                    **violation,
                    "connection_id": connection_id,
                    "message_number": message_number,
                    "trade_time_ns": int(data["ts"]),
                })
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self.stats.malformed_messages += 1
            await self._enqueue_control("invalid_trade_payload", {
                "connection_id": connection_id,
                "message_number": message_number,
                "error": f"{type(exc).__name__}: {exc}",
            })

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
                self.logger.warning(f"KuCoin depth snapshot failed ({type(exc).__name__}: {exc}); retrying in 5s")
                await asyncio.sleep(5.0)
                self._request_snapshot("snapshot_retry")

    async def _fetch_snapshot(self, reason: str) -> None:
        assert self._session is not None
        request_sent_at_ns = time.time_ns()
        request_sent_monotonic_ns = time.monotonic_ns()
        params = {"symbol": self.settings.symbol}
        async with self._session.get(self.settings.snapshot_url, params=params) as response:
            raw_text = await response.text()
            response_received_at_ns = time.time_ns()
            response_received_monotonic_ns = time.monotonic_ns()
            response.raise_for_status()
        payload = json.loads(raw_text)
        data = payload.get("data") if isinstance(payload, Mapping) else None
        if str(payload.get("code")) != "200000" or not isinstance(data, Mapping):
            raise ValueError("invalid KuCoin depth snapshot response")
        if "sequence" not in data or not data.get("bids") or not data.get("asks"):
            raise ValueError("KuCoin depth snapshot is missing sequence/bids/asks")
        self._capture_sequence += 1
        record = {
            "capture_schema_version": CAPTURE_SCHEMA_VERSION,
            "record_type": "snapshot",
            "venue": self.settings.venue,
            "symbol": self.settings.symbol,
            "stream": "rest_full_depth",
            "capture_sequence": self._capture_sequence,
            "received_at_ns": response_received_at_ns,
            "received_monotonic_ns": response_received_monotonic_ns,
            "request_sent_at_ns": request_sent_at_ns,
            "request_sent_monotonic_ns": request_sent_monotonic_ns,
            "reason": reason,
            "http_status": response.status,
            "last_update_id": int(data["sequence"]),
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
        received_at_ns = time.time_ns()
        record = {
            "capture_schema_version": CAPTURE_SCHEMA_VERSION,
            "record_type": "control",
            "venue": self.settings.venue,
            "symbol": self.settings.symbol,
            "stream": "recorder_control",
            "capture_sequence": self._capture_sequence,
            "received_at_ns": received_at_ns,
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
