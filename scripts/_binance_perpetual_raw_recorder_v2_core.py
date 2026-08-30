"""Core implementation for the Binance perpetual raw recorder Hummingbot script.

This module deliberately has no dependency on Hummingbot. Keeping the capture,
rotation, and sequence logic here makes it unit-testable and allows the wrapper
script to stay small.
"""

from __future__ import annotations

import asyncio
import gzip
import hashlib
import json
import os
import random
import re
import time
import uuid
from collections import Counter
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Mapping, Optional

import aiohttp


CAPTURE_SCHEMA_VERSION = 1
VENUE = "binance_perpetual"
STOP_RECORD = object()
_SYMBOL_RE = re.compile(r"^[A-Z0-9]{5,30}$")
_VENUE_RE = re.compile(r"^[a-z0-9_]{3,40}$")


def utc_iso_from_ns(timestamp_ns: int) -> str:
    return datetime.fromtimestamp(timestamp_ns / 1_000_000_000, tz=timezone.utc).isoformat()


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as source:
        for chunk in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def atomic_write_json(path: Path, document: Mapping[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f".{path.name}.tmp-{uuid.uuid4().hex}")
    payload = json.dumps(document, ensure_ascii=False, indent=2, allow_nan=False).encode("utf-8")
    try:
        with temporary.open("xb") as output:
            output.write(payload)
            output.flush()
            os.fsync(output.fileno())
        os.replace(temporary, path)
    finally:
        if temporary.exists():
            temporary.unlink()


@dataclass(frozen=True)
class CaptureSettings:
    symbol: str
    output_root: Path
    venue: str = VENUE
    depth_speed_ms: int = 100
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
            raise ValueError("symbol must contain only uppercase A-Z and digits")
        if not _VENUE_RE.fullmatch(self.venue):
            raise ValueError("venue must contain only lowercase a-z, digits, and underscores")
        if self.depth_speed_ms not in (100, 500):
            raise ValueError("depth_speed_ms must be 100 or 500")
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
    def depth_url(self) -> str:
        stream = f"{self.symbol.lower()}@depth@{self.depth_speed_ms}ms"
        return f"wss://fstream.binance.com/public/ws/{stream}"

    @property
    def trade_url(self) -> str:
        return f"wss://fstream.binance.com/market/ws/{self.symbol.lower()}@aggTrade"

    @property
    def snapshot_url(self) -> str:
        return "https://fapi.binance.com/fapi/v1/depth"

    @property
    def exchange_info_url(self) -> str:
        return "https://fapi.binance.com/fapi/v1/exchangeInfo"


@dataclass
class RecorderStats:
    started_at_ns: int = field(default_factory=time.time_ns)
    records_enqueued: Counter = field(default_factory=Counter)
    stream_connections: Counter = field(default_factory=Counter)
    stream_reconnects: Counter = field(default_factory=Counter)
    sequence_gaps: int = 0
    non_monotonic_updates: int = 0
    snapshots_ok: int = 0
    snapshots_failed: int = 0
    malformed_messages: int = 0
    queue_high_watermark: int = 0
    last_depth_received_at_ns: Optional[int] = None
    last_trade_received_at_ns: Optional[int] = None
    last_snapshot_received_at_ns: Optional[int] = None
    last_depth_event_time_ms: Optional[int] = None
    last_trade_time_ms: Optional[int] = None
    last_final_update_id: Optional[int] = None
    fatal_error: Optional[str] = None

    def to_dict(self, *, queue_size: int, current_output_path: Optional[Path]) -> dict[str, Any]:
        return {
            "capture_schema_version": CAPTURE_SCHEMA_VERSION,
            "started_at_ns": self.started_at_ns,
            "started_at_utc": utc_iso_from_ns(self.started_at_ns),
            "records_enqueued": dict(self.records_enqueued),
            "stream_connections": dict(self.stream_connections),
            "stream_reconnects": dict(self.stream_reconnects),
            "sequence_gaps": self.sequence_gaps,
            "non_monotonic_updates": self.non_monotonic_updates,
            "snapshots_ok": self.snapshots_ok,
            "snapshots_failed": self.snapshots_failed,
            "malformed_messages": self.malformed_messages,
            "queue_size": queue_size,
            "queue_high_watermark": self.queue_high_watermark,
            "last_depth_received_at_ns": self.last_depth_received_at_ns,
            "last_trade_received_at_ns": self.last_trade_received_at_ns,
            "last_snapshot_received_at_ns": self.last_snapshot_received_at_ns,
            "last_depth_event_time_ms": self.last_depth_event_time_ms,
            "last_trade_time_ms": self.last_trade_time_ms,
            "last_final_update_id": self.last_final_update_id,
            "current_output_path": str(current_output_path) if current_output_path else None,
            "fatal_error": self.fatal_error,
        }


class DepthSequenceTracker:
    """Monitors a single WebSocket connection without dropping raw messages."""

    def __init__(self) -> None:
        self.last_u: Optional[int] = None

    def reset(self) -> None:
        self.last_u = None

    def observe(self, payload: Mapping[str, Any]) -> Optional[dict[str, int | str]]:
        first_update_id = int(payload["U"])
        final_update_id = int(payload["u"])
        previous_final_update_id = int(payload["pu"])
        if final_update_id < first_update_id:
            raise ValueError("depth event has u < U")

        previous = self.last_u
        violation: Optional[dict[str, int | str]] = None
        if previous is not None:
            if final_update_id <= previous:
                violation = {
                    "kind": "non_monotonic_update_id",
                    "previous_u": previous,
                    "current_U": first_update_id,
                    "current_u": final_update_id,
                    "current_pu": previous_final_update_id,
                }
            elif previous_final_update_id != previous:
                violation = {
                    "kind": "sequence_gap",
                    "previous_u": previous,
                    "current_U": first_update_id,
                    "current_u": final_update_id,
                    "current_pu": previous_final_update_id,
                }
        if previous is None or final_update_id > previous:
            self.last_u = final_update_id
        return violation


def make_wire_record(
    *,
    record_type: str,
    symbol: str,
    stream: str,
    connection_id: str,
    connection_message_number: int,
    capture_sequence: int,
    received_at_ns: int,
    received_monotonic_ns: int,
    raw_text: str,
    venue: str = VENUE,
) -> dict[str, Any]:
    wire_bytes = raw_text.encode("utf-8")
    return {
        "capture_schema_version": CAPTURE_SCHEMA_VERSION,
        "record_type": record_type,
        "venue": venue,
        "symbol": symbol,
        "stream": stream,
        "connection_id": connection_id,
        "connection_message_number": connection_message_number,
        "capture_sequence": capture_sequence,
        "received_at_ns": received_at_ns,
        "received_monotonic_ns": received_monotonic_ns,
        "wire_sha256": sha256_bytes(wire_bytes),
        "raw_json": raw_text,
    }


class HourlyGzipJsonlWriter:
    """Writes crash-visible hourly parts and commits metadata only after close."""

    def __init__(self, settings: CaptureSettings, logger: Any):
        self.settings = settings
        self.logger = logger
        self.session_id = uuid.uuid4().hex[:12]
        self.part_index = 0
        self.current_hour_key: Optional[str] = None
        self.current_inprogress_path: Optional[Path] = None
        self.current_final_path: Optional[Path] = None
        self._raw_file: Optional[Any] = None
        self._gzip_file: Optional[gzip.GzipFile] = None
        self._counts: Counter = Counter()
        self._first_received_at_ns: Optional[int] = None
        self._last_received_at_ns: Optional[int] = None
        self._uncompressed_bytes = 0
        self._last_flush_monotonic = time.monotonic()
        self._last_fsync_monotonic = time.monotonic()
        self.completed_parts: list[Path] = []

    @property
    def current_path(self) -> Optional[Path]:
        return self.current_inprogress_path

    def incomplete_files(self) -> list[Path]:
        venue_root = self.settings.output_root / self.settings.venue / self.settings.symbol
        if not venue_root.exists():
            return []
        return sorted(venue_root.rglob("*.inprogress"))

    async def run(self, queue: asyncio.Queue) -> None:
        while True:
            record = await queue.get()
            try:
                if record is STOP_RECORD:
                    break
                self.write_record(record)
            finally:
                queue.task_done()
        self.close()

    def write_record(self, record: Mapping[str, Any]) -> None:
        received_at_ns = int(record["received_at_ns"])
        record_dt = datetime.fromtimestamp(received_at_ns / 1_000_000_000, tz=timezone.utc)
        hour_key = record_dt.strftime("%Y%m%d_%H")
        if self._gzip_file is None:
            self._open_part(record_dt, hour_key)
        elif self.current_hour_key is not None and hour_key > self.current_hour_key:
            self._finalize_part()
            self._open_part(record_dt, hour_key)

        line = json.dumps(record, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode("utf-8") + b"\n"
        self._gzip_file.write(line)
        self._uncompressed_bytes += len(line)
        self._counts[str(record.get("record_type", "unknown"))] += 1
        self._first_received_at_ns = (
            received_at_ns if self._first_received_at_ns is None else min(self._first_received_at_ns, received_at_ns)
        )
        self._last_received_at_ns = (
            received_at_ns if self._last_received_at_ns is None else max(self._last_received_at_ns, received_at_ns)
        )

        now = time.monotonic()
        if now - self._last_flush_monotonic >= self.settings.flush_interval_seconds:
            self._gzip_file.flush()
            self._raw_file.flush()
            self._last_flush_monotonic = now
        if now - self._last_fsync_monotonic >= self.settings.fsync_interval_seconds:
            self._gzip_file.flush()
            self._raw_file.flush()
            os.fsync(self._raw_file.fileno())
            self._last_fsync_monotonic = now

    def close(self) -> None:
        self._finalize_part()

    def _open_part(self, record_dt: datetime, hour_key: str) -> None:
        day_dir = self.settings.output_root / self.settings.venue / self.settings.symbol / record_dt.strftime("%Y-%m-%d")
        day_dir.mkdir(parents=True, exist_ok=True)
        while True:
            stem = f"{self.settings.symbol}_{hour_key}_{self.session_id}_p{self.part_index:04d}.jsonl.gz"
            final_path = day_dir / stem
            inprogress_path = day_dir / f"{stem}.inprogress"
            self.part_index += 1
            if not final_path.exists() and not inprogress_path.exists():
                break

        raw_file = inprogress_path.open("xb")
        gzip_file = gzip.GzipFile(filename="", mode="wb", compresslevel=self.settings.gzip_compresslevel,
                                  fileobj=raw_file, mtime=0)
        self.current_hour_key = hour_key
        self.current_inprogress_path = inprogress_path
        self.current_final_path = final_path
        self._raw_file = raw_file
        self._gzip_file = gzip_file
        self._counts = Counter()
        self._first_received_at_ns = None
        self._last_received_at_ns = None
        self._uncompressed_bytes = 0
        self._last_flush_monotonic = time.monotonic()
        self._last_fsync_monotonic = time.monotonic()
        self.logger.info(f"Raw capture part opened: {inprogress_path}")

    def _finalize_part(self) -> None:
        if self._gzip_file is None:
            return
        inprogress_path = self.current_inprogress_path
        final_path = self.current_final_path
        try:
            self._gzip_file.close()
            self._raw_file.flush()
            os.fsync(self._raw_file.fileno())
        finally:
            self._raw_file.close()
        os.replace(inprogress_path, final_path)
        metadata = {
            "capture_schema_version": CAPTURE_SCHEMA_VERSION,
            "venue": self.settings.venue,
            "symbol": self.settings.symbol,
            "session_id": self.session_id,
            "file": final_path.name,
            "sha256": sha256_file(final_path),
            "compressed_bytes": final_path.stat().st_size,
            "uncompressed_jsonl_bytes": self._uncompressed_bytes,
            "record_counts": dict(self._counts),
            "first_received_at_ns": self._first_received_at_ns,
            "last_received_at_ns": self._last_received_at_ns,
            "first_received_at_utc": (
                utc_iso_from_ns(self._first_received_at_ns) if self._first_received_at_ns is not None else None
            ),
            "last_received_at_utc": (
                utc_iso_from_ns(self._last_received_at_ns) if self._last_received_at_ns is not None else None
            ),
            "closed_at_utc": datetime.now(timezone.utc).isoformat(),
            "closed_cleanly": True,
        }
        atomic_write_json(final_path.with_suffix(final_path.suffix + ".meta.json"), metadata)
        self.completed_parts.append(final_path)
        self.logger.info(f"Raw capture part committed: {final_path}")
        self.current_hour_key = None
        self.current_inprogress_path = None
        self.current_final_path = None
        self._raw_file = None
        self._gzip_file = None


class BinancePerpetualRawRecorder:
    def __init__(self, settings: CaptureSettings, logger: Any):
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
        self._depth_tracker = DepthSequenceTracker()
        self._capture_sequence = 0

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
            "depth_speed_ms": self.settings.depth_speed_ms,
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
        self._writer_task = asyncio.create_task(self.writer.run(self.queue), name="binance-raw-writer")
        try:
            async with aiohttp.ClientSession(timeout=timeout) as session:
                self._session = session
                await self._enqueue_control("capture_start", {
                    "settings": {
                        **asdict(self.settings),
                        "output_root": str(self.settings.output_root),
                    },
                    "depth_url": self.settings.depth_url,
                    "trade_url": self.settings.trade_url,
                })
                await self._capture_exchange_info()
                self._producer_tasks = [
                    asyncio.create_task(
                        self._stream_forever("depth", self.settings.depth_url), name="binance-depth-capture"
                    ),
                    asyncio.create_task(
                        self._stream_forever("agg_trade", self.settings.trade_url), name="binance-trade-capture"
                    ),
                    asyncio.create_task(self._snapshot_loop(), name="binance-snapshot-capture"),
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
            self.logger.exception("Binance raw recorder stopped with a fatal error")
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
                    self.logger.exception("Unable to commit the final raw capture part")
            self._session = None
            try:
                self.write_status_file()
            except Exception:
                self.logger.exception("Unable to write final raw recorder status")

    async def _capture_exchange_info(self) -> None:
        assert self._session is not None
        last_error: Optional[Exception] = None
        for attempt in range(1, 6):
            request_sent_at_ns = time.time_ns()
            try:
                async with self._session.get(self.settings.exchange_info_url) as response:
                    raw_text = await response.text()
                    response.raise_for_status()
                payload = json.loads(raw_text)
                instrument = next(
                    (item for item in payload.get("symbols", []) if item.get("symbol") == self.settings.symbol), None
                )
                if instrument is None:
                    raise ValueError(f"Symbol {self.settings.symbol} is absent from Binance exchangeInfo")
                if instrument.get("contractType") != "PERPETUAL" or instrument.get("status") != "TRADING":
                    raise ValueError(
                        f"Symbol {self.settings.symbol} is not a trading perpetual: "
                        f"contractType={instrument.get('contractType')} status={instrument.get('status')}"
                    )
                await self._enqueue_control("instrument_contract", {
                    "request_sent_at_ns": request_sent_at_ns,
                    "response_received_at_ns": time.time_ns(),
                    "instrument": instrument,
                })
                return
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                last_error = exc
                await self._enqueue_control("exchange_info_error", {
                    "attempt": attempt,
                    "error": f"{type(exc).__name__}: {exc}",
                })
                if attempt < 5:
                    await asyncio.sleep(min(2 ** attempt, 10))
        raise RuntimeError(f"Unable to validate Binance instrument after 5 attempts: {last_error}")

    async def _stream_forever(self, record_type: str, url: str) -> None:
        assert self._session is not None
        backoff = self.settings.reconnect_min_seconds
        while True:
            connection_id = uuid.uuid4().hex
            message_number = 0
            try:
                await self._enqueue_control("stream_connecting", {
                    "record_type": record_type,
                    "connection_id": connection_id,
                    "url": url,
                })
                async with self._session.ws_connect(
                    url,
                    heartbeat=30.0,
                    autoping=True,
                    max_msg_size=0,
                ) as websocket:
                    self.stats.stream_connections[record_type] += 1
                    if record_type == "depth":
                        self._depth_tracker.reset()
                        self._request_snapshot("depth_connection_open")
                    await self._enqueue_control("stream_open", {
                        "record_type": record_type,
                        "connection_id": connection_id,
                        "url": url,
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
                        except Exception as exc:
                            self.stats.malformed_messages += 1
                            await self._enqueue_wire_record(
                                record_type=record_type,
                                stream=url,
                                connection_id=connection_id,
                                message_number=message_number,
                                received_at_ns=received_at_ns,
                                received_monotonic_ns=received_monotonic_ns,
                                raw_text=raw_text,
                            )
                            await self._enqueue_control("malformed_wire_json", {
                                "record_type": record_type,
                                "connection_id": connection_id,
                                "message_number": message_number,
                                "error": f"{type(exc).__name__}: {exc}",
                            })
                            continue

                        await self._enqueue_wire_record(
                            record_type=record_type,
                            stream=url,
                            connection_id=connection_id,
                            message_number=message_number,
                            received_at_ns=received_at_ns,
                            received_monotonic_ns=received_monotonic_ns,
                            raw_text=raw_text,
                        )
                        if record_type == "depth":
                            await self._observe_depth(payload, connection_id, message_number, received_at_ns)
                        else:
                            self._observe_trade(payload, received_at_ns)

                    raise ConnectionError(f"WebSocket closed with code={websocket.close_code}")
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self.stats.stream_reconnects[record_type] += 1
                if record_type == "depth":
                    self._request_snapshot("depth_connection_interrupted")
                await self._enqueue_control("stream_error", {
                    "record_type": record_type,
                    "connection_id": connection_id,
                    "error": f"{type(exc).__name__}: {exc}",
                    "retry_seconds": backoff,
                })
                self.logger.warning(
                    f"{record_type} stream interrupted ({type(exc).__name__}: {exc}); retrying in {backoff:.1f}s"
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
            if payload.get("e") != "depthUpdate" or payload.get("s") != self.settings.symbol:
                raise ValueError(f"unexpected depth payload e={payload.get('e')} s={payload.get('s')}")
            violation = self._depth_tracker.observe(payload)
            self.stats.last_depth_received_at_ns = received_at_ns
            self.stats.last_depth_event_time_ms = int(payload["E"])
            self.stats.last_final_update_id = int(payload["u"])
            if violation is not None:
                if violation["kind"] == "sequence_gap":
                    self.stats.sequence_gaps += 1
                else:
                    self.stats.non_monotonic_updates += 1
                await self._enqueue_control(str(violation["kind"]), {
                    **violation,
                    "connection_id": connection_id,
                    "message_number": message_number,
                    "event_time_ms": int(payload["E"]),
                    "transaction_time_ms": int(payload["T"]),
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

    def _observe_trade(self, payload: Mapping[str, Any], received_at_ns: int) -> None:
        try:
            if payload.get("e") != "aggTrade" or payload.get("s") != self.settings.symbol:
                raise ValueError(f"unexpected aggTrade payload e={payload.get('e')} s={payload.get('s')}")
            self.stats.last_trade_received_at_ns = received_at_ns
            self.stats.last_trade_time_ms = int(payload["T"])
        except Exception:
            self.stats.malformed_messages += 1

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
                self.logger.warning(f"Depth snapshot failed ({type(exc).__name__}: {exc}); retrying in 5s")
                await asyncio.sleep(5.0)
                self._request_snapshot("snapshot_retry")

    async def _fetch_snapshot(self, reason: str) -> None:
        assert self._session is not None
        request_sent_at_ns = time.time_ns()
        request_sent_monotonic_ns = time.monotonic_ns()
        params = {"symbol": self.settings.symbol, "limit": "1000"}
        async with self._session.get(self.settings.snapshot_url, params=params) as response:
            raw_text = await response.text()
            response_received_at_ns = time.time_ns()
            response_received_monotonic_ns = time.monotonic_ns()
            response.raise_for_status()
        payload = json.loads(raw_text)
        if "lastUpdateId" not in payload or not payload.get("bids") or not payload.get("asks"):
            raise ValueError("depth snapshot is missing lastUpdateId/bids/asks")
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
            "last_update_id": int(payload["lastUpdateId"]),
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
