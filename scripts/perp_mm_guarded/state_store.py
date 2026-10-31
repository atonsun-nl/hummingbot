"""Ordered schema-v4 snapshots with independent financial and analytic recovery."""

from __future__ import annotations

import asyncio
import hashlib
import json
import math
import os
import tempfile
from dataclasses import dataclass
from decimal import Decimal
from enum import Enum
from pathlib import Path
from typing import Any, Dict, Optional


SCHEMA_VERSION = 4


class StateStoreError(RuntimeError):
    pass


class RecoveryMode(str, Enum):
    NEW = "NEW"
    EXACT_CHECKPOINT = "EXACT_CHECKPOINT"
    COLD_INITIALIZATION = "COLD_INITIALIZATION"
    FINANCIAL_CHECKPOINT = "FINANCIAL_CHECKPOINT"


@dataclass(frozen=True)
class RecoveryResult:
    mode: RecoveryMode
    state: Optional[Dict[str, Any]]
    reason_code: str


def _json_value(value: Any) -> Any:
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, Enum):
        return value.value
    if isinstance(value, dict):
        return {str(key): _json_value(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_json_value(item) for item in value]
    if isinstance(value, set):
        return sorted(_json_value(item) for item in value)
    return value


def canonical_json(payload: Any) -> str:
    return json.dumps(_json_value(payload), ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)


def payload_hash(payload: Any) -> str:
    return hashlib.sha256(canonical_json(payload).encode("utf-8")).hexdigest()


def config_hash(config: object) -> str:
    if hasattr(config, "model_dump"):
        payload = config.model_dump(mode="json")
    elif isinstance(config, dict):
        payload = config
    else:
        payload = vars(config)
    return payload_hash(payload)


class AtomicStateStore:
    def __init__(self, path: str | Path):
        self.path = Path(path)
        self.error: Optional[Exception] = None
        self._pending = None
        self._writer: Optional[asyncio.Task] = None
        self._revision = 0
        self._waiters = []

    def submit(self, state: Dict[str, Any], expected_config_hash: str) -> asyncio.Future:
        """Take ownership of a detached snapshot; acknowledge only durable writes.

        Callers export fresh containers (and replace, never mutate, cached histories).
        No deep traversal or serialization of history occurs in this enqueue path.
        """
        future = asyncio.get_running_loop().create_future()
        if self.error is not None:
            future.set_exception(self.error)
            return future
        self._revision += 1
        self._pending = (self._revision, state, expected_config_hash)
        self._waiters.append((self._revision, future))
        if self._writer is None or self._writer.done():
            self._writer = asyncio.create_task(self._write_pending())
        return future

    async def _write_pending(self) -> None:
        try:
            while self._pending is not None:
                revision, state, config_digest = self._pending
                self._pending = None
                await asyncio.to_thread(self.save, state, config_digest)
                remaining = []
                for requested, future in self._waiters:
                    if requested <= revision:
                        if not future.done():
                            future.set_result(revision)
                    else:
                        remaining.append((requested, future))
                self._waiters = remaining
        except Exception as exc:
            self.error = exc
            self._pending = None
            for _, future in self._waiters:
                if not future.done():
                    future.set_exception(exc)
            self._waiters.clear()

    async def flush(self) -> None:
        if self._writer is not None:
            await asyncio.shield(self._writer)
        if self.error is not None:
            raise StateStoreError(str(self.error)) from self.error

    def save(self, state: Dict[str, Any], expected_config_hash: str) -> None:
        snapshot = dict(state)
        snapshot.pop("snapshot_hash", None)
        snapshot["schema_version"] = SCHEMA_VERSION
        snapshot["config_hash"] = expected_config_hash
        indicator_context = snapshot.get("indicator_context")
        if indicator_context is not None:
            snapshot["indicator_context_hash"] = payload_hash(indicator_context)
        snapshot["snapshot_hash"] = payload_hash(snapshot)
        serialized = canonical_json(snapshot) + "\n"
        self.path.parent.mkdir(parents=True, exist_ok=True)
        temporary_name: Optional[str] = None
        try:
            with tempfile.NamedTemporaryFile(
                mode="w",
                encoding="utf-8",
                dir=self.path.parent,
                prefix=f".{self.path.name}.",
                suffix=".tmp",
                delete=False,
            ) as handle:
                temporary_name = handle.name
                handle.write(serialized)
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(temporary_name, self.path)
            if os.name != "nt":
                directory_fd = os.open(self.path.parent, os.O_RDONLY)
                try:
                    os.fsync(directory_fd)
                finally:
                    os.close(directory_fd)
        except Exception as exc:
            if temporary_name is not None:
                try:
                    os.unlink(temporary_name)
                except FileNotFoundError:
                    pass
            raise StateStoreError(f"failed to save state: {exc}") from exc

    def load_for_recovery(self, expected_config_hash: str, financial_identity: Optional[dict] = None) -> RecoveryResult:
        if not self.path.exists():
            return RecoveryResult(RecoveryMode.NEW, None, "STATE_NOT_FOUND")
        try:
            with self.path.open("r", encoding="utf-8") as handle:
                # Monetary values are strings. Preserve JSON float types for the checksum.
                snapshot = json.load(handle)
        except Exception as exc:
            return RecoveryResult(RecoveryMode.COLD_INITIALIZATION, None, f"STATE_UNREADABLE:{exc}")
        if not isinstance(snapshot, dict):
            return RecoveryResult(RecoveryMode.COLD_INITIALIZATION, None, "STATE_ROOT_NOT_OBJECT")
        stored_snapshot_hash = snapshot.get("snapshot_hash")
        hash_payload = dict(snapshot)
        hash_payload.pop("snapshot_hash", None)
        if stored_snapshot_hash != payload_hash(hash_payload):
            return RecoveryResult(RecoveryMode.COLD_INITIALIZATION, snapshot, "SNAPSHOT_HASH_MISMATCH")
        if snapshot.get("schema_version") not in (3, SCHEMA_VERSION):
            return RecoveryResult(RecoveryMode.COLD_INITIALIZATION, snapshot, "UNSUPPORTED_STATE_SCHEMA")
        stored_identity = snapshot.get("financial_identity")
        if financial_identity is not None:
            if stored_identity is None and snapshot.get("config_hash") != expected_config_hash:
                return RecoveryResult(RecoveryMode.COLD_INITIALIZATION, snapshot, "LEGACY_IDENTITY_UNVERIFIABLE")
            if stored_identity is not None and stored_identity != financial_identity:
                return RecoveryResult(RecoveryMode.COLD_INITIALIZATION, snapshot, "FINANCIAL_IDENTITY_MISMATCH")
        if snapshot.get("config_hash") != expected_config_hash:
            return RecoveryResult(RecoveryMode.FINANCIAL_CHECKPOINT, snapshot, "ANALYTICS_CONFIG_CHANGED")
        valid, reason = self._validate_indicator_context(snapshot)
        if not valid:
            return RecoveryResult(RecoveryMode.FINANCIAL_CHECKPOINT, snapshot, reason)
        return RecoveryResult(RecoveryMode.EXACT_CHECKPOINT, snapshot, "CHECKPOINT_VALID")

    @staticmethod
    def _validate_indicator_context(snapshot: Dict[str, Any]) -> tuple[bool, str]:
        context = snapshot.get("indicator_context")
        if not isinstance(context, dict):
            return False, "REGIME_HISTORY_UNAVAILABLE"
        if snapshot.get("indicator_context_hash") != payload_hash(context):
            return False, "INDICATOR_CONTEXT_HASH_MISMATCH"
        required = {
            "as_of_candle_ts",
            "previous_close",
            "wilder_atr",
            "natr_history",
            "close_history",
            "candle_interval",
            "candles_trading_pair",
            "config_hash",
            "required_natr_history",
            "required_close_history",
        }
        if not required.issubset(context):
            return False, "INDICATOR_CONTEXT_INCOMPLETE"
        if context.get("config_hash") != snapshot.get("config_hash"):
            return False, "INDICATOR_CONTEXT_CONFIG_MISMATCH"
        if context.get("as_of_candle_ts") != snapshot.get("last_processed_candle_ts"):
            return False, "INDICATOR_CONTEXT_TIMESTAMP_MISMATCH"
        natr_history = context.get("natr_history", [])
        close_history = context.get("close_history", [])
        try:
            required_natr = int(context.get("required_natr_history", 0))
            required_close = int(context.get("required_close_history", 0))
        except (TypeError, ValueError):
            return False, "INDICATOR_CONTEXT_INCOMPLETE"
        if (
            context.get("as_of_candle_ts") is None
            or required_natr <= 0
            or required_close <= 0
            or len(natr_history) < required_natr
            or len(close_history) < required_close
        ):
            return False, "INDICATOR_CONTEXT_INCOMPLETE"
        numeric = [context.get("previous_close"), context.get("wilder_atr")]
        numeric.extend(natr_history)
        numeric.extend(close_history)
        try:
            if not numeric or not all(math.isfinite(float(value)) for value in numeric):
                return False, "INDICATOR_CONTEXT_NON_FINITE"
        except (TypeError, ValueError, OverflowError):
            return False, "INDICATOR_CONTEXT_NON_FINITE"
        if (
            float(context["previous_close"]) <= 0
            or float(context["wilder_atr"]) < 0
            or any(float(value) < 0 for value in natr_history)
            or any(float(value) <= 0 for value in close_history)
        ):
            return False, "INDICATOR_CONTEXT_NON_FINITE"
        return True, "CHECKPOINT_VALID"
