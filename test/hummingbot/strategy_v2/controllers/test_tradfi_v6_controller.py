"""Native Hummingbot V2 offline smoke & integration tests for TradFiV6Controller (V70-B, T19/T20).

Uses REAL Hummingbot V2 classes (ControllerBase, ControllerConfigBase, CreateExecutorAction,
StopExecutorAction, OrderExecutorConfig, PositionExecutorConfig, PositionAction.CLOSE,
PositionMode.ONEWAY) and REAL cryptographically verified synthetic V70 packages (zero mocks of
load_verified_v6_package, zero network, zero API keys, zero real orders, zero real reserves).
"""

from __future__ import annotations

import asyncio
import json
import pickle
import shutil
import sys
import tempfile
from decimal import Decimal
from pathlib import Path
from test.isolated_asyncio_wrapper_test_case import IsolatedAsyncioWrapperTestCase
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, PropertyMock, patch

import pandas as pd
import yaml

_QL_ROOT = Path(__file__).resolve().parents[5] / "quants-lab" / "ML" / "TradeFi_XGboost"
if str(_QL_ROOT) not in sys.path:
    sys.path.insert(0, str(_QL_ROOT))

from tradfi.config import V6_SCHEMA, canonical_hash, file_hash  # noqa: E402
from tradfi.controller import SharedRequestBudget  # noqa: E402
from tradfi.export_v6 import EXPORT_SCHEMA, FORECAST_PACKAGE_TYPE, TRADING_PACKAGE_TYPE  # noqa: E402

from controllers.generic.tradfi_v6_controller import TradFiV6Controller, TradFiV6ControllerConfig  # noqa: E402
from hummingbot.core.data_type.common import (  # noqa: E402
    MarketDict,
    PositionAction,
    PositionMode,
    PositionSide,
    TradeType,
)
from hummingbot.data_feed.market_data_provider import MarketDataProvider  # noqa: E402
from hummingbot.strategy.strategy_v2_base import StrategyV2ConfigBase  # noqa: E402
from hummingbot.strategy_v2.controllers.controller_base import ControllerBase, ControllerConfigBase  # noqa: E402
from hummingbot.strategy_v2.executors.order_executor.data_types import (  # noqa: E402
    ExecutionStrategy,
    OrderExecutorConfig,
)
from hummingbot.strategy_v2.executors.position_executor.data_types import PositionExecutorConfig  # noqa: E402
from hummingbot.strategy_v2.executors.position_executor.position_executor import PositionExecutor  # noqa: E402
from hummingbot.strategy_v2.models.executor_actions import CreateExecutorAction, StopExecutorAction  # noqa: E402
from hummingbot.strategy_v2.models.executors import CloseType  # noqa: E402


def _write_json(path: Path, payload: dict) -> dict:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, sort_keys=True, indent=2))
    return {"sha256": file_hash(path), "bytes": path.stat().st_size}


def _write_pickle(path: Path, payload: dict) -> dict:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("wb") as stream:
        pickle.dump(payload, stream)
    return {"sha256": file_hash(path), "bytes": path.stat().st_size}


def _extreme_predictor(primary_group: dict, events: pd.DataFrame, features: pd.DataFrame) -> pd.DataFrame:
    """Synthetic extreme continuation predictor to verify FORECAST_ONLY emits zero actions."""
    rows = []
    for ev_id in events["event_id"]:
        for spec in primary_group["outputs"]:
            oid = str(spec["output_id"])
            if oid.startswith("M5:"):
                val = 0.9999
            elif oid.startswith(("M6:hit_by_", "M6:return_by_")):
                val = 0.9999 if oid == "M6:hit_by_60" else 0.95
            else:
                val = 9.9
            rows.append({
                "event_id": ev_id,
                "output_id": oid,
                "raw_forecast": val,
                "calibrated_forecast": val,
                "forecast": val,
                "prediction_status": "VALID",
                "calibration_status": "UNCALIBRATED",
            })
    return pd.DataFrame(rows)


def _build_verified_synthetic_v70_package(
    root: Path,
    *,
    package_mode: str = "FORECAST_ONLY",
    holdout_status: str = "CONFIRMED",
    confirmed: bool = True,
    execution_authorized: bool | None = None,
    symbols: list[str] | None = None,
    outputs_spec: list[dict] | None = None,
    selected_policy: str = "ALL_FIXED",
    exit_policy_overrides: dict | None = None,
    execution_scenario_overrides: dict | None = None,
    selected_candidate_id: str = "xgboost:I",
) -> tuple[Path, Path, str]:
    """Build a real SHA-256-verified synthetic V70 package + pinned accepted manifest."""
    if execution_authorized is None:
        execution_authorized = package_mode == "TRADING"
    symbols = symbols or ["CLUSDT", "NVDAUSDT"]
    family_id = "synth_v70b_family"
    freeze_run_id = "v68_synth"
    holdout_run_id = "v69_synth"
    feature_cols = ["f1", "f2"]
    feature_schema_hash = canonical_hash(feature_cols)
    outputs_spec = outputs_spec or [
        {"output_id": "M2:mean"},
        {"output_id": "M5:d1"},
        {"output_id": "M6:hit_by_60"},
    ]
    calibrators = {o["output_id"]: {"method": "none"} for o in outputs_spec}
    unit_hashes = {o["output_id"]: f"uh_{o['output_id']}" for o in outputs_spec}
    models_payload = {
        "groups": {
            f"fold4/{selected_candidate_id}": {
                "feature_columns": feature_cols,
                "feature_schema_hash": feature_schema_hash,
                "outputs": outputs_spec,
                "units": {
                    o["output_id"]: {"calibration": {"method": "none"}, "input_hash": unit_hashes[o["output_id"]]}
                    for o in outputs_spec
                },
            }
        }
    }

    pkg_dir = root / f"v70_{package_mode.lower()}" / "package"
    pkg_dir.mkdir(parents=True, exist_ok=True)
    files: dict[str, dict] = {}

    files["models/models.pkl"] = _write_pickle(pkg_dir / "models/models.pkl", models_payload)
    files["models/models_index.json"] = _write_json(pkg_dir / "models/models_index.json", {"synthetic": True})
    files["models/training_plan.json"] = _write_json(pkg_dir / "models/training_plan.json", {"synthetic": True})

    exec_info = None
    if package_mode == "TRADING":
        exec_hashes = {}
        for name in ("exit_selections.json", "exit_metrics.json", "exit_H5.json", "exit_forecast_decisions.json"):
            info = _write_json(pkg_dir / f"execution_policy/{name}", {"synthetic": True, "name": name})
            files[f"execution_policy/{name}"] = info
            exec_hashes[name] = info["sha256"]
        exec_policy = {"prediction_ttl_ms": 2000}
        if exit_policy_overrides:
            exec_policy.update(exit_policy_overrides)
        exec_profile = {"entry_deadline_ms": 2000}
        if execution_scenario_overrides:
            exec_profile["scenarios"] = execution_scenario_overrides
        exec_info = {
            "run_id": "v67_synth",
            "manifest_hash": "v67_mh",
            "exit_hash": "v67_eh",
            "profile_hash": "v67_ph",
            "execution_quality": "SYNTHETIC_VERIFIED",
            "real_net_status": "SYNTHETIC_TEST",
            "policy_admitted": True,
            "exit_policy": exec_policy,
            "execution_profile": exec_profile,
            "selections": [{"fold_id": "fold4", "candidate_id": selected_candidate_id, "selected_policy": selected_policy}],
            "artifact_hashes": exec_hashes,
        }

    is_trading = package_mode == "TRADING"
    freeze_plan = {
        "family_id": family_id,
        "symbols": symbols,
        "freeze_mode": "TRADING_CANDIDATE" if is_trading else "FORECAST_ONLY",
        "confirming_eligible": is_trading,
        "dataset_kind": "market" if is_trading else "synthetic",
        "technical_subset": False,
        "models": {
            "v65_final_fit": {
                "run_id": "v65_synth",
                "selected_candidate_id": selected_candidate_id,
                "final_fold_id": "fold4",
                "feature_columns": feature_cols,
                "feature_schema_hash": feature_schema_hash,
                "feature_masks": {"f1": True, "f2": True},
                "calibrators": calibrators,
                "unit_input_hashes": unit_hashes,
                "artifact_hashes": {
                    "models.pkl": files["models/models.pkl"]["sha256"],
                    "models_index.json": files["models/models_index.json"]["sha256"],
                    "training_plan.json": files["models/training_plan.json"]["sha256"],
                },
            }
        },
        "m1_control": {
            "enabled": False,
            "control_id": None,
            "selected_control_candidate_id": None,
            "m1_coefficients_hash": None,
            "per_symbol": None,
            "feature_columns": None,
            "feature_schema_hash": None,
        },
        "execution_and_risk": exec_info,
    }
    freeze_plan_hash = canonical_hash(freeze_plan)
    freeze_doc = {"family_plan_hash": freeze_plan_hash, "plan": freeze_plan}
    files["freeze_v6.json"] = _write_json(pkg_dir / "freeze_v6.json", freeze_doc)
    files["data_passport.json"] = _write_json(pkg_dir / "data_passport.json", {"synthetic": True})
    files["schemas.json"] = _write_json(pkg_dir / "schemas.json", {"synthetic": True})

    v68_manifest = {
        "stage": "V68",
        "status": "PASS",
        "schema_version": V6_SCHEMA,
        "family_id": family_id,
        "run_id": freeze_run_id,
        "summary": {"family_plan_hash": freeze_plan_hash},
        "outputs": {
            "freeze_v6.json": files["freeze_v6.json"],
            "data_passport.json": files["data_passport.json"],
            "schemas.json": files["schemas.json"],
        },
    }
    files["v68_manifest.json"] = _write_json(pkg_dir / "v68_manifest.json", v68_manifest)
    freeze_manifest_hash = files["v68_manifest.json"]["sha256"]

    v69_manifest_hash = None
    actual_holdout_status = None
    if is_trading:
        reg_plan = {"family_plan_hash": freeze_plan_hash, "synthetic": True}
        files["holdout/registration.json"] = _write_json(
            pkg_dir / "holdout/registration.json",
            {"family_plan_hash": canonical_hash(reg_plan), "plan": reg_plan},
        )
        decision = {
            "family_id": family_id,
            "family_plan_hash": freeze_plan_hash,
            "status": holdout_status,
            "confirmed": confirmed,
            "confirming_eligible": True,
            "retrain_on_holdout": False,
            "m1_recomputed": False,
            "reserve_dataset_kind": {"manifest": "market", "quotes": "market", "funding": "market", **{s: "market" for s in symbols}},
        }
        files["holdout/holdout_decision.json"] = _write_json(pkg_dir / "holdout/holdout_decision.json", decision)
        v69_manifest = {
            "stage": "V69",
            "status": "PASS",
            "schema_version": V6_SCHEMA,
            "family_id": family_id,
            "run_id": holdout_run_id,
            "inputs": [{
                "stage": "V68",
                "family_id": family_id,
                "run_id": freeze_run_id,
                "manifest_hash": freeze_manifest_hash,
            }],
            "summary": {
                "status": decision["status"],
                "confirmed": decision["confirmed"],
                "confirming_eligible": decision["confirming_eligible"],
                "family_plan_hash": freeze_plan_hash,
                "reserve_dataset_kind": decision["reserve_dataset_kind"],
            },
            "outputs": {
                "holdout_decision.json": files["holdout/holdout_decision.json"],
                "registration.json": files["holdout/registration.json"],
            },
        }
        files["holdout/manifest.json"] = _write_json(pkg_dir / "holdout/manifest.json", v69_manifest)
        v69_manifest_hash = files["holdout/manifest.json"]["sha256"]
        actual_holdout_status = holdout_status

    pkg_manifest = {
        "schema_version": EXPORT_SCHEMA,
        "v6_schema_version": V6_SCHEMA,
        "package_type": TRADING_PACKAGE_TYPE if is_trading else FORECAST_PACKAGE_TYPE,
        "package_mode": package_mode,
        "execution_authorized": execution_authorized,
        "family_id": family_id,
        "symbols": symbols,
        "family_plan_hash": freeze_plan_hash,
        "freeze_run_id": freeze_run_id,
        "freeze_manifest_hash": freeze_manifest_hash,
        "freeze_mode": freeze_plan["freeze_mode"],
        "confirming_eligible": freeze_plan["confirming_eligible"],
        "holdout_run_id": holdout_run_id if is_trading else None,
        "holdout_manifest_hash": v69_manifest_hash,
        "holdout_status": actual_holdout_status,
        "code_hash": "synth_code",
        "environment_hash": "synth_env",
        "export_hash": "synth_export",
        "selected_candidate_id": selected_candidate_id,
        "final_fold_id": "fold4",
        "feature_columns": feature_cols,
        "feature_schema_hash": feature_schema_hash,
        "feature_masks": {"f1": True, "f2": True},
        "calibrators": calibrators,
        "m1": {
            "enabled": False,
            "control_id": None,
            "selected_control_candidate_id": None,
            "m1_coefficients_hash": None,
            "per_symbol": None,
            "feature_columns": None,
            "feature_schema_hash": None,
            "recompute_on_load": False,
        },
        "execution_and_risk": (
            {k: v for k, v in exec_info.items() if k != "artifact_hashes"} if exec_info is not None else None
        ),
        "retrain_on_load": False,
        "files": dict(sorted(files.items())),
    }
    pkg_manifest["package_hash"] = canonical_hash(pkg_manifest)
    pkg_manifest_info = _write_json(pkg_dir / "package_manifest.json", pkg_manifest)

    # Pinned accepted V70 manifest + acceptance.json alongside pkg_dir.
    run_dir = pkg_dir.parent
    outputs = {"package/package_manifest.json": pkg_manifest_info}
    for rel, info in pkg_manifest["files"].items():
        outputs[f"package/{rel}"] = dict(info)
    inputs = [{
        "family_id": family_id,
        "stage": "V68",
        "run_id": freeze_run_id,
        "manifest_hash": freeze_manifest_hash,
    }]
    if is_trading:
        inputs.append({
            "family_id": family_id,
            "stage": "V69",
            "run_id": holdout_run_id,
            "manifest_hash": v69_manifest_hash,
        })
    v70_manifest = {
        "schema_version": V6_SCHEMA,
        "family_id": family_id,
        "run_id": run_dir.name,
        "stage": "V70",
        "status": "PASS",
        "completed_at": "2026-12-01T00:00:00+00:00",
        "command_parameters": {
            "command": "export-v6",
            "package_mode": package_mode,
            "execution_authorized": execution_authorized,
            "export_hash": "synth_export",
        },
        "inputs": inputs,
        "summary": {
            "package_mode": package_mode,
            "execution_authorized": execution_authorized,
            "package_hash": pkg_manifest["package_hash"],
        },
        "outputs": outputs,
    }
    v70_manifest_path = run_dir / "manifest.json"
    v70_manifest_info = _write_json(v70_manifest_path, v70_manifest)
    _write_json(
        run_dir / "acceptance.json",
        {
            "status": "ACCEPTED",
            "family_id": family_id,
            "manifest_hash": v70_manifest_info["sha256"],
            "accepted_at": "2026-12-01T00:01:00+00:00",
        },
    )
    return pkg_dir, v70_manifest_path, v70_manifest_info["sha256"]


class TestTradFiV6Controller(IsolatedAsyncioWrapperTestCase):
    def setUp(self) -> None:
        self.tmp = Path(tempfile.mkdtemp(prefix="tradfi_v6_hb_test_"))
        SharedRequestBudget.reset_shared_registry()
        self.now_sec = 1_767_225_601.0
        self.connector = SimpleNamespace(
            ready=True,
            position_mode=PositionMode.ONEWAY,
            in_flight_orders={},
            trading_rules={pair: SimpleNamespace(min_order_size=Decimal(".01")) for pair in ("CL-USDT", "NVDA-USDT")},
            quantize_order_amount=lambda trading_pair, amount: amount,
            get_price_by_type=lambda trading_pair, price_type: Decimal("101"),
            account_positions={},
            _order_tracker=SimpleNamespace(lost_orders={}),
            remove_listener=lambda *args, **kwargs: None,
        )
        self.mdp = MagicMock(spec=MarketDataProvider)
        self.mdp.ready = True
        self.mdp.time.side_effect = lambda: self.now_sec
        self.mdp.get_connector.return_value = self.connector
        self.queue: asyncio.Queue = asyncio.Queue()

    def tearDown(self) -> None:
        shutil.rmtree(self.tmp, ignore_errors=True)
        SharedRequestBudget.reset_shared_registry()

    def _make_config(
        self,
        *,
        ctrl_id: str,
        symbol: str,
        trading_pair: str,
        pkg_dir: Path,
        ckpt_name: str,
        mode: str = "FORECAST_ONLY",
        accepted_manifest_path: Path | None = None,
        accepted_manifest_sha256: str | None = None,
        budget_key: str = "shared_test",
    ) -> TradFiV6ControllerConfig:
        return TradFiV6ControllerConfig(
            id=ctrl_id,
            symbol=symbol,
            trading_pair=trading_pair,
            package_dir=str(pkg_dir),
            checkpoint_path=str(self.tmp / ckpt_name),
            mode=mode,
            accepted_manifest_path=str(accepted_manifest_path) if accepted_manifest_path else None,
            accepted_manifest_sha256=accepted_manifest_sha256,
            budget_key=budget_key,
            budget_max_requests=40,
            budget_window_sec=60.0,
            budget_protective_reserve=8,
        )

    def _queue_entry(self, ctrl, event_id, *, delay=0, feature_delay=0, side=1, order_side=TradeType.BUY, qty=".5"):
        now_ms = int(self.now_sec * 1000)
        close = now_ms // 60_000 * 60_000
        if ctrl.runtime.last_bar_start_ms is None:
            ctrl.ingest_bar({"bar_start": close - 60_000, "bar_end": close, "is_final": True,
                             "open": "1", "high": "1", "low": "1", "close": "1"})
        ctrl.submit_forecast_event(
            {"event_id": event_id, "symbol": ctrl.config.symbol, "T": close, "decision_ts": now_ms + delay,
             "max_feature_available_ts": now_ms + feature_delay, "side": side, "eligible": True, "x": now_ms + 60_000},
            {"event_id": event_id, "f1": 1.0, "f2": 2.0},
            entry_signal={"side": order_side, "qty": qty, "entry_price": "101",
                          "available_ts_ms": now_ms, "decision_ts_ms": now_ms, "entry_deadline_ms": now_ms + 60_000},
        )

    def _position_executor(self, cfg):
        strategy = MagicMock()
        strategy.connectors = {cfg.connector_name: self.connector}
        strategy.current_timestamp = self.now_sec
        executor = PositionExecutor(strategy, cfg)
        return executor, strategy

    def test_inherits_native_hummingbot_v2_classes_and_dynamic_loader(self):
        pkg_dir, anchor, digest = _build_verified_synthetic_v70_package(self.tmp, package_mode="FORECAST_ONLY")
        cfg = self._make_config(
            ctrl_id="fc1", symbol="CLUSDT", trading_pair="CL-USDT", pkg_dir=pkg_dir, ckpt_name="fc1.json",
            accepted_manifest_path=anchor, accepted_manifest_sha256=digest
        )
        self.assertIsInstance(cfg, ControllerConfigBase)
        self.assertIs(cfg.get_controller_class(), TradFiV6Controller)
        (self.tmp / "controller.yml").write_text(yaml.safe_dump(cfg.model_dump(mode="json")))
        with patch("hummingbot.client.settings.CONTROLLERS_CONF_DIR_PATH", self.tmp):
            config, = StrategyV2ConfigBase(controllers_config=["controller.yml"]).load_controller_configs()
        self.assertIsInstance(config, TradFiV6ControllerConfig)
        self.assertEqual(config.controller_name, "tradfi_v6_controller")
        markets = cfg.update_markets(MarketDict())
        self.assertIn("CL-USDT", markets["binance_perpetual"])

        ctrl = TradFiV6Controller(cfg, self.mdp, self.queue, predictor=_extreme_predictor)
        self.assertIsInstance(ctrl, ControllerBase)
        self.assertEqual(ctrl.config.mode, "FORECAST_ONLY")
        self.assertEqual(ctrl.config.position_mode, PositionMode.ONEWAY)

    def test_forecast_only_emits_zero_actions_even_on_extreme_forecast(self):
        pkg_dir, anchor, digest = _build_verified_synthetic_v70_package(self.tmp, package_mode="FORECAST_ONLY")
        cfg = self._make_config(
            ctrl_id="fc_extreme", symbol="CLUSDT", trading_pair="CL-USDT", pkg_dir=pkg_dir, ckpt_name="fc.json",
            accepted_manifest_path=anchor, accepted_manifest_sha256=digest
        )
        ctrl = TradFiV6Controller(cfg, self.mdp, self.queue, predictor=_extreme_predictor)
        ctrl.backfill_ready(True)
        ctrl.reconcile_from_exchange(Decimal("0"), provider_ready=True)
        now_ms = int(self.now_sec * 1000)
        out = ctrl.submit_forecast_event(
            {"event_id": "ev1", "symbol": "CLUSDT", "T": now_ms, "decision_ts": now_ms},
            {"event_id": "ev1", "f1": 100.0, "f2": -50.0},
            entry_signal={
                "side": TradeType.BUY,
                "qty": Decimal("1"),
                "available_ts_ms": now_ms - 500,
                "decision_ts_ms": now_ms - 100,
                "entry_deadline_ms": now_ms + 5000,
            },
        )
        self.assertEqual(out["forecasts"]["M5:d1"], 0.9999)
        ctrl.submit_exit_intent(Decimal("1"))
        ctrl.submit_cancel_intent("exec-1")
        actions = ctrl.determine_executor_actions()
        self.assertEqual(actions, [])
        self.assertEqual(ctrl.processed_data["diagnostics"]["actions_emitted"], 0)

    def test_trading_mode_blocks_forecast_unconfirmed_unaccepted_and_tampered_packages(self):
        fc_dir, fc_m, fc_h = _build_verified_synthetic_v70_package(self.tmp / "fc", package_mode="FORECAST_ONLY")
        with self.assertRaises(ValueError):
            TradFiV6Controller(
                self._make_config(
                    ctrl_id="bad_fc", symbol="CLUSDT", trading_pair="CL-USDT",
                    pkg_dir=fc_dir, ckpt_name="bad_fc.json", mode="TRADING",
                    accepted_manifest_path=fc_m, accepted_manifest_sha256=fc_h,
                ),
                self.mdp, self.queue, predictor=_extreme_predictor,
            )

        unc_dir, unc_m, unc_h = _build_verified_synthetic_v70_package(
            self.tmp / "unc", package_mode="TRADING", holdout_status="UNCONFIRMED", confirmed=False
        )
        with self.assertRaises(ValueError):
            TradFiV6Controller(
                self._make_config(
                    ctrl_id="bad_unc", symbol="CLUSDT", trading_pair="CL-USDT",
                    pkg_dir=unc_dir, ckpt_name="bad_unc.json", mode="TRADING",
                    accepted_manifest_path=unc_m, accepted_manifest_sha256=unc_h,
                ),
                self.mdp, self.queue, predictor=_extreme_predictor,
            )

        tr_dir, tr_m, tr_h = _build_verified_synthetic_v70_package(self.tmp / "tr", package_mode="TRADING")
        # Missing accepted anchor blocked.
        with self.assertRaises(ValueError):
            TradFiV6Controller(
                self._make_config(
                    ctrl_id="no_anchor", symbol="CLUSDT", trading_pair="CL-USDT",
                    pkg_dir=tr_dir, ckpt_name="no_anchor.json", mode="TRADING",
                ),
                self.mdp, self.queue, predictor=_extreme_predictor,
            )

        # Tampered package file blocked.
        tampered = self.tmp / "tr_tampered" / "package"
        shutil.copytree(tr_dir, tampered)
        (tampered / "data_passport.json").write_text('{"tampered": true}')
        with self.assertRaises(ValueError):
            TradFiV6Controller(
                self._make_config(
                    ctrl_id="tampered", symbol="CLUSDT", trading_pair="CL-USDT",
                    pkg_dir=tampered, ckpt_name="tampered.json", mode="TRADING",
                    accepted_manifest_path=tr_m, accepted_manifest_sha256=tr_h,
                ),
                self.mdp, self.queue, predictor=_extreme_predictor,
            )

    def test_trading_lifecycle_oneway_exit_clamp_restart_and_cross_instrument_budget(self):
        pkg_dir, m_path, m_hash = _build_verified_synthetic_v70_package(self.tmp / "ok", package_mode="TRADING")
        locks: dict = {}
        cl = TradFiV6Controller(
            self._make_config(
                ctrl_id="cl_ctrl", symbol="CLUSDT", trading_pair="CL-USDT",
                pkg_dir=pkg_dir, ckpt_name="cl.json", mode="TRADING",
                accepted_manifest_path=m_path, accepted_manifest_sha256=m_hash,
                budget_key="acct_cl_nvda",
            ),
            self.mdp, self.queue, pair_locks=locks, predictor=_extreme_predictor,
        )
        nvda = TradFiV6Controller(
            self._make_config(
                ctrl_id="nvda_ctrl", symbol="NVDAUSDT", trading_pair="NVDA-USDT",
                pkg_dir=pkg_dir, ckpt_name="nvda.json", mode="TRADING",
                accepted_manifest_path=m_path, accepted_manifest_sha256=m_hash,
                budget_key="local_nvda",
            ),
            self.mdp, self.queue, pair_locks=locks, predictor=_extreme_predictor,
        )
        self.assertIs(cl._account_budget, nvda._account_budget)

        cl.backfill_ready(True)
        nvda.backfill_ready(True)
        self.assertTrue(cl.reconcile_from_exchange(Decimal("0"), provider_ready=True))
        self.assertTrue(nvda.reconcile_from_exchange(Decimal("0"), provider_ready=True))

        # Valid entry emits native CreateExecutorAction(PositionExecutorConfig).
        self._queue_entry(cl, "cl-ev-1")
        actions = cl.determine_executor_actions()
        self.assertEqual(len(actions), 1)
        self.assertIsInstance(actions[0], CreateExecutorAction)
        self.assertIsInstance(actions[0].executor_config, PositionExecutorConfig)
        exec_id = actions[0].executor_config.id

        # Duplicate fill ignored, then ONEWAY reduce-only exit clamped to 0.5 (never reverses!).
        self.assertEqual(cl.on_fill("fill-1", TradeType.BUY, Decimal("0.5")), (True, Decimal("0.5")))
        self.assertEqual(cl.on_fill("fill-1", TradeType.BUY, Decimal("0.5")), (False, Decimal("0.5")))
        self.assertTrue(
            cl.reconcile_from_exchange(Decimal("0.5"), completed_ids=(exec_id,), provider_ready=True)
        )
        cl.submit_exit_intent(Decimal("3.0"))
        exit_actions = cl.determine_executor_actions()
        self.assertEqual(len(exit_actions), 1)
        self.assertIsInstance(exit_actions[0], CreateExecutorAction)
        self.assertIsInstance(exit_actions[0].executor_config, OrderExecutorConfig)
        self.assertEqual(exit_actions[0].executor_config.side, TradeType.SELL)
        self.assertEqual(exit_actions[0].executor_config.amount, Decimal("0.5"))
        self.assertEqual(exit_actions[0].executor_config.position_action, PositionAction.CLOSE)
        self.assertEqual(exit_actions[0].executor_config.execution_strategy, ExecutionStrategy.MARKET)

        # Both instruments share the hard account cap even if a local key differs.
        for _ in range(32):
            self.assertTrue(nvda._account_budget.try_acquire(self.now_sec, category="entry")[0])
        self._queue_entry(nvda, "nvda-ev-blocked")
        blocked, = nvda.determine_executor_actions()
        executor, strategy = self._position_executor(blocked.executor_config)
        executor.control_open_order()
        strategy.buy.assert_not_called()
        self.assertEqual(nvda.last_action_reject_reason, "PROTECTIVE_RESERVE")

        # A protective stop action is available while entries are capped.
        cl.submit_cancel_intent("pending-exec-99")
        cancel_actions = cl.determine_executor_actions()
        self.assertEqual(len(cancel_actions), 1)
        self.assertIsInstance(cancel_actions[0], StopExecutorAction)
        self.assertEqual(cancel_actions[0].executor_id, "pending-exec-99")

        # Restart CL from checkpoint prevents duplicate re-entry on cl-ev-1.
        cl_restarted = TradFiV6Controller(
            self._make_config(
                ctrl_id="cl_ctrl", symbol="CLUSDT", trading_pair="CL-USDT",
                pkg_dir=pkg_dir, ckpt_name="cl.json", mode="TRADING",
                accepted_manifest_path=m_path, accepted_manifest_sha256=m_hash,
                budget_key="acct_cl_nvda",
            ),
            self.mdp, self.queue, pair_locks={}, predictor=_extreme_predictor,
        )
        self.assertFalse(cl_restarted.runtime.history_ready)
        self.assertFalse(cl_restarted.runtime.reconciled)
        cl_restarted.backfill_ready(True)
        self.assertTrue(cl_restarted.reconcile_from_exchange(Decimal("0.5"), provider_ready=True))
        self.assertIn("cl-ev-1", cl_restarted.runtime.processed_event_ids)
        self.assertIn("fill-1", cl_restarted.runtime.processed_fill_ids)

    async def test_update_processed_data_reconciles_lost_orders_and_missing_bars(self):
        pkg_dir, m_path, m_hash = _build_verified_synthetic_v70_package(self.tmp / "upd", package_mode="TRADING")
        ctrl = TradFiV6Controller(
            self._make_config(
                ctrl_id="upd_ctrl", symbol="CLUSDT", trading_pair="CL-USDT",
                pkg_dir=pkg_dir, ckpt_name="upd.json", mode="TRADING",
                accepted_manifest_path=m_path, accepted_manifest_sha256=m_hash,
                budget_key="upd_budget",
            ),
            self.mdp, self.queue, pair_locks={}, predictor=_extreme_predictor,
        )
        ctrl.backfill_ready(True)
        self.connector.account_positions = {
            "CL-USDT": SimpleNamespace(
                trading_pair="CL-USDT", position_side=PositionSide.BOTH, amount=Decimal("0")
            )
        }
        await ctrl.update_processed_data()
        self.assertTrue(ctrl.runtime.reconciled)

        # Inject lost order -> update_processed_data locks new entries.
        self.connector._order_tracker.lost_orders = {
            "lost-1": SimpleNamespace(trading_pair="CL-USDT", client_order_id="lost-1")
        }
        await ctrl.update_processed_data()
        self.assertTrue(ctrl.runtime.entry_blocked)
        self.assertEqual(ctrl.runtime.block_reason, "LOST_ORDER")

        # Missing bar queued -> update_processed_data locks MISSING_BAR after recovery.
        self.connector._order_tracker.lost_orders = {}
        self.assertTrue(ctrl.reconcile_from_exchange(Decimal("0"), provider_ready=True, clear_recovery=True))
        base_ms = 1_767_225_600_000
        self.now_sec += 240
        ctrl.queue_bar({"bar_start": base_ms, "bar_end": base_ms + 60_000, "is_final": True, "open": "1", "high": "1", "low": "1", "close": "1"})
        ctrl.queue_bar({"bar_start": base_ms + 180_000, "bar_end": base_ms + 240_000, "is_final": True, "open": "1", "high": "1", "low": "1", "close": "1"})
        await ctrl.update_processed_data()
        self.assertTrue(ctrl.runtime.entry_blocked)
        self.assertEqual(ctrl.runtime.block_reason, "MISSING_BAR")
        status_lines = ctrl.to_format_status()
        self.assertTrue(any("MISSING_BAR" in line for line in status_lines))
        info = ctrl.get_custom_info()
        self.assertEqual(info["runtime"]["block_reason"], "MISSING_BAR")

    async def test_f2_f3_f4_f5_round1_controller_regressions(self):
        from hummingbot.strategy_v2.models.base import RunnableStatus
        from hummingbot.strategy_v2.models.executors_info import ExecutorInfo

        # F4: reject controller symbol not covered by package, wrong event symbol, and non-VALID forecast.
        cl_only_dir, cl_m, cl_h = _build_verified_synthetic_v70_package(
            self.tmp / "cl_only", package_mode="TRADING", symbols=["CLUSDT"]
        )
        with self.assertRaises(ValueError):
            TradFiV6Controller(
                self._make_config(
                    ctrl_id="bad_sym", symbol="XAUUSDT", trading_pair="XAU-USDT",
                    pkg_dir=cl_only_dir, ckpt_name="bad_sym.json", mode="TRADING",
                    accepted_manifest_path=cl_m, accepted_manifest_sha256=cl_h,
                    budget_key="r1_b1",
                ),
                self.mdp, self.queue, pair_locks={}, predictor=_extreme_predictor,
            )

        def _unavail(primary_group, events, features):
            return pd.DataFrame([
                {
                    "event_id": ev_id,
                    "output_id": str(spec["output_id"]),
                    "raw_forecast": None,
                    "calibrated_forecast": None,
                    "forecast": None,
                    "prediction_status": "UNAVAILABLE_DECISION",
                    "calibration_status": "UNCALIBRATED",
                }
                for ev_id in events["event_id"]
                for spec in primary_group["outputs"]
            ])

        ctrl = TradFiV6Controller(
            self._make_config(
                ctrl_id="r1_ctrl", symbol="CLUSDT", trading_pair="CL-USDT",
                pkg_dir=cl_only_dir, ckpt_name="r1_ctrl.json", mode="TRADING",
                accepted_manifest_path=cl_m, accepted_manifest_sha256=cl_h,
                budget_key="r1_b2",
            ),
            self.mdp, self.queue, pair_locks={}, predictor=_unavail,
        )
        ctrl.backfill_ready(True)
        ctrl.reconcile_from_exchange(Decimal("0"), provider_ready=True)
        now_ms = int(self.now_sec * 1000)
        with self.assertRaises(ValueError):
            ctrl.submit_forecast_event(
                {"event_id": "e_wrong", "symbol": "NVDAUSDT", "T": now_ms, "decision_ts": now_ms},
                {"event_id": "e_wrong", "f1": 1.0, "f2": 2.0},
            )
        ctrl.submit_forecast_event(
            {"event_id": "e_unav", "symbol": "CLUSDT", "T": now_ms, "decision_ts": now_ms},
            {"event_id": "e_unav", "f1": 1.0, "f2": 2.0},
            entry_signal={
                "side": TradeType.BUY, "qty": Decimal("0.5"),
                "available_ts_ms": now_ms - 500, "decision_ts_ms": now_ms - 100, "entry_deadline_ms": now_ms + 5000,
            },
        )
        self.assertEqual(ctrl.determine_executor_actions(), [])
        self.assertEqual(ctrl.last_action_reject_reason, "FORECAST_NOT_VALID")

        # F2: duplicate exit intents cannot exceed position & CLOCK_REGRESSION retains exit intent.
        ctrl2 = TradFiV6Controller(
            self._make_config(
                ctrl_id="r1_ctrl2", symbol="CLUSDT", trading_pair="CL-USDT",
                pkg_dir=cl_only_dir, ckpt_name="r1_ctrl2.json", mode="TRADING",
                accepted_manifest_path=cl_m, accepted_manifest_sha256=cl_h,
                budget_key="r1_b3",
            ),
            self.mdp, self.queue, pair_locks={}, predictor=_extreme_predictor,
        )
        ctrl2.backfill_ready(True)
        ctrl2.on_fill("f_in", TradeType.BUY, Decimal("0.5"))
        self.assertTrue(ctrl2.reconcile_from_exchange(Decimal("0.5"), provider_ready=True))
        ctrl2.submit_exit_intent(Decimal("0.5"))
        ctrl2.submit_exit_intent(Decimal("0.5"))
        exit_actions = ctrl2.determine_executor_actions()
        self.assertEqual(sum(a.executor_config.amount for a in exit_actions), Decimal("0.5"))

        # Clock regressions are checked on dispatch without releasing the reservation.
        exit_config = exit_actions[0].executor_config
        self.assertTrue(exit_config._request_guard("exit", self.connector))
        self.now_sec -= 5.0
        self.assertFalse(exit_config._request_guard("exit", self.connector))
        self.assertEqual(ctrl2.last_action_reject_reason, "CLOCK_REGRESSION")
        self.assertEqual(ctrl2.runtime.pending_exit_qty, Decimal(".5"))
        self.now_sec += 5.0

        # F3: SHUTTING_DOWN executor does NOT clear pending-lock.
        ctrl3 = TradFiV6Controller(
            self._make_config(
                ctrl_id="r1_ctrl3", symbol="CLUSDT", trading_pair="CL-USDT",
                pkg_dir=cl_only_dir, ckpt_name="r1_ctrl3.json", mode="TRADING",
                accepted_manifest_path=cl_m, accepted_manifest_sha256=cl_h,
                budget_key="r1_b4",
            ),
            self.mdp, self.queue, pair_locks={}, predictor=_extreme_predictor,
        )
        ctrl3.backfill_ready(True)
        self.connector.account_positions = {
            "CL-USDT": SimpleNamespace(trading_pair="CL-USDT", position_side=PositionSide.BOTH, amount=Decimal("0"))
        }
        await ctrl3.update_processed_data()
        self._queue_entry(ctrl3, "e_sd")
        ctrl3.submit_cancel_intent("canc-1")
        self._queue_entry(ctrl3, "e_bad", qty="0")
        act3 = ctrl3.determine_executor_actions()
        self.assertEqual(len(act3), 2)
        self.assertIsInstance(act3[0], StopExecutorAction)
        self.assertIsInstance(act3[1], CreateExecutorAction)
        self.assertEqual(ctrl3.last_action_reject_reason, "INVALID_ORDER_PARAMS")
        exec_cfg = act3[1].executor_config
        ctrl3.executors_info = [
            ExecutorInfo(
                id=exec_cfg.id, timestamp=self.now_sec, type="position_executor",
                status=RunnableStatus.SHUTTING_DOWN, config=exec_cfg,
                net_pnl_pct=Decimal("0"), net_pnl_quote=Decimal("0"),
                cum_fees_quote=Decimal("0"), filled_amount_quote=Decimal("0"),
                is_active=False, is_trading=False, custom_info={},
            )
        ]
        await ctrl3.update_processed_data()
        self.assertIsNotNone(ctrl3.runtime.pending_order)

        # F5b: real MarketDataProvider(connectors={}) does not crash FORECAST_ONLY update_processed_data.
        fc_dir, fc_anchor, fc_digest = _build_verified_synthetic_v70_package(self.tmp / "fc_real_mdp", package_mode="FORECAST_ONLY")
        real_mdp = MarketDataProvider(connectors={})
        real_mdp.time = lambda: self.now_sec + 60
        fc_ctrl = TradFiV6Controller(
            self._make_config(
                ctrl_id="fc_nomdp", symbol="CLUSDT", trading_pair="CL-USDT",
                pkg_dir=fc_dir, ckpt_name="fc_nomdp.json", mode="FORECAST_ONLY", budget_key="r1_b5",
                accepted_manifest_path=fc_anchor, accepted_manifest_sha256=fc_digest,
            ),
            real_mdp, asyncio.Queue(), predictor=_extreme_predictor,
        )
        fc_ctrl.queue_bar({
            "bar_start": 1_767_225_600_000, "bar_end": 1_767_225_660_000,
            "is_final": True, "open": "10", "high": "11", "low": "9", "close": "10.5",
        })
        await fc_ctrl.update_processed_data()
        self.assertEqual(fc_ctrl.runtime.last_bar_start_ms, 1_767_225_600_000)
        self.assertFalse(fc_ctrl.runtime.reconciled)

    async def test_native_dispatch_counts_retries_cancel_and_reduce_only_close(self):
        pkg, manifest, digest = _build_verified_synthetic_v70_package(self.tmp, package_mode="TRADING")
        cfg = self._make_config(ctrl_id="requests", symbol="CLUSDT", trading_pair="CL-USDT", pkg_dir=pkg,
                                ckpt_name="requests.json", mode="TRADING",
                                accepted_manifest_path=manifest, accepted_manifest_sha256=digest)
        ctrl = TradFiV6Controller(cfg, self.mdp, self.queue, pair_locks={}, predictor=_extreme_predictor)
        ctrl.backfill_ready()
        await ctrl.update_processed_data()
        self._queue_entry(ctrl, "valid")
        action, = ctrl.determine_executor_actions()
        executor, strategy = self._position_executor(action.executor_config)
        strategy.buy.side_effect = ["first", "second"]
        executor.control_open_order()
        executor.process_order_failed_event(None, None, SimpleNamespace(order_id="first"))
        executor.control_open_order()
        self.assertEqual(strategy.buy.call_count, 2)
        self.assertEqual(ctrl.budget.snapshot(self.now_sec)["used"], 2)

        open_order = executor._open_order
        open_order.order = SimpleNamespace(is_open=True)
        executor.cancel_open_order()
        strategy.cancel.assert_called_once()
        self.assertEqual(ctrl.budget.snapshot(self.now_sec)["used"], 3)
        executor._open_order = None

        self.now_sec += 3
        executor.control_open_order()
        self.assertEqual(strategy.buy.call_count, 2)
        self.assertEqual(ctrl.last_action_reject_reason, "ENTRY_DEADLINE_EXPIRED")

        self.connector.account_positions = {"CL-USDT": SimpleNamespace(
            trading_pair="CL-USDT", position_side=PositionSide.BOTH, amount=Decimal(".4"))}
        strategy.sell.return_value = "close"
        with patch.object(PositionExecutor, "amount_to_close", new_callable=PropertyMock, return_value=Decimal("1")):
            executor.place_close_order_and_cancel_open_orders(CloseType.TIME_LIMIT)
            self.assertEqual(strategy.sell.call_args.args[2], Decimal(".4"))
            self.assertEqual(strategy.sell.call_args.args[-1], PositionAction.CLOSE)
            from hummingbot.connector.derivative.binance_perpetual.binance_perpetual_derivative import (
                BinancePerpetualDerivative,
            )

            wire = SimpleNamespace(position_mode=PositionMode.ONEWAY,
                                   exchange_symbol_associated_to_pair=AsyncMock(return_value="CLUSDT"),
                                   _api_post=AsyncMock(return_value={"orderId": "1", "updateTime": 1000}))
            _, pair, amount, order_type, price, action = strategy.sell.call_args.args
            await BinancePerpetualDerivative._place_order(wire, "close", pair, amount, TradeType.SELL,
                                                          order_type, price, action)
            self.assertEqual(wire._api_post.call_args.kwargs["data"]["reduceOnly"], "true")
            self.assertEqual(ctrl.budget.snapshot(self.now_sec)["used"], 4)
            strategy.sell.reset_mock()
            executor._close_order = None
            self.connector.account_positions.clear()
            executor.early_stop()
            await executor.control_close_order()
            strategy.sell.assert_not_called()

            self.connector.account_positions = {"CL-USDT": SimpleNamespace(
                trading_pair="CL-USDT", position_side=PositionSide.BOTH, amount=Decimal(".4"))}
            self.assertTrue(ctrl._account_budget.try_acquire(self.now_sec, category="exit", cost=36)[0])
            await executor.control_close_order()
            strategy.sell.assert_not_called()
            self.assertEqual(ctrl.last_action_reject_reason, "BUDGET_EXHAUSTED")

    def test_local_budget_can_be_stricter_without_splitting_account_budget(self):
        pkg, manifest, digest = _build_verified_synthetic_v70_package(self.tmp, package_mode="TRADING")
        cfg = self._make_config(ctrl_id="default-limit", symbol="CLUSDT", trading_pair="CL-USDT",
                                pkg_dir=pkg, ckpt_name="default.json", mode="TRADING",
                                accepted_manifest_path=manifest, accepted_manifest_sha256=digest)
        normal = TradFiV6Controller(cfg, self.mdp, self.queue, pair_locks={})
        strict_cfg = TradFiV6ControllerConfig.model_validate({
            **cfg.model_dump(), "id": "strict-limit", "checkpoint_path": str(self.tmp / "strict.json"),
            "budget_max_requests": 2, "budget_protective_reserve": 1,
        })
        strict = TradFiV6Controller(strict_cfg, self.mdp, self.queue, pair_locks={})
        self.assertIs(normal._account_budget, strict._account_budget)
        for _ in range(2):
            self.assertTrue(strict._authorize_request("cancel", self.connector, executor_id="order"))
        self.assertFalse(strict._authorize_request("cancel", self.connector, executor_id="order"))
        self.assertTrue(normal._authorize_request("cancel", self.connector, executor_id="order"))
        self.assertEqual(normal._account_budget.snapshot(self.now_sec)["used"], 3)

    async def test_event_clocks_side_and_connector_reconciliation(self):
        pkg, manifest, digest = _build_verified_synthetic_v70_package(self.tmp, package_mode="TRADING")
        cfg = self._make_config(ctrl_id="gates", symbol="CLUSDT", trading_pair="CL-USDT", pkg_dir=pkg,
                                ckpt_name="gates.json", mode="TRADING",
                                accepted_manifest_path=manifest, accepted_manifest_sha256=digest)
        ctrl = TradFiV6Controller(cfg, self.mdp, self.queue, pair_locks={}, predictor=_extreme_predictor)
        ctrl.backfill_ready()
        await ctrl.update_processed_data()
        for idx, kwargs in enumerate((
            {"delay": 60_000}, {"feature_delay": 60_000}, {"side": 1, "order_side": TradeType.SELL},
            {"side": -1, "order_side": TradeType.BUY},
        )):
            self._queue_entry(ctrl, f"invalid-{idx}", **kwargs)
            self.assertEqual(ctrl.determine_executor_actions(), [])
            self.assertIsNone(ctrl.runtime.pending_order)
        now_ms = int(self.now_sec * 1000)
        self.assertEqual(ctrl.ingest_bar({"bar_start": now_ms - 1000, "is_final": True}), (False, "NOT_FINAL_BAR"))
        for field, invalid in (("position_mode", PositionMode.HEDGE), ("ready", False), ("account_positions", None)):
            original = getattr(self.connector, field)
            setattr(self.connector, field, invalid)
            await ctrl.update_processed_data()
            self.assertFalse(ctrl.runtime.reconciled)
            self._queue_entry(ctrl, f"unreconciled-{field}")
            self.assertEqual(ctrl.determine_executor_actions(), [])
            setattr(self.connector, field, original)
            await ctrl.update_processed_data()
            self.assertTrue(ctrl.runtime.reconciled)

        ctrl.submit_cancel_intent("to-cancel")
        ctrl.submit_exit_intent(Decimal("NaN"))
        cancel, = ctrl.determine_executor_actions()
        self.assertEqual(cancel.executor_id, "to-cancel")
        self.assertEqual(ctrl.last_action_reject_reason, "INVALID_EXIT_QUANTITY")
        self.assertEqual(ctrl.budget.snapshot(self.now_sec)["used"], 0)
        self.assertEqual(ctrl.determine_executor_actions(), [])

    async def test_r07_delayed_position_snapshot_preserves_protection(self):
        from hummingbot.connector.derivative.binance_perpetual.binance_perpetual_derivative import (
            BinancePerpetualDerivative,
        )

        pkg, manifest, digest = _build_verified_synthetic_v70_package(self.tmp / "r07", package_mode="TRADING")
        ctrl = TradFiV6Controller(
            self._make_config(
                ctrl_id="r07", symbol="CLUSDT", trading_pair="CL-USDT", pkg_dir=pkg,
                ckpt_name="r07.json", mode="TRADING",
                accepted_manifest_path=manifest, accepted_manifest_sha256=digest,
            ),
            self.mdp, self.queue, pair_locks={}, predictor=_extreme_predictor,
        )
        ctrl.backfill_ready()
        await ctrl.update_processed_data()
        self._queue_entry(ctrl, "r07-ev")
        action, = ctrl.determine_executor_actions()
        executor, strategy = self._position_executor(action.executor_config)

        # Confirm BUY 0.5 fill while account_positions snapshot is still stale/empty.
        ctrl.on_fill("fill-r07", TradeType.BUY, Decimal("0.5"), order_id="open-1")
        self.connector.account_positions = {}
        executor.early_stop()
        with patch.object(PositionExecutor, "open_filled_amount", new_callable=PropertyMock, return_value=Decimal("0.5")), \
                patch.object(PositionExecutor, "amount_to_close", new_callable=PropertyMock, return_value=Decimal("0.5")), \
                patch.object(executor, "_sleep", new=AsyncMock()):
            await executor.control_shutdown_process()
            strategy.sell.assert_not_called()
            # Must NOT terminate while expected exposure contradicts stale zero snapshot!
            self.assertFalse(executor.is_closed)

            # Once account_positions updates to +0.5, executor immediately submits CLOSE + reduceOnly.
            self.connector.account_positions = {
                "CL-USDT": SimpleNamespace(trading_pair="CL-USDT", position_side=PositionSide.BOTH, amount=Decimal("0.5"))
            }
            strategy.sell.return_value = "close-r07"
            await executor.control_shutdown_process()
            strategy.sell.assert_called_once()
            self.assertEqual(strategy.sell.call_args.args[2], Decimal("0.5"))
            self.assertEqual(strategy.sell.call_args.args[-1], PositionAction.CLOSE)
            wire = SimpleNamespace(
                position_mode=PositionMode.ONEWAY,
                exchange_symbol_associated_to_pair=AsyncMock(return_value="CLUSDT"),
                _api_post=AsyncMock(return_value={"orderId": "1", "updateTime": 1000}),
            )
            _, pair, amount, order_type, price, pos_action = strategy.sell.call_args.args
            await BinancePerpetualDerivative._place_order(
                wire, "close-r07", pair, amount, TradeType.SELL, order_type, price, pos_action
            )
            self.assertEqual(wire._api_post.call_args.kwargs["data"]["reduceOnly"], "true")

        # Separate case: another executor already closed +0.5 and confirmed expected_position_qty=0.
        ctrl2 = TradFiV6Controller(
            self._make_config(
                ctrl_id="r07b", symbol="CLUSDT", trading_pair="CL-USDT", pkg_dir=pkg,
                ckpt_name="r07b.json", mode="TRADING",
                accepted_manifest_path=manifest, accepted_manifest_sha256=digest,
                budget_key="r07b_budget",
            ),
            self.mdp, self.queue, pair_locks={}, predictor=_extreme_predictor,
        )
        ctrl2.backfill_ready()
        self.connector.account_positions = {}
        await ctrl2.update_processed_data()
        self._queue_entry(ctrl2, "r07b-ev")
        action2, = ctrl2.determine_executor_actions()
        exec2, strat2 = self._position_executor(action2.executor_config)
        ctrl2.on_fill("fill-r07b-open", TradeType.BUY, Decimal("0.5"), order_id="open-2")
        ctrl2.on_fill("fill-r07b-close", TradeType.SELL, Decimal("0.5"), order_id="other-close")
        self.connector.account_positions = {}
        await ctrl2.update_processed_data()
        exec2.early_stop()
        with patch.object(PositionExecutor, "open_filled_amount", new_callable=PropertyMock, return_value=Decimal("0.5")), \
                patch.object(PositionExecutor, "amount_to_close", new_callable=PropertyMock, return_value=Decimal("0.5")), \
                patch.object(exec2, "_sleep", new=AsyncMock()):
            await exec2.control_shutdown_process()
            strat2.sell.assert_not_called()
            self.assertTrue(exec2.is_closed)

    async def test_r10_headroom_gate_matches_v67_policy(self):
        from tradfi.exits import simulate_exit_policy

        def _make_ctrl(tag: str, selected_policy: str, *, fixed_tp: float = 0.5, min_edge: float = 0.0,
                       taker_fee: str = "5", candidate: str = "xgboost:I", m4_q50: float = 0.5):
            pkg, manifest, digest = _build_verified_synthetic_v70_package(
                self.tmp / f"r10_{tag}",
                package_mode="TRADING",
                selected_policy=selected_policy,
                selected_candidate_id=candidate,
                outputs_spec=[
                    {"output_id": "M2:mean"},
                    {"output_id": "M4:q50"},
                    {"output_id": "M5:d1"},
                ],
                exit_policy_overrides={
                    "p_hit_threshold": 0.5,
                    "fixed_tp_atr": fixed_tp,
                    "stop_mode": "fixed",
                    "min_edge_bps": min_edge,
                },
                execution_scenario_overrides={
                    "Base": {"taker_fee_bps": taker_fee, "half_spread_bps": "0", "slippage_bps": "0"},
                },
            )

            def _pred(primary_group, events, features):
                rows = []
                for ev_id in events["event_id"]:
                    for spec in primary_group["outputs"]:
                        oid = str(spec["output_id"])
                        val = 0.9999 if oid == "M5:d1" else m4_q50
                        rows.append({
                            "event_id": ev_id, "output_id": oid,
                            "raw_forecast": val, "calibrated_forecast": val, "forecast": val,
                            "prediction_status": "VALID", "calibration_status": "UNCALIBRATED",
                        })
                return pd.DataFrame(rows)

            ctrl = TradFiV6Controller(
                self._make_config(
                    ctrl_id=f"r10_{tag}", symbol="CLUSDT", trading_pair="CL-USDT", pkg_dir=pkg,
                    ckpt_name=f"r10_{tag}.json", mode="TRADING",
                    accepted_manifest_path=manifest, accepted_manifest_sha256=digest,
                    budget_key=f"r10_budget_{tag}",
                ),
                self.mdp, self.queue, pair_locks={}, predictor=_pred,
            )
            ctrl.backfill_ready()
            return ctrl

        now_ms = int(self.now_sec * 1000)
        close = now_ms // 60_000 * 60_000

        def _submit(ctrl, ev_id: str, *, atr: float, c_price: float):
            if ctrl.runtime.last_bar_start_ms is None:
                ctrl.ingest_bar({"bar_start": close - 60_000, "bar_end": close, "is_final": True,
                                 "open": "1", "high": "1", "low": "1", "close": "1"})
            ctrl.submit_forecast_event(
                {"event_id": ev_id, "symbol": "CLUSDT", "T": close, "decision_ts": now_ms,
                 "max_feature_available_ts": now_ms, "side": 1, "eligible": True, "x": now_ms + 60_000,
                 "A": atr, "C": c_price},
                {"event_id": ev_id, "f1": 1.0, "f2": 2.0},
                entry_signal={"side": TradeType.BUY, "qty": "0.5", "entry_price": str(c_price),
                              "available_ts_ms": now_ms, "decision_ts_ms": now_ms, "entry_deadline_ms": now_ms + 60_000},
            )

        # Below threshold: 0.5 * 0.01 / 101 * 10000 - 10 = -9.50495 bps <= 0 -> reject, match V67!
        ctrl_below = _make_ctrl("below", "LEVEL_FIXED", taker_fee="5", min_edge=0.0)
        await ctrl_below.update_processed_data()
        _submit(ctrl_below, "e-below", atr=0.01, c_price=101.0)
        self.assertEqual(ctrl_below.determine_executor_actions(), [])
        self.assertIsNone(ctrl_below.runtime.pending_order)
        self.assertEqual(ctrl_below.last_action_reject_reason, "INSUFFICIENT_TARGET_COST_HEADROOM")

        # Cross-check exact V67 decision for the same numbers.
        v67_ev = pd.DataFrame([{
            "event_id": "e-below", "fold_id": "fold4", "symbol": "CLUSDT",
            "decision_ts": pd.Timestamp(now_ms, unit="ms", tz="UTC"),
            "split_role": "OOS", "evaluate": True, "decision_eligible": True,
            "exclusion_reason": None, "A": 0.01, "C": 101.0,
        }])
        v67_pred = pd.DataFrame([{
            "event_id": "e-below", "fold_id": "fold4", "split_role": "OOS",
            "candidate_id": "xgboost:I", "output_id": "M5:d1",
            "prediction_status": "VALID", "decision_eligible": True,
            "decision_ts": pd.Timestamp(now_ms, unit="ms", tz="UTC"),
            "forecast": 0.9999,
        }])
        v67_cfg = {
            "symbols": ["CLUSDT"],
            "execution_profile": {
                "priority": ["CLUSDT"], "capital_usdt": "1000", "notional_usdt": "100",
                "max_positions": 1, "group_limits": {"g": 1}, "entry_price_limit_bps": "5",
                "instruments": {"CLUSDT": {"step_size": "0.01", "min_qty": "0.01", "min_notional": "1", "correlation_group": "g"}},
                "scenarios": {"Base": {"taker_fee_bps": "5", "half_spread_bps": "0", "slippage_bps": "0"}},
            },
            "exit_policy": {
                "fixed_tp_atr": 0.5, "max_planned_stop_loss_usdt": "100", "max_stop_atr": 2.0,
                "min_edge_bps": 0.0, "stop_mode": "fixed", "p_hit_threshold": 0.5, "prediction_ttl_ms": 2000,
            },
        }
        v67_out = simulate_exit_policy(
            v67_ev, v67_pred, {"mode": "OHLC_PROXY", "bars": {}}, v67_cfg, "xgboost:I", "LEVEL_FIXED", "Base", "CONSERVATIVE",
            pd.Timestamp(now_ms, unit="ms", tz="UTC"), pd.Timestamp(now_ms + 60_000, unit="ms", tz="UTC"),
        )
        self.assertEqual(v67_out["decisions"][0]["reason"], "INSUFFICIENT_TARGET_COST_HEADROOM")

        # Exact boundary: 0.5 * 0.2 / 100 * 10000 - 10 = 10 - 10 = 0.0 == min_edge_bps -> reject.
        ctrl_eq = _make_ctrl("eq", "LEVEL_FIXED", taker_fee="5", min_edge=0.0)
        await ctrl_eq.update_processed_data()
        _submit(ctrl_eq, "e-eq", atr=0.2, c_price=100.0)
        self.assertEqual(ctrl_eq.determine_executor_actions(), [])
        self.assertEqual(ctrl_eq.last_action_reject_reason, "INSUFFICIENT_TARGET_COST_HEADROOM")

        # Above boundary: 0.5 * 0.21 / 100 * 10000 - 10 = 0.5 bps > 0 -> allow.
        ctrl_above = _make_ctrl("above", "LEVEL_FIXED", taker_fee="5", min_edge=0.0)
        await ctrl_above.update_processed_data()
        _submit(ctrl_above, "e-above", atr=0.21, c_price=100.0)
        self.assertEqual(len(ctrl_above.determine_executor_actions()), 1)

        # LEVEL_ADAPTIVE uses M4:q50; IMPULSE_FIXED also enforces headroom.
        ctrl_adap = _make_ctrl("adap", "LEVEL_ADAPTIVE", taker_fee="5", min_edge=0.0, m4_q50=0.1)
        await ctrl_adap.update_processed_data()
        _submit(ctrl_adap, "e-adap", atr=0.21, c_price=100.0)  # 0.1*0.21/100*10000 - 10 = -7.9 <= 0
        self.assertEqual(ctrl_adap.determine_executor_actions(), [])
        self.assertEqual(ctrl_adap.last_action_reject_reason, "INSUFFICIENT_TARGET_COST_HEADROOM")

        ctrl_imp = _make_ctrl("imp", "IMPULSE_FIXED", taker_fee="5", min_edge=0.0)
        await ctrl_imp.update_processed_data()
        _submit(ctrl_imp, "e-imp", atr=0.01, c_price=101.0)
        self.assertEqual(ctrl_imp.determine_executor_actions(), [])
        self.assertEqual(ctrl_imp.last_action_reject_reason, "INSUFFICIENT_TARGET_COST_HEADROOM")

    async def test_n09_external_signal_timestamps_gate_entry_without_extending_deadline(self):
        pkg, manifest, digest = _build_verified_synthetic_v70_package(self.tmp / "n09", package_mode="TRADING")
        ctrl = TradFiV6Controller(
            self._make_config(
                ctrl_id="n09", symbol="CLUSDT", trading_pair="CL-USDT", pkg_dir=pkg,
                ckpt_name="n09.json", mode="TRADING",
                accepted_manifest_path=manifest, accepted_manifest_sha256=digest,
            ),
            self.mdp, self.queue, pair_locks={}, predictor=_extreme_predictor,
        )
        ctrl.backfill_ready()
        await ctrl.update_processed_data()
        t0 = int(self.now_sec * 1000)
        close = t0 // 60_000 * 60_000
        ctrl.ingest_bar({"bar_start": close - 60_000, "bar_end": close, "is_final": True,
                         "open": "1", "high": "1", "low": "1", "close": "1"})

        def _submit(ev_id: str, sig_avail: int, sig_dec: int):
            ctrl.submit_forecast_event(
                {"event_id": ev_id, "symbol": "CLUSDT", "T": close, "decision_ts": t0,
                 "max_feature_available_ts": t0, "side": 1, "eligible": True, "x": t0 + 2000},
                {"event_id": ev_id, "f1": 1.0, "f2": 2.0},
                entry_signal={"side": TradeType.BUY, "qty": "0.5", "entry_price": "101",
                              "available_ts_ms": sig_avail, "decision_ts_ms": sig_dec, "entry_deadline_ms": t0 + 2000},
            )

        # Future available_ts alone, decision_ts alone, and both -> rejected.
        for label, sa, sd in (
            ("both", t0 + 1000, t0 + 1000),
            ("avail", t0 + 1000, t0),
            ("dec", t0, t0 + 1000),
        ):
            _submit(f"n09-{label}", sa, sd)
            self.assertEqual(ctrl.determine_executor_actions(), [])
            self.assertEqual(ctrl.last_action_reject_reason, "INVALID_TIMING" if sd < sa else "SIGNAL_NOT_AVAILABLE")

        # Advance 1s (within original deadline t0+2000) -> allowed!
        self.now_sec += 1.0
        _submit("n09-ready", t0 + 1000, t0 + 1000)
        actions = ctrl.determine_executor_actions()
        self.assertEqual(len(actions), 1)

        # Waiting past original event deadline (t0+2500) -> expired, never extended.
        ctrl.runtime.release_pending(actions[0].executor_config.id)
        self.now_sec += 1.5
        _submit("n09-late", t0 + 1000, t0 + 1000)
        self.assertEqual(ctrl.determine_executor_actions(), [])
        self.assertEqual(ctrl.last_action_reject_reason, "ENTRY_DEADLINE_EXPIRED")

    async def test_n08_expired_unopened_entry_releases_lock_and_preserves_retries(self):
        pkg, manifest, digest = _build_verified_synthetic_v70_package(self.tmp / "n08", package_mode="TRADING")
        ctrl = TradFiV6Controller(
            self._make_config(
                ctrl_id="n08", symbol="CLUSDT", trading_pair="CL-USDT", pkg_dir=pkg,
                ckpt_name="n08.json", mode="TRADING",
                accepted_manifest_path=manifest, accepted_manifest_sha256=digest,
            ),
            self.mdp, self.queue, pair_locks={}, predictor=_extreme_predictor,
        )
        ctrl.backfill_ready()
        await ctrl.update_processed_data()
        self._queue_entry(ctrl, "n08-expired")
        action, = ctrl.determine_executor_actions()
        executor, strategy = self._position_executor(action.executor_config)

        # First control_task occurs 5s later (past 2s entry deadline) with zero orders.
        from hummingbot.strategy_v2.models.base import RunnableStatus
        executor._status = RunnableStatus.RUNNING
        self.now_sec += 5.0
        await executor.control_task()
        strategy.buy.assert_not_called()
        self.assertEqual(executor.close_type, CloseType.EXPIRED)
        self.assertTrue(executor.is_closed)

        # Controller releases pending lock upon seeing executor terminated.
        ctrl.executors_info = [executor.executor_info]
        await ctrl.update_processed_data()
        self.assertIsNone(ctrl.runtime.pending_order)

        # Next valid event is NOT blocked.
        self._queue_entry(ctrl, "n08-next")
        next_actions = ctrl.determine_executor_actions()
        self.assertEqual(len(next_actions), 1)

        # Temporary budget denial BEFORE deadline keeps executor RUNNING for retry.
        exec2, strat2 = self._position_executor(next_actions[0].executor_config)
        exec2._status = RunnableStatus.RUNNING
        ctrl._account_budget.try_acquire(self.now_sec, category="entry", cost=32)
        await exec2.control_task()
        strat2.buy.assert_not_called()
        self.assertFalse(exec2.is_closed)
        self.assertEqual(ctrl.last_action_reject_reason, "PROTECTIVE_RESERVE")

    async def test_n34_order_executor_keeps_partial_fills_on_zero_remaining(self):
        from hummingbot.core.data_type.common import OrderType
        from hummingbot.core.data_type.in_flight_order import InFlightOrder, OrderState, TradeUpdate
        from hummingbot.core.data_type.trade_fee import AddedToCostTradeFee, TokenAmount
        from hummingbot.core.event.events import OrderCancelledEvent
        from hummingbot.strategy_v2.executors.order_executor.order_executor import OrderExecutor

        pkg, manifest, digest = _build_verified_synthetic_v70_package(self.tmp / "n34", package_mode="TRADING")
        ctrl = TradFiV6Controller(
            self._make_config(
                ctrl_id="n34", symbol="CLUSDT", trading_pair="CL-USDT", pkg_dir=pkg,
                ckpt_name="n34.json", mode="TRADING",
                accepted_manifest_path=manifest, accepted_manifest_sha256=digest,
            ),
            self.mdp, self.queue, pair_locks={}, predictor=_extreme_predictor,
        )
        ctrl.backfill_ready()
        ctrl.on_fill("open-n34", TradeType.BUY, Decimal("0.5"))
        self.connector.account_positions = {
            "CL-USDT": SimpleNamespace(trading_pair="CL-USDT", position_side=PositionSide.BOTH, amount=Decimal("0.5"))
        }
        await ctrl.update_processed_data()
        ctrl.submit_exit_intent(Decimal("0.5"))
        action, = ctrl.determine_executor_actions()
        strategy = MagicMock()
        strategy.connectors = {"binance_perpetual": self.connector}
        strategy.current_timestamp = self.now_sec
        strategy.sell.return_value = "sell-1"
        executor = OrderExecutor(strategy, action.executor_config)
        executor.place_open_order()
        self.assertEqual(strategy.sell.call_count, 1)

        order = InFlightOrder(
            client_order_id="sell-1",
            exchange_order_id="ex-1",
            trading_pair="CL-USDT",
            order_type=OrderType.MARKET,
            trade_type=TradeType.SELL,
            price=Decimal("100"),
            amount=Decimal("0.5"),
            creation_timestamp=self.now_sec,
            initial_state=OrderState.OPEN,
        )
        order.update_with_trade_update(TradeUpdate(
            trade_id="t1", client_order_id="sell-1", exchange_order_id="ex-1",
            trading_pair="CL-USDT", fill_price=Decimal("100"),
            fill_base_amount=Decimal("0.2"), fill_quote_amount=Decimal("20"),
            fee=AddedToCostTradeFee(flat_fees=[TokenAmount(token="USDT", amount=Decimal("0.01"))]),
            fill_timestamp=self.now_sec,
        ))
        order.current_state = OrderState.CANCELED
        executor._order.order = order
        executor.process_order_canceled_event(None, self.connector, OrderCancelledEvent(self.now_sec, "sell-1"))

        # Position is now zero before retry -> must NOT send another SELL, must keep 0.2 as POSITION_HOLD.
        self.connector.account_positions = {}
        executor.place_open_order()
        self.assertEqual(strategy.sell.call_count, 1)
        self.assertEqual(executor.close_type, CloseType.POSITION_HOLD)
        self.assertTrue(executor.is_closed)
        self.assertEqual(len(executor._held_position_orders), 1)
        self.assertEqual(Decimal(executor._held_position_orders[0]["executed_amount_base"]), Decimal("0.2"))
        self.assertEqual(executor.executed_amount_base, Decimal("0.2"))

    def test_n35_position_executor_preserves_quote_and_fees_across_replaced_closes(self):
        from hummingbot.core.data_type.common import OrderType
        from hummingbot.core.data_type.in_flight_order import InFlightOrder, OrderState, TradeUpdate
        from hummingbot.core.data_type.trade_fee import AddedToCostTradeFee, TokenAmount
        from hummingbot.core.event.events import BuyOrderCompletedEvent, OrderCancelledEvent, SellOrderCompletedEvent
        from hummingbot.strategy_v2.executors.position_executor.data_types import TripleBarrierConfig
        from hummingbot.strategy_v2.models.executors import TrackedOrder

        cfg = PositionExecutorConfig(
            timestamp=self.now_sec,
            connector_name="binance_perpetual",
            trading_pair="CL-USDT",
            side=TradeType.BUY,
            amount=Decimal("0.5"),
            entry_price=Decimal("100"),
            triple_barrier_config=TripleBarrierConfig(
                open_order_type=OrderType.MARKET,
                stop_loss_order_type=OrderType.MARKET,
                take_profit_order_type=OrderType.MARKET,
                time_limit_order_type=OrderType.MARKET,
            ),
        )
        cfg._request_guard = lambda *args, **kwargs: True
        executor, _ = self._position_executor(cfg)

        def _make_order(cid: str, side: TradeType, amount: str, fill_qty: str, price: str, fee: str, state: OrderState):
            o = InFlightOrder(
                client_order_id=cid, exchange_order_id=f"ex-{cid}", trading_pair="CL-USDT",
                order_type=OrderType.MARKET, trade_type=side, price=Decimal(price),
                amount=Decimal(amount), creation_timestamp=self.now_sec, initial_state=OrderState.OPEN,
            )
            q = Decimal(fill_qty) * Decimal(price)
            o.update_with_trade_update(TradeUpdate(
                trade_id=f"tr-{cid}", client_order_id=cid, exchange_order_id=f"ex-{cid}",
                trading_pair="CL-USDT", fill_price=Decimal(price),
                fill_base_amount=Decimal(fill_qty), fill_quote_amount=q,
                fee=AddedToCostTradeFee(flat_fees=[TokenAmount(token="USDT", amount=Decimal(fee))]),
                fill_timestamp=self.now_sec,
            ))
            o.current_state = state
            return o

        open_ord = _make_order("o-open", TradeType.BUY, "0.5", "0.5", "100", "0.01", OrderState.FILLED)
        close1 = _make_order("o-c1", TradeType.SELL, "0.5", "0.2", "110", "0.01", OrderState.CANCELED)
        close2 = _make_order("o-c2", TradeType.SELL, "0.3", "0.3", "90", "0.01", OrderState.FILLED)
        tracked_map = {"o-open": open_ord, "o-c1": close1, "o-c2": close2}
        self.connector._order_tracker.fetch_order = lambda client_order_id: tracked_map.get(client_order_id)

        executor._open_order = TrackedOrder("o-open")
        executor._open_order.order = open_ord
        executor.process_order_completed_event(
            None, self.connector,
            BuyOrderCompletedEvent(self.now_sec, "o-open", "CL", "USDT", Decimal("0.5"), Decimal("50"), OrderType.MARKET),
        )
        executor._close_order = TrackedOrder("o-c1")
        executor._close_order.order = close1
        executor.process_order_canceled_event(None, self.connector, OrderCancelledEvent(self.now_sec, "o-c1"))
        # Duplicate cancel event must not double-count.
        executor.process_order_canceled_event(None, self.connector, OrderCancelledEvent(self.now_sec, "o-c1"))

        executor._close_order = TrackedOrder("o-c2")
        executor._close_order.order = close2
        executor.process_order_completed_event(
            None, self.connector,
            SellOrderCompletedEvent(self.now_sec, "o-c2", "CL", "USDT", Decimal("0.3"), Decimal("27"), OrderType.MARKET),
        )
        # Duplicate complete event and repeated reads must stay invariant.
        executor.process_order_completed_event(
            None, self.connector,
            SellOrderCompletedEvent(self.now_sec, "o-c2", "CL", "USDT", Decimal("0.3"), Decimal("27"), OrderType.MARKET),
        )
        for _ in range(2):
            self.assertEqual(executor.close_filled_amount, Decimal("0.5"))
            self.assertEqual(executor.close_filled_amount_quote, Decimal("49.00"))
            self.assertEqual(executor.get_cum_fees_quote(), Decimal("0.03"))
            self.assertEqual(executor.get_net_pnl_quote(), Decimal("-1.03"))
