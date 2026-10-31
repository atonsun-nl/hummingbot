"""Run focused checks against this checkout's Python code and locally built native extensions."""

import importlib.machinery
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[5]
RUNTIME = ROOT.parent / ".tmp" / "bitfinex-runtime-linux"


if __name__ == "__main__":
    if not any(
        (ROOT / "hummingbot" / "connector" / ("exchange_base" + suffix)).exists()
        for suffix in importlib.machinery.EXTENSION_SUFFIXES
    ):
        raise RuntimeError("Build this checkout's Cython extensions in Ubuntu before running checks")
    sys.path.insert(0, str(ROOT))
    sys.path.insert(1, str(RUNTIME))  # pytest plugins only; no binary fallback for hummingbot
    os.environ["PYTEST_DISABLE_PLUGIN_AUTOLOAD"] = "1"
    import pytest

    print(f"Hummingbot source and locally built native extensions: {ROOT}", flush=True)
    if "--public-smoke" in sys.argv:
        import runpy

        runpy.run_path(str(Path(__file__).with_name("public_smoke.py")), run_name="__main__")
    else:
        raise SystemExit(
            pytest.main(
                [
                    str(Path(__file__).with_name("test_bitfinex_perpetual_connector.py")),
                    str(Path(__file__).with_name("test_bitfinex_perpetual_user_stream_calc.py")),
                    str(Path(__file__).with_name("test_bitfinex_perpetual_order_book_data_source.py")),
                    "-q",
                    "-p",
                    "pytest_timeout",
                    "-p",
                    "pytest_asyncio.plugin",
                    "--timeout=90",
                    *sys.argv[1:],
                ]
            )
        )
