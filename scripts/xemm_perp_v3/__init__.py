"""
XEMM Perp Tiered Scanner v3 — Modular Package.

Re-exports the Config and Strategy classes for convenient access.
"""
from .config import XEMMPerpTieredScannerConfig
from .main import XEMMPerpTieredScanner
from .perp_executor import PerpXEMMExecutor

__all__ = [
    "XEMMPerpTieredScanner",
    "XEMMPerpTieredScannerConfig",
    "PerpXEMMExecutor",
]
