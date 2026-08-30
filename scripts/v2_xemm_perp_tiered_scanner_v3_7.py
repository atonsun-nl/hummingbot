"""
XEMM Perp Tiered Scanner v3.7 — Entry Point.

This thin wrapper is detected by Hummingbot's script loader.
All logic lives in the xemm_perp_v3 package.
"""
import os

try:
    from .xemm_perp_v3.config import XEMMPerpTieredScannerConfig as _BaseConfig
    from .xemm_perp_v3.main import XEMMPerpTieredScanner as _BaseStrategy
except ImportError:
    from xemm_perp_v3.config import XEMMPerpTieredScannerConfig as _BaseConfig
    from xemm_perp_v3.main import XEMMPerpTieredScanner as _BaseStrategy


class XEMMPerpTieredScannerConfig(_BaseConfig):
    script_file_name: str = os.path.basename(__file__)


class XEMMPerpTieredScanner(_BaseStrategy):
    pass
