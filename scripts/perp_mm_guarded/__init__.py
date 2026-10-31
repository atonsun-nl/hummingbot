"""Ancient Finch 2.0 pure-python core.

This package must stay importable without Hummingbot C-extensions. Do not import
``main`` from here.
"""

from .bollinger import BollingerMetrics, calculate_bollinger
from .config import AncientFinchCoreConfig, ExecutionState, GridDirection, MarketRegime, RiskPolicyId
from .grid_geometry import GridGeometry, calculate_grid_geometry
from .grid_risk import CandidateLevel, GridRiskResult, PositionLot, size_grid
from .regime_engine import RegimeDecision, RegimeEngine, RegimeMetrics
from .trend_engine import TrendEngine, TrendMetrics

__all__ = [
    "AncientFinchCoreConfig",
    "BollingerMetrics",
    "CandidateLevel",
    "ExecutionState",
    "GridDirection",
    "GridGeometry",
    "GridRiskResult",
    "MarketRegime",
    "PositionLot",
    "RegimeDecision",
    "RegimeEngine",
    "RegimeMetrics",
    "RiskPolicyId",
    "TrendEngine",
    "TrendMetrics",
    "calculate_bollinger",
    "calculate_grid_geometry",
    "size_grid",
]
