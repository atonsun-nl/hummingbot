import unittest
from pathlib import Path


ROOT = Path(__file__).parents[3]
V4 = ROOT / "scripts" / "xemm_perp_v4"


class XEMMPerpV4SourceInvariantTests(unittest.TestCase):
    def test_wrapper_isolated_from_v3(self):
        wrapper = (ROOT / "scripts" / "v2_xemm_perp_tiered_scanner_v4.py").read_text()
        self.assertIn("xemm_perp_v4", wrapper)
        self.assertNotIn("from .xemm_perp_v3", wrapper)

    def test_bybit_adapter_fixes_positions_and_enables_native_limit_maker(self):
        source = (V4 / "bybit_adapter.py").read_text()
        self.assertIn('position_msg.get("positionIdx"', source)
        self.assertIn('position_msg.get("unrealisedPnl"', source)
        self.assertIn("supported.append(OrderType.LIMIT_MAKER)", source)
        self.assertIn("add_rate_limits", source)

    def test_executor_hedges_fill_event_and_uses_limit_maker(self):
        source = (V4 / "perp_executor.py").read_text()
        self.assertIn("def process_order_filled_event", source)
        self.assertIn("self._flush_partial_hedge()", source)
        self.assertIn("order_type=OrderType.LIMIT_MAKER", source)
        self.assertIn("waiting for the terminal event before replacement", source)

    def test_loss_making_timeout_is_opt_in(self):
        source = (V4 / "config.py").read_text()
        self.assertIn("force_market_close_on_timeout: bool", source)
        self.assertIn("market_close_on_requeue_exhaustion: bool", source)
        self.assertGreaterEqual(source.count("default=False"), 2)


if __name__ == "__main__":
    unittest.main()
