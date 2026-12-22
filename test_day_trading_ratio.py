import json
import unittest

from generate_day_trading_ratio import asset_type, market_stats

# Published ratios are rounded to 2 decimals, so a correct value can differ from
# the exact ratio by up to 0.005. The epsilon absorbs floating-point error when a
# ratio lands exactly on the rounding boundary (e.g. 12.625 -> 12.62).
ROUNDING_TOLERANCE = 0.005 + 1e-9


class FormulaTests(unittest.TestCase):
    def test_market_stats_uses_average_of_buy_and_sell(self):
        result = market_stats(["1,000", "10", "400", "40", "600", "60"])
        self.assertEqual(result["daytrade_value"], 500)
        self.assertEqual(result["turnover"], 1000)
        self.assertEqual(result["ratio"], 50)

    def test_asset_classification(self):
        self.assertEqual(asset_type("2330", "台積電"), "stock")
        self.assertEqual(asset_type("0050", "元大台灣50"), "etf")
        self.assertEqual(asset_type("9103", "美德醫療-DR"), "other")


class DatasetTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        with open("day_trading_ratio_latest.json", encoding="utf-8") as handle:
            cls.data = json.load(handle)

    def test_combined_market_is_amount_weighted(self):
        markets = self.data["markets"]
        expected = (
            markets["twse"]["daytrade_value"] + markets["tpex"]["daytrade_value"]
        ) / (markets["twse"]["turnover"] + markets["tpex"]["turnover"]) * 100
        self.assertAlmostEqual(markets["combined"]["ratio"], expected, delta=ROUNDING_TOLERANCE)

    def test_stock_ratios_match_amounts(self):
        for stock in self.data["stocks"]:
            expected = stock["daytrade_value"] / stock["turnover"] * 100
            self.assertAlmostEqual(stock["ratio"], expected, delta=ROUNDING_TOLERANCE, msg=stock["code"])

    def test_latest_series_matches_cards(self):
        latest = self.data["series"][-1]
        self.assertEqual(latest["date"], self.data["as_of"])
        self.assertEqual(latest["combined_ratio"], self.data["markets"]["combined"]["ratio"])


class UIContractTests(unittest.TestCase):
    def test_market_legend_has_three_toggle_buttons(self):
        with open("day_trading_ratio.html", encoding="utf-8") as handle:
            html = handle.read()
        for series in ("combined", "twse", "tpex"):
            self.assertIn(f'data-series="{series}" aria-pressed="true"', html)

    def test_market_chart_keeps_at_least_one_visible_series(self):
        with open("day_trading_ratio.js", encoding="utf-8") as handle:
            script = handle.read()
        self.assertIn("if(visibleSeries.size===1)return", script)

    def test_stock_detail_links_to_existing_atlas_page(self):
        with open("day_trading_ratio.js", encoding="utf-8") as handle:
            script = handle.read()
        self.assertIn("/investment-tools/atlas/stocks/tw-", script)
        self.assertIn("link.hidden=stock.asset_type!=='stock'", script)


if __name__ == "__main__":
    unittest.main()
