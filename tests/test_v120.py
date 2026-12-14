import csv
import datetime as dt
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import refresh_cn_etf_history
import refresh_us_etf_history
from cross_market import (
    CST,
    _html_text,
    _source_operational_state,
    confirm_fund_status,
    default_market_calendar,
    load_fund_status,
    market_sessions,
    premium_gate,
    read_premium_history,
    refresh_fund_status,
)


class V120GovernanceTests(unittest.TestCase):
    def test_2026_calendar_blocks_known_holidays(self):
        calendar = default_market_calendar()
        cn_holiday = dt.datetime(2026, 10, 5, 10, 0, tzinfo=CST)
        us_holiday = dt.datetime(2026, 11, 26, 21, 0, tzinfo=dt.timezone.utc)
        self.assertFalse(market_sessions(cn_holiday, calendar)["cn"]["marketDay"])
        self.assertFalse(market_sessions(us_holiday, calendar)["us"]["marketDay"])

    def test_status_confirmation_requires_official_source(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "fund_state.json"
            with self.assertRaises(ValueError):
                confirm_fund_status(path, {"symbol": "513500", "subscription": "正常", "redemption": "正常"})
            confirm_fund_status(path, {
                "symbol": "513500", "subscription": "正常", "redemption": "正常",
                "sourceName": "基金公司公告", "officialUrl": "https://example.com/notice",
                "officialNavDate": "2026-11-14",
            })
            saved = load_fund_status(path)["statuses"]["513500"]
            self.assertEqual(saved["reviewState"], "confirmed")
            self.assertEqual(saved["officialNavDate"], "2026-11-14")

    def test_same_basis_premium_statistics_and_gate(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "premium.csv"
            with path.open("w", encoding="utf-8", newline="") as handle:
                writer = csv.DictWriter(handle, fieldnames=["date", "symbol", "premium_pct", "basis"])
                writer.writeheader()
                for index in range(65):
                    writer.writerow({"date": "2026-01-%02d" % ((index % 28) + 1), "symbol": "513500", "premium_pct": index / 10, "basis": "price/iopv"})
            stats = read_premium_history(path)
            self.assertEqual(stats["513500"]["state"], "可用")
            confirmed = {"statuses": {"513500": {"reviewState": "confirmed", "subscription": "正常", "redemption": "正常"}}}
            gate = premium_gate("513500", 6.4, confirmed, stats)
            self.assertFalse(gate["eligibleForCandidate"])
            self.assertTrue(any("P95" in item for item in gate["blockers"]))

    def test_official_nav_fallback_stays_separate_from_iopv_gate(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            premium_path = root / "qdii_premium_history.csv"
            premium_path.write_text("date,symbol,premium_pct,basis\n", encoding="utf-8")
            with (root / "513500.csv").open("w", encoding="utf-8", newline="") as handle:
                writer = csv.DictWriter(handle, fieldnames=["date", "close"])
                writer.writeheader()
                for index in range(65):
                    date = (dt.date(2026, 1, 1) + dt.timedelta(days=index)).isoformat()
                    writer.writerow({"date": date, "close": 1 + index / 1000})
            with (root / "qdii_nav_history.csv").open("w", encoding="utf-8", newline="") as handle:
                writer = csv.DictWriter(handle, fieldnames=["market_date", "symbol", "nav", "nav_date", "source"])
                writer.writeheader()
                for index in range(65):
                    date = (dt.date(2026, 1, 1) + dt.timedelta(days=index)).isoformat()
                    writer.writerow({
                        "market_date": date, "symbol": "513500", "nav": 1,
                        "nav_date": date, "source": "基金公司官方净值",
                    })
            stats = read_premium_history(premium_path)
            self.assertEqual(stats["513500"]["state"], "待接入")
            fallback = stats["513500"]["historicalNavFallback"]
            self.assertEqual(fallback["state"], "辅助可用")
            self.assertFalse(fallback["canUnlockTrade"])
            confirmed = {"statuses": {"513500": {"reviewState": "confirmed", "subscription": "正常", "redemption": "正常"}}}
            gate = premium_gate("513500", 1.0, confirmed, stats)
            self.assertFalse(gate["eligibleForCandidate"])
            self.assertIn("60日同口径溢价分位不可用", gate["blockers"])

    def test_html_sanitization_removes_script(self):
        self.assertEqual(_html_text(b"<style>x</style><script>y</script><p>official &amp; source</p>"), "official & source")

    def test_routine_official_scan_auto_clears_identifiable_source(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "fund_state.json"
            payload = b"<html><body>513500 ETF daily disclosure, no risk notice</body></html>"
            with patch("cross_market._http_get", return_value=(payload, "text/html")):
                outcome = refresh_fund_status(path, dt.datetime(2026, 11, 16, 10, 0, tzinfo=CST))
            record = outcome["state"]["statuses"]["513500"]
            self.assertEqual(record["reviewState"], "auto_clear")
            self.assertEqual(record["subscription"], "未发现暂停")
            self.assertEqual(record["redemption"], "未发现暂停")

    def test_auto_clear_status_is_accepted_by_premium_gate(self):
        stats = {"513500": {"state": "可用", "p80": 2.0, "p95": 3.0}}
        auto_state = {"statuses": {"513500": {"reviewState": "auto_clear", "subscription": "未发现暂停", "redemption": "未发现暂停"}}}
        gate = premium_gate("513500", 1.0, auto_state, stats)
        self.assertTrue(gate["eligibleForCandidate"])

    def test_current_513500_redemption_only_status_is_automatic(self):
        source = {"marker": "513500", "mode": "etf_creation_redemption"}
        text = "2026-11-13 513500 当前ETF申赎清单 是否允许申购：否 是否允许赎回：是"
        parsed = _source_operational_state("513500", source, text)
        self.assertIsNotNone(parsed)
        self.assertEqual(parsed["reviewState"], "auto_restricted")
        self.assertEqual(parsed["subscription"], "暂停")
        self.assertEqual(parsed["redemption"], "正常")

    def test_current_159513_premium_notice_is_automatic_risk_alert(self):
        source = {"marker": "大成纳斯达克100", "mode": "notice_feed"}
        text = "大成纳斯达克100交易型开放式指数证券投资基金（QDII）二级市场交易价格溢价风险提示及停复牌公告 2026-11-16"
        parsed = _source_operational_state("159513", source, text)
        self.assertIsNotNone(parsed)
        self.assertEqual(parsed["reviewState"], "auto_alert")
        self.assertEqual(parsed["publishedAt"], "2026-11-16")

    def test_official_scan_applies_structured_statuses_without_manual_input(self):
        def official_page(url):
            if "513500" in url:
                return "2026-11-13 513500 是否允许申购：否 是否允许赎回：是".encode(), "text/html"
            if "dcfund" in url:
                return (
                    "大成纳斯达克100交易型开放式指数证券投资基金（QDII）二级市场交易价格溢价风险提示及停复牌公告 2026-11-16".encode(),
                    "text/html",
                )
            return b"159513 ETF disclosure", "text/html"

        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "fund_state.json"
            with patch("cross_market._http_get", side_effect=official_page):
                outcome = refresh_fund_status(path, dt.datetime(2026, 11, 16, 10, 0, tzinfo=CST))
            first = outcome["state"]["statuses"]["513500"]
            second = outcome["state"]["statuses"]["159513"]
            self.assertEqual(first["reviewState"], "auto_restricted")
            self.assertEqual(second["reviewState"], "auto_alert")

    def test_restricted_status_warns_without_becoming_the_only_trade_blocker(self):
        stats = {"513500": {"state": "可用", "p80": 2.0, "p95": 3.0}}
        restricted = {"statuses": {"513500": {
            "reviewState": "auto_restricted", "subscription": "暂停", "redemption": "正常",
        }}}
        gate = premium_gate("513500", 1.0, restricted, stats)
        self.assertTrue(gate["eligibleForCandidate"])
        self.assertTrue(gate["warnings"])

    def test_automatic_risk_alert_blocks_concrete_order_advice(self):
        stats = {"159513": {"state": "可用", "p80": 2.0, "p95": 3.0}}
        alert = {"statuses": {"159513": {
            "reviewState": "auto_alert", "subscription": "公告风险提示", "redemption": "公告风险提示",
        }}}
        gate = premium_gate("159513", 1.0, alert, stats)
        self.assertFalse(gate["eligibleForCandidate"])
        self.assertTrue(any("官方来源提示" in item for item in gate["blockers"]))

    def test_us_history_updater_bootstraps_missing_files(self):
        start = dt.date(2024, 1, 1)
        rows = [(start + dt.timedelta(days=index), 100 + index, 100 + index) for index in range(260)]
        with tempfile.TemporaryDirectory() as directory:
            with patch.object(refresh_us_etf_history, "DATA_DIR", Path(directory)):
                with patch.object(refresh_us_etf_history, "fetch_daily_rows", return_value=rows):
                    result = refresh_us_etf_history.refresh_histories()
            self.assertTrue(all(item["bootstrap"] for item in result["results"]))
            self.assertTrue((Path(directory) / "VOO.csv").exists())
            self.assertTrue((Path(directory) / "QQQ.csv").exists())

    def test_cn_history_updater_bootstraps_missing_files(self):
        start = dt.date(2025, 1, 1)
        raw_rows = [(start + dt.timedelta(days=index), 1.0 + index / 1000) for index in range(130)]
        adjusted_rows = [(day, close * 0.99) for day, close in raw_rows]
        with tempfile.TemporaryDirectory() as directory:
            with patch.object(refresh_cn_etf_history, "DATA_DIR", Path(directory)):
                with patch.object(refresh_cn_etf_history, "fetch_tencent_rows", side_effect=[raw_rows, adjusted_rows]):
                    result = refresh_cn_etf_history.tencent_refresh(
                        "513500", refresh_cn_etf_history.FUNDS["513500"], raw_rows[-1][0], "test"
                    )
            self.assertTrue(result["bootstrap"])
            self.assertTrue((Path(directory) / "513500.csv").exists())


if __name__ == "__main__":
    unittest.main()
