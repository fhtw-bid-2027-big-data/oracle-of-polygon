import json
import os
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import Mock, patch

import requests

from polygon.enrich import main
from polygon.etherscan import enrichment_row


class EnrichmentExportTests(unittest.TestCase):
    wallet = "0x70889280ab106f3e298cb0f6cff634a95dad0086"

    def run_export(self, cache, *, live):
        with TemporaryDirectory() as directory:
            shortlist = Path(directory) / "shortlist.csv"
            shortlist.write_text(f"wallet\n{self.wallet}\n", encoding="utf-8")
            output = Path(directory) / "enrichment.jsonl"
            args = [
                "enrich",
                "--run-id", "test-run",
                "--wallets", str(shortlist),
                "--output", str(output),
            ]
            if live:
                args.append("--live")
            with (
                patch("sys.argv", args),
                patch("polygon.enrich.EnrichmentCache", return_value=cache),
                patch("builtins.print"),
            ):
                self.assertEqual(main(), 0)
            return output.read_text(encoding="utf-8")

    def test_http_failure_does_not_persist_the_request_url(self):
        def too_many_requests(url, *, params, **kwargs):
            response = requests.Response()
            response.url = requests.Request("GET", url, params=params).prepare().url
            response.status_code = 429
            return response

        cache = Mock()
        cache.get.return_value = None
        with (
            patch.dict(os.environ, {"ETHERSCAN_API_KEY": "fixture-key"}),
            patch("polygon.etherscan.requests.get", side_effect=too_many_requests),
        ):
            exported = self.run_export(cache, live=True)

        row = json.loads(exported)
        self.assertEqual(row["run_id"], "test-run")
        self.assertEqual(row["lookup_status"], "error")
        self.assertEqual(row["evidence_ref"], "etherscan-error:http-429")
        self.assertNotIn("fixture-key", exported)
        self.assertNotIn("apikey", exported)
        cache.put.assert_called_once()
        self.assertEqual(cache.put.call_args.args[0]["evidence_ref"], row["evidence_ref"])

    def test_live_lookup_refreshes_a_cached_empty_result(self):
        cache = Mock()
        cache.get.return_value = enrichment_row(self.wallet, "empty")
        transfer = enrichment_row(
            self.wallet,
            "ok",
            earliest_inbound_utc="2026-06-01T10:00:00Z",
            collateral_contract="0xc011a7e12a19f7b1f670d46f03b03f3342e82dfb",
            evidence_ref="etherscan-v2:1:0xpusd",
        )
        with patch("polygon.enrich.find_inbound_collateral", return_value=transfer) as lookup:
            offline = json.loads(self.run_export(cache, live=False))
            lookup.assert_not_called()
            cache.put.assert_not_called()
            live = json.loads(self.run_export(cache, live=True))
            cache.get.return_value = cache.put.call_args.args[0]
            replay = json.loads(self.run_export(cache, live=True))

        self.assertEqual(offline["lookup_status"], "empty")
        self.assertEqual(live["lookup_status"], "ok")
        self.assertEqual(live["collateral_contract"], transfer["collateral_contract"])
        self.assertEqual(replay, live)
        lookup.assert_called_once_with(self.wallet)
        cache.put.assert_called_once()


if __name__ == "__main__":
    unittest.main()
