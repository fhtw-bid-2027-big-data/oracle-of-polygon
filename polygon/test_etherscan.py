import unittest

from polygon.etherscan import find_inbound_collateral


class MockResponse:
    def __init__(self, payload):
        self.payload = payload

    def raise_for_status(self):
        return None

    def json(self):
        return self.payload


class MockSession:
    def __init__(self, payload):
        self.payload = payload

    def get(self, *args, **kwargs):
        return MockResponse(self.payload)


class EtherscanAdapterTests(unittest.TestCase):
    wallet = "0x70889280ab106f3e298cb0f6cff634a95dad0086"

    def test_returns_earliest_positive_incoming_usdc(self):
        row = find_inbound_collateral(
            self.wallet,
            api_key="fixture-key",
            session=MockSession({
                "status": "1",
                "message": "OK",
                "result": [
                    {
                        "blockNumber": "1",
                        "timeStamp": "1700000000",
                        "hash": "0xtransfer",
                        "from": "0x0000000000000000000000000000000000000001",
                        "to": self.wallet,
                        "contractAddress": "0x2791bca1f2de4661ed88a30c99a7a9449aa84174",
                        "value": "100",
                        "tokenDecimal": "6",
                    }
                ],
            }),
        )
        self.assertEqual(row["lookup_status"], "ok")
        self.assertEqual(row["wallet"], self.wallet)
        self.assertEqual(row["earliest_inbound_utc"], "2023-11-14T22:13:20Z")
        self.assertEqual(row["collateral_contract"], "0x2791bca1f2de4661ed88a30c99a7a9449aa84174")

    def test_outgoing_and_zero_transfers_are_empty(self):
        row = find_inbound_collateral(
            self.wallet,
            api_key="fixture-key",
            session=MockSession({
                "status": "1",
                "message": "OK",
                "result": [
                    {
                        "blockNumber": "1",
                        "timeStamp": "1700000000",
                        "hash": "0xoutgoing",
                        "from": self.wallet,
                        "to": "0x0000000000000000000000000000000000000001",
                        "contractAddress": "0x2791bca1f2de4661ed88a30c99a7a9449aa84174",
                        "value": "100",
                        "tokenDecimal": "6",
                    }
                ],
            }),
        )
        self.assertEqual(row["lookup_status"], "empty")

    def test_api_error_is_reported(self):
        row = find_inbound_collateral(
            self.wallet,
            api_key="",
            session=MockSession({}),
        )
        self.assertEqual(row["lookup_status"], "error")


if __name__ == "__main__":
    unittest.main()
