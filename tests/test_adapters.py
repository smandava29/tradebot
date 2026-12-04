import base64
import asyncio
import hashlib
import hmac
import importlib.util
import json
import unittest
from decimal import Decimal

ADAPTERS_AVAILABLE = importlib.util.find_spec("cryptography") is not None and importlib.util.find_spec("websockets") is not None


@unittest.skipUnless(ADAPTERS_AVAILABLE, "install project dependencies to verify exchange adapters")
class AdapterTests(unittest.TestCase):
    def test_coinbase_es256_jwt_contains_rest_uri_claim(self) -> None:
        from cryptography.hazmat.primitives import serialization
        from cryptography.hazmat.primitives.asymmetric import ec
        from tradebot.exchanges.coinbase import CoinbaseAuth, CoinbaseCredentials

        key = ec.generate_private_key(ec.SECP256R1())
        pem = key.private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8,
                                serialization.NoEncryption()).decode()
        token = CoinbaseAuth(CoinbaseCredentials("organizations/org/apiKeys/key", pem)).jwt(
            uri="GET api.coinbase.com/api/v3/brokerage/accounts")
        _, payload, signature = token.split(".")
        decoded = json.loads(base64.urlsafe_b64decode(payload + "=" * (-len(payload) % 4)))
        self.assertEqual(decoded["uri"], "GET api.coinbase.com/api/v3/brokerage/accounts")
        self.assertEqual(decoded["iss"], "cdp")
        self.assertTrue(signature)

    def test_coinex_private_request_signature_uses_exact_message(self) -> None:
        from tradebot.exchanges.coinex import CoinExCredentials, CoinExExchange

        exchange = CoinExExchange(CoinExCredentials("key", "secret"))
        prepared, timestamp = "GET/spot/order-status?market=BTCUSDT&order_id=7" + "1700000000000", "1700000000000"
        headers = exchange._headers(prepared, timestamp)
        expected = hmac.new(b"secret", prepared.encode(), hashlib.sha256).hexdigest()
        self.assertEqual(headers["X-COINEX-SIGN"], expected)
        self.assertEqual(headers["X-COINEX-TIMESTAMP"], timestamp)

    def test_coinex_order_parser_normalizes_uuid_and_fees(self) -> None:
        async def run() -> None:
            from tradebot.exchanges.coinex import CoinExCredentials, CoinExExchange, CoinExProduct

            product = CoinExProduct(CoinExExchange(CoinExCredentials("key", "secret")), "BTCUSDT", Decimal("0.001"))
            order = product._parse_order({"order_id": "5", "client_id": "12345678123456781234567812345678",
                                          "side": "buy", "status": "filled", "filled_amount": "2",
                                          "filled_value": "200", "quote_fee": "1.2", "quote_ccy_fee": "1.3",
                                          "created_at": 1_700_000_000_000, "updated_at": 1_700_000_001_000})
            self.assertEqual(order.client_id, "12345678-1234-5678-1234-567812345678")
            self.assertEqual(order.filled_price, Decimal("100"))
            self.assertEqual(order.fee, Decimal("1.3"))
            self.assertTrue(order.done)
        asyncio.run(run())

    def test_etrade_oauth_header_contains_required_fields(self) -> None:
        from tradebot.exchanges.etrade import ETradeCredentials, ETradeExchange

        exchange = ETradeExchange(ETradeCredentials("consumer", "consumer-secret", "token", "token-secret", "account"))
        header = exchange._authorization("GET", "/v1/market/quote/AAPL.json")
        self.assertTrue(header.startswith("OAuth "))
        for key in ("oauth_consumer_key", "oauth_nonce", "oauth_signature", "oauth_timestamp", "oauth_token"):
            self.assertIn(key + "=", header)
