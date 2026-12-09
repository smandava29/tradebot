"""Exchange adapters; concrete adapters are lazily imported with their optional dependencies."""

from .alpaca import AlpacaCredentials, AlpacaPriceFeed
from .base import Exchange, Product

__all__ = ["Exchange", "Product", "AlpacaCredentials", "AlpacaPriceFeed", "CoinbaseExchange", "CoinExExchange", "ETradeExchange"]


def __getattr__(name: str):
    if name == "CoinbaseExchange":
        from .coinbase import CoinbaseExchange
        return CoinbaseExchange
    if name == "CoinExExchange":
        from .coinex import CoinExExchange
        return CoinExExchange
    if name == "ETradeExchange":
        from .etrade import ETradeExchange
        return ETradeExchange
    raise AttributeError(name)
