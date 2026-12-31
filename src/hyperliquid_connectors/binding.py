"""One immutable ledger locator per watch. Raw v1 addresses remain mainnet-only."""

import re
from dataclasses import dataclass

from ms_markets_connectors.services.address import scoped_address_key

PREFIX = "HYPERLIQUID:PERP:"


@dataclass(frozen=True)
class Wallet:
    network: str
    address: str

    @property
    def paper(self):
        return self.network == "testnet"

    def scoped(self, owner):
        return scoped_address_key(owner, market=PREFIX, network=self.network, address=self.address)

    @classmethod
    def parse(cls, locator, owner=None):
        match = re.fullmatch(r"(?:(mainnet|testnet):[0-9a-f]{32}:)?(0x[0-9a-f]{40})", locator)
        if not match:
            raise ValueError("Invalid wallet binding")
        wallet = cls(match[1] or "mainnet", match[2])
        if match[1] and owner is not None and wallet.scoped(owner) != locator:
            raise PermissionError
        return wallet
