"""Original perpetuals. Every ordinal is local to one complete network catalog."""

from typing import Literal
from uuid import UUID

from ms_markets_connectors.services import markets
from ms_markets_connectors.services.instrument_sync import (
    Perpetual,
    ensure_catalog_rows,
    perpetual_universe,
)
from ms_markets_connectors.services.sync_context import counted
from msm.api.indices import Index
from pydantic import BaseModel

from .binding import PREFIX

Network = Literal["mainnet", "testnet"]


def suffix(network: Network, symbol: str) -> str:
    if network not in ("mainnet", "testnet"):
        raise ValueError("Invalid network")
    # Keep all existing mainnet identities, including the original ETH contract.
    return ("TESTNET:" if network == "testnet" else "") + symbol


def asset_key(network: Network, coin: str) -> str:
    return PREFIX + suffix(network, coin)


def oracle_key(network: Network, coin: str) -> str:
    return "HYPERLIQUID:ORACLE:" + suffix(network, coin)


def catalog(universe: list[dict]) -> dict[str, Perpetual]:
    return perpetual_universe(
        (row["name"], row["szDecimals"], row.get("isDelisted", False)) for row in universe
    )


class Listing(BaseModel):
    symbol: str
    native_id: int
    size_decimals: int
    delisted: bool
    asset_identifier: str


class Universe(BaseModel):
    network: Network
    items: list[Listing]


def listings(network: Network, universe: list[dict], active_only: bool) -> Universe:
    return Universe(
        network=network,
        items=[
            Listing(
                symbol=entry.symbol,
                native_id=entry.native_id,
                size_decimals=entry.size_decimals,
                delisted=entry.delisted,
                asset_identifier=asset_key(network, entry.symbol),
            )
            for entry in catalog(universe).values()
            if not active_only or not entry.delisted
        ],
    )


def resolve_oracles(network: Network, symbols: list[str]) -> dict[str, UUID]:
    """Create missing oracle references only. Never change an existing index."""
    names = {oracle_key(network, coin): coin for coin in symbols}

    def verified(keys):
        rows = markets.read_in_batches(
            lambda batch: counted("markets", Index.get_many_by_unique_identifier, batch).values(),
            keys,
        )
        result = {}
        for row in rows:
            if (
                row.unique_identifier in result
                or row.index_type != "crypto"
                or row.calculation_method != "custom"
                or row.value_format != "decimal"
            ):
                raise ValueError("Incompatible Hyperliquid oracle")
            result[row.unique_identifier] = row.uid
        return result

    def create(key):
        label = "Hyperliquid Testnet" if network == "testnet" else "Hyperliquid"
        return counted(
            "markets",
            Index.create,
            unique_identifier=key,
            index_type="crypto",
            display_name=f"{label} {names[key]} oracle (USD)",
            calculation_method="custom",
            value_format="decimal",
        )

    def missing(keys):
        return {row.unique_identifier: row.uid for row in markets.each_together(create, keys)}

    uids = ensure_catalog_rows(names, read_verified=verified, create_missing=missing)
    return {names[key]: uid for key, uid in uids.items()}
