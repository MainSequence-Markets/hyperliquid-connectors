"""Discover Markets identities in the active environment. No catalog writes here."""

import os
import re
from collections.abc import Sequence

from ms_markets_connectors.services import markets
from msm.api.assets import Asset, AssetCalendar
from msm.api.calendars import Calendar
from msm.api.derivatives import Future
from msm.api.indices import Index

from .markets import PREFIX, Config, Contract

COLLATERAL = "HYPERLIQUID:USDC"


class DiscoveryError(ValueError):
    """Sanitized operator guidance for missing catalog dependencies."""


def _config(calendar_uid, contracts):
    collateral = Asset.get_by_unique_identifier(COLLATERAL)
    if (
        not collateral
        or collateral.unique_identifier != COLLATERAL
        or collateral.asset_type not in {"crypto", "currency"}
    ):
        raise DiscoveryError("Missing or incompatible Hyperliquid collateral")
    return Config(
        calendar_uid=calendar_uid,
        margin_asset_uid=collateral.uid,
        settlement_asset_uid=collateral.uid,
        collateral_identifier=COLLATERAL,
        quote_unit="USD",
        contracts=contracts,
    )


def registered() -> Config:
    """Load operator-registered original perps, including existing installations."""
    contracts = {}
    seen = set()
    size = markets.MARKETS_BATCH_SIZE
    for page in range(100):
        rows = Future.filter(kinds=["PERPETUAL"], limit=size, offset=page * size)
        if len(rows) > size:
            raise DiscoveryError("Unexpected Markets page size")
        for future in rows:
            if future.asset_uid in seen:
                raise DiscoveryError("Unstable Markets pagination")
            seen.add(future.asset_uid)
            key = future.unique_identifier
            if not key.startswith(PREFIX) or key.startswith(PREFIX + "TESTNET:"):
                continue
            coin = key.removeprefix(PREFIX)
            meta = future.metadata or {}
            if (
                not re.fullmatch(r"[a-zA-Z0-9_.-]{1,64}", coin)
                or coin in contracts
                or meta.get("network") != "mainnet"
                or meta.get("dex") != ""
                or meta.get("coin") != coin
            ):
                raise DiscoveryError("Conflicting Hyperliquid registry")
            contracts[coin] = Contract(
                native_id=meta.get("native_id"),
                sz_decimals=meta.get("szDecimals"),
                underlying_index_uid=future.underlying_index_uid,
                asset_uid=future.asset_uid,
            )
        if len(rows) < size:
            break
    else:
        raise DiscoveryError("Markets catalog exceeded discovery budget")
    identifier = os.environ.get("HYPERLIQUID_CALENDAR_IDENTIFIER")
    if not contracts or identifier is not None:
        trading = _calendar(identifier if identifier is not None else "CRYPTO_24_7")
        if not contracts:
            return _config(trading.uid, {})

    links = {}
    for batch in markets.batches(PREFIX + name for name in contracts):
        links.update(AssetCalendar.calendars_of(batch))
    calendars = {links[PREFIX + name].uid for name in contracts if links.get(PREFIX + name)}
    if len(calendars) != 1 or any(not links.get(PREFIX + name) for name in contracts):
        raise DiscoveryError("Missing or conflicting instrument calendars")
    uid = calendars.pop()
    if identifier is not None and trading.uid != uid:
        raise DiscoveryError("Configured calendar conflicts with existing contracts")
    return _config(uid, contracts)


def _calendar(calendar: str):
    trading = Calendar.get_by_unique_identifier(calendar)
    if not trading or trading.unique_identifier != calendar or trading.source_identifier != "24/7":
        raise DiscoveryError("Missing or incompatible 24/7 calendar")
    return trading


def proposed(universe: list[dict], calendar: str, pattern: str, symbols: Sequence[str]) -> Config:
    """Build a candidate using semantic identifiers and unfiltered native ordinals."""
    if pattern.count("{coin}") != 1 or not calendar.strip():
        raise DiscoveryError("Provide a trading calendar and an index pattern containing {coin}")
    trading = _calendar(calendar)
    available = {
        row["name"]: (i, row["szDecimals"])
        for i, row in enumerate(universe)
        if not row.get("isDelisted", False)
    }
    names = list(symbols) if symbols else list(available)
    if not names or len(set(names)) != len(names) or not set(names) <= available.keys():
        raise DiscoveryError("Unknown, delisted or duplicate symbols")
    keys = {name: pattern.replace("{coin}", name) for name in names}
    indices = {}
    for batch in markets.batches(keys.values()):
        indices.update(Index.get_many_by_unique_identifier(batch))
    missing = [
        coin
        for coin, key in keys.items()
        if not indices.get(key) or indices[key].unique_identifier != key
    ]
    if missing:
        raise DiscoveryError("Missing underlying indices for " + ", ".join(sorted(missing)))
    return _config(
        trading.uid,
        {
            name: Contract(
                native_id=available[name][0],
                sz_decimals=available[name][1],
                underlying_index_uid=indices[key].uid,
            )
            for name, key in keys.items()
        },
    )
