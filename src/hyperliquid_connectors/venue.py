"""Read the original perpetuals market through the public Hyperliquid info endpoint."""

import re
import threading
import time
from decimal import Decimal
from typing import Annotated, Literal

import httpx
from ms_markets_connectors.services.sync_context import current_sync
from pydantic import BaseModel, Field, TypeAdapter, ValidationError

_INFO = {
    "mainnet": "https://api.hyperliquid.xyz",
    "testnet": "https://api.hyperliquid-testnet.xyz",
}
_LIMIT = 2_000
_RETENTION = 10_000
_MAX_BYTES = 4 * 1024 * 1024
_INTERVAL = 0.25
_gate = threading.Lock()
_next_request = 0.0


class VenueError(RuntimeError):
    """The venue failed or returned an unusable result."""


def _remaining(deadline):
    seconds = deadline - time.monotonic()
    if seconds <= 0:
        raise VenueError("Venue deadline exceeded")
    return seconds


def _pace(deadline):
    global _next_request
    with _gate:
        delay = max(0, _next_request - time.monotonic())
        if delay >= _remaining(deadline):
            raise VenueError("Venue rate limit exceeded")
        _next_request = time.monotonic() + delay + _INTERVAL
    if delay:
        time.sleep(delay)


def _fetch(client, deadline, body, model):
    for attempt in range(3):
        _pace(deadline)
        timeout = min(5.0, _remaining(deadline))
        delay = 0.5 * 2**attempt
        try:
            if ctx := current_sync():
                ctx.count("venue")
            with client.stream("POST", "/info", json=body, timeout=timeout) as response:
                if response.status_code == 200:
                    if response.headers.get("content-encoding", "identity") != "identity":
                        raise VenueError("Unexpected response encoding")
                    data = bytearray()
                    for chunk in response.iter_bytes():
                        _remaining(deadline)
                        if len(data) + len(chunk) > _MAX_BYTES:
                            raise VenueError("Oversized venue response")
                        data.extend(chunk)
                    return model.validate_json(data, strict=True)
                if response.status_code not in (408, 429, 500, 502, 503, 504):
                    raise VenueError("Venue request rejected")
                retry = response.headers.get("retry-after")
                if retry:
                    if not re.fullmatch(r"[0-9]{1,6}", retry):
                        raise VenueError("Venue unavailable")
                    delay = max(delay, int(retry))
        except httpx.TransportError:
            pass
        except ValidationError:
            raise VenueError("Malformed venue response") from None
        if attempt == 2 or delay >= _remaining(deadline):
            raise VenueError("Venue unavailable")
        time.sleep(delay)


_Number = Annotated[str, Field(pattern=r"^-?[0-9]+(\.[0-9]+)?$", max_length=80)]
_Coin = Annotated[str, Field(pattern=r"^[a-zA-Z0-9_.-]{1,64}$")]
_UInt = Annotated[int, Field(ge=0, le=2**63 - 1)]


class _Asset(BaseModel):
    name: _Coin
    szDecimals: int = Field(ge=0, le=8)
    isDelisted: bool = False


class _Agent(BaseModel):
    address: str = Field(pattern=r"^0x[0-9a-fA-F]{40}$")
    validUntil: _UInt


class _Meta(BaseModel):
    collateralToken: Literal[0] = 0
    universe: list[_Asset] = Field(min_length=1)


class _Margin(BaseModel):
    accountValue: _Number


class _Position(BaseModel):
    coin: _Coin
    szi: _Number


class _Holding(BaseModel):
    position: _Position


class _Review(BaseModel):
    marginSummary: _Margin


class _State(_Review):
    time: int = Field(gt=0, le=253402300799999)
    assetPositions: list[_Holding]


class _Fill(BaseModel):
    coin: str = Field(min_length=1, max_length=128)
    tid: _UInt
    time: _UInt
    sz: _Number
    px: _Number
    side: Literal["A", "B"]


_META = TypeAdapter(_Meta)
_STATE = TypeAdapter(_State)
_FILLS = TypeAdapter(list[_Fill])


def _catalog(client, deadline):
    meta = _fetch(client, deadline, {"type": "meta"}, _META)
    assets = {asset.name: asset for asset in meta.universe}
    if len(assets) != len(meta.universe):
        raise VenueError("Duplicate perpetual")
    return assets


def _validate_size(assets, coin, size):
    if coin not in assets:
        raise VenueError("Unknown perpetual")
    if len(size.partition(".")[2].rstrip("0")) > assets[coin].szDecimals:
        raise VenueError("Invalid size precision")


def _history(client, deadline, user, start, end, assets):
    # All markets consume the venue's page and retention limits.
    seen = {}
    fills = []
    coverage = "partial: only the latest 10000 venue fills are accessible"
    for _ in range(12):
        page = _fetch(
            client,
            deadline,
            {
                "type": "userFillsByTime",
                "user": user,
                "startTime": start,
                "endTime": end,
                "aggregateByTime": False,
            },
            _FILLS,
        )
        if len(page) > _LIMIT:
            raise VenueError("Invalid fill page size")
        newest = start
        for fill in page:
            if not start <= fill.time <= end:
                raise VenueError("Fill outside requested window")
            newest = max(newest, fill.time)
            coin = fill.coin
            price, size = Decimal(fill.px), Decimal(fill.sz)
            if price <= 0 or size <= 0:
                raise VenueError("Invalid fill terms")
            key = (coin, fill.tid)
            terms = (fill.time, price, size, fill.side)
            if key in seen:
                if seen[key] != terms:
                    raise VenueError("Conflicting fill")
                continue
            seen[key] = terms
            if coin.startswith("@") or "/" in coin or ":" in coin:
                continue
            # Today's lot step cannot validate an execution from an older market regime.
            # Preserve the venue's exact positive quantity for reconciliation.
            if coin not in assets:
                raise VenueError("Unknown historical perpetual")
            fills.append(fill.model_dump())
        if len(seen) > _RETENTION:
            raise VenueError("Inconsistent fill history")
        if len(page) < _LIMIT or len(seen) == _RETENTION:
            break
        if newest == start:
            coverage = "partial: page saturated at one millisecond"
            break
        start = newest  # Inclusive replay catches ties across pages.
    else:
        coverage = "partial: fill page budget reached"
    fills.sort(key=lambda row: (row["time"], row["coin"], row["tid"]))
    return fills, coverage


class InfoReader:
    """Caller must authorize the address. Times are inclusive UTC epoch milliseconds."""

    def __init__(self, transport: httpx.BaseTransport | None = None):
        self.transport = transport

    def active_agent(self, address: str, agent: str, *, network: str) -> bool:
        """Only named extra agents have a verifiable delegation expiry."""
        with self._client(network) as client:
            rows = _fetch(
                client,
                time.monotonic() + 15,
                {"type": "extraAgents", "user": address},
                TypeAdapter(list[_Agent]),
            )
        return any(
            row.address.lower() == agent and row.validUntil > int(time.time() * 1000)
            for row in rows
        )

    def _client(self, network="mainnet"):
        return httpx.Client(
            base_url=_INFO[network],
            transport=self.transport,
            trust_env=False,
            follow_redirects=False,
            headers={"Accept-Encoding": "identity"},
        )

    def universe(self, *, network="mainnet") -> list[dict]:
        with self._client(network) as client:
            return [
                asset.model_dump() for asset in _catalog(client, time.monotonic() + 15).values()
            ]

    def review(self, address: str, *, network="mainnet") -> dict:
        """Read the equity summary without requiring catalog or position coverage."""
        if not re.fullmatch(r"0x[0-9a-fA-F]{40}", address):
            raise ValueError("Invalid address")
        with self._client(network) as client:
            state = _fetch(
                client,
                time.monotonic() + 15,
                {"type": "clearinghouseState", "user": address.lower()},
                TypeAdapter(_Review),
            )
        return {"address": address.lower(), "equity": state.marginSummary.accountValue}

    def read(self, address: str, *, since_ms: int | None = None, network="mainnet") -> dict:
        if not isinstance(address, str) or not re.fullmatch(r"0x[0-9a-fA-F]{40}", address):
            raise ValueError("Invalid address")
        if since_ms is not None and (type(since_ms) is not int or since_ms < 0):
            raise ValueError("Invalid window start")
        address = address.lower()
        deadline = time.monotonic() + 30
        with self._client(network) as client:
            assets = _catalog(client, deadline)
            state = _fetch(
                client,
                deadline,
                {"type": "clearinghouseState", "user": address},
                _STATE,
            )
            start = since_ms or 0
            if start > state.time:
                raise ValueError("Window starts after the snapshot")
            positions = {}
            for holding in state.assetPositions:
                pos = holding.position
                _validate_size(assets, pos.coin, pos.szi)
                if pos.coin in positions:
                    raise VenueError("Duplicate position")
                positions[pos.coin] = pos.szi
            fills, coverage = _history(client, deadline, address, start, state.time, assets)
        _remaining(deadline)
        return {
            "address": address,
            "network": network,
            "time_ms": state.time,
            "equity": state.marginSummary.accountValue,
            "universe": [asset.model_dump() for asset in assets.values()],
            "positions": positions,
            "fills": fills,
            "coverage": coverage,
        }
