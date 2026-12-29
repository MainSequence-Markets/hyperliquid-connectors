import json

import httpx
import pytest

from hyperliquid_connectors import venue

ADDRESS = "0x" + "aB" * 20
META = {
    "universe": [
        {"name": "OLD", "szDecimals": 0, "isDelisted": True},
        {"name": "BTC", "szDecimals": 4},
    ]
}
STATE = {
    "time": 50_000,
    "marginSummary": {"accountValue": "123.4567890123456789"},
    "assetPositions": [
        {"position": {"coin": "BTC", "szi": "-1.0001"}},
        {"position": {"coin": "OLD", "szi": "0"}},
    ],
}
FILL = {"coin": "BTC", "tid": 7, "time": 10, "sz": "1.0", "px": "123.45", "side": "A"}


@pytest.fixture(autouse=True)
def fast(monkeypatch):
    monkeypatch.setattr(venue, "_INTERVAL", 0)
    monkeypatch.setattr(venue, "_next_request", 0)


def reader(*responses):
    queue = iter(responses)
    bodies = []

    def handle(request):
        assert request.method == "POST"
        assert str(request.url) == "https://api.hyperliquid.xyz/info"
        assert request.headers["accept-encoding"] == "identity"
        assert 0 < request.extensions["timeout"]["read"] <= 5
        bodies.append(json.loads(request.content))
        value = next(queue)
        if isinstance(value, Exception):
            raise value
        if isinstance(value, httpx.Response):
            return value
        return httpx.Response(200, json=value)

    return venue.InfoReader(transport=httpx.MockTransport(handle)), bodies


def test_catalog_only():
    client, calls = reader(META)
    assert [a["name"] for a in client.universe()] == ["OLD", "BTC"]
    assert calls == [{"type": "meta"}]


def test_read(monkeypatch):
    monkeypatch.setattr(venue, "_LIMIT", 4)
    mixed = [{**FILL, "coin": symbol} for symbol in ("@1", "A/B", "dex:BTC")]
    second = {**FILL, "tid": 8, "side": "B"}
    client, calls = reader(META, STATE, [*mixed, FILL], [second, {**FILL, "sz": "1.00"}])
    result = client.read(ADDRESS, since_ms=2)
    assert json.loads(json.dumps(result)) == result
    assert result["equity"] == "123.4567890123456789"
    assert result["positions"] == {"OLD": "0", "BTC": "-1.0001"}
    assert result["universe"][0]["isDelisted"]
    assert result["fills"] == [FILL, second]
    assert result["coverage"].startswith("partial")
    assert result["address"] == ADDRESS.lower()
    assert calls == [
        {"type": "meta"},
        {"type": "clearinghouseState", "user": ADDRESS.lower()},
        *[
            {
                "type": "userFillsByTime",
                "user": ADDRESS.lower(),
                "startTime": start,
                "endTime": result["time_ms"],
                "aggregateByTime": False,
            }
            for start in (2, 10)
        ],
    ]


def test_tied_page_cannot_progress(monkeypatch):
    monkeypatch.setattr(venue, "_LIMIT", 2)
    page = [FILL, {**FILL, "tid": 8}]
    client, calls = reader(META, STATE, page, page)
    out = client.read(ADDRESS)
    assert out["fills"] == page
    assert "saturated" in out["coverage"]
    assert len(calls) == 4


def test_retention():
    history = [{**FILL, "time": i, "tid": i} for i in range(1, 10001)]
    pages = [history[start : start + 2000] for start in range(0, len(history), 1999)]
    client, _ = reader(META, STATE, *pages)
    out = client.read(ADDRESS)
    assert out["fills"] == history
    assert "partial" in out["coverage"]


def test_history_preserves_prior_precision_but_current_positions_follow_catalog():
    historical = {**FILL, "sz": "0.0000123"}
    client, _ = reader(META, STATE, [historical])
    assert client.read(ADDRESS)["fills"] == [historical]
    client, _ = reader(
        META, {**STATE, "assetPositions": [{"position": {"coin": "BTC", "szi": "0.0000123"}}]}
    )
    with pytest.raises(venue.VenueError, match="precision"):
        client.read(ADDRESS)


@pytest.mark.parametrize(
    "changes",
    [
        {"coin": "MISSING"},
        {"px": "NaN"},
        {"px": 1},
        {"sz": "1.00001"},
        {"sz": "0"},
        {"sz": "-1"},
        {"tid": True},
        {"time": 50001},
        {"side": "S"},
        {"px": "2.00"},
    ],
)
def test_bad_or_conflicting_fill(changes):
    client, _ = reader(META, STATE, [FILL, {**FILL, **changes}])
    with pytest.raises(venue.VenueError):
        client.read(ADDRESS)


@pytest.mark.parametrize(
    "responses",
    [
        [httpx.Response(200, content=b"??")],
        [httpx.Response(302, headers={"location": "https://other.invalid"})],
        [httpx.Response(200, content=b" " * (venue._MAX_BYTES + 1))],
        [{"universe": META["universe"] * 2}],
        [META, {**STATE, "marginSummary": {"accountValue": "Infinity"}}],
        [META, {**STATE, "assetPositions": STATE["assetPositions"] * 2}],
        [
            META,
            {
                **STATE,
                "assetPositions": [{"position": {"coin": "UNKNOWN", "szi": "1"}}],
            },
        ],
    ],
)
def test_bad_upstream(responses):
    client, calls = reader(*responses)
    with pytest.raises(venue.VenueError):
        client.read(ADDRESS)
    assert len(calls) == len(responses)


def test_backoff(monkeypatch):
    delays = []
    monkeypatch.setattr(venue.time, "sleep", delays.append)
    client, calls = reader(
        httpx.ReadTimeout("timeout"),
        httpx.Response(429, headers={"retry-after": "2"}),
        META,
        STATE,
        [],
    )
    assert client.read(ADDRESS)["fills"] == []
    assert delays == [0.5, 2]
    assert len(calls) == 5
    client, calls = reader(*[httpx.Response(503) for _ in range(3)])
    with pytest.raises(venue.VenueError):
        client.read(ADDRESS)
    assert len(calls) == 3


def test_deadline():
    client, calls = reader(httpx.Response(429, headers={"retry-after": "60"}))
    with pytest.raises(venue.VenueError):
        client.read(ADDRESS)
    assert len(calls) == 1


@pytest.mark.parametrize("address,since", [("bad", None), (ADDRESS, -1), (ADDRESS, False)])
def test_reject_invalid_input_before_request(address, since):
    client, calls = reader()
    with pytest.raises(ValueError):
        client.read(address, since_ms=since)
    assert not calls
