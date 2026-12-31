"""Exercise a new installation with SDK row encoding and isolated hosted ledger tables."""

import json
from types import SimpleNamespace
from unittest.mock import Mock
from uuid import uuid4

import httpx
import pytest
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from test_application import client
from test_hosted import empty_hosted_store as empty_hosted_store
from test_markets import ADDRESS
from test_markets import api as api

from hyperliquid_connectors import application, operator, production, venue
from hyperliquid_connectors.discovery import COLLATERAL, DiscoveryError, proposed
from hyperliquid_connectors.markets import PREFIX, MarketsPublisher

UNIVERSE = [
    dict(name="OLD", szDecimals=0, isDelisted=True),
    dict(name="ETH", szDecimals=4),
    dict(name="BTC", szDecimals=5),
]


@pytest.fixture
def catalog(api, monkeypatch):
    api.collateral["unique_identifier"] = COLLATERAL
    api.indices.append(dict(api.indices[0], uid=str(uuid4()), unique_identifier="BTC-INDEX"))
    original = api.run_row_operation

    def rows(resource, operation, args):
        match resource, operation:
            case "calendar", "get_by_unique_identifier":
                return (
                    api.calendar
                    if api.calendar["unique_identifier"] == args["unique_identifier"]
                    else None
                )
            case "asset", "get_by_unique_identifier" if args["unique_identifier"] == COLLATERAL:
                return api.collateral
            case "index", "get_many_by_unique_identifier":
                return {
                    r["unique_identifier"]: r
                    for r in api.indices
                    if r["unique_identifier"] in args["unique_identifiers"]
                }
            case "asset", "get_many_by_unique_identifier":
                return {
                    key: api.assets[key] for key in args["unique_identifiers"] if key in api.assets
                }
            case "future", "upsert":
                uid = str(uuid4())
                row = dict(asset_uid=uid, **args["payload"])
                key = row["unique_identifier"]
                assert key not in api.assets
                api.assets[key] = dict(uid=uid, unique_identifier=key, asset_type="future")
                api.futures.append(row)
                return row
            case "future", "filter" if args.get("kinds"):
                assert args["kinds"] == ["PERPETUAL"]
                start = args["offset"]
                return api.futures[start : start + args["limit"]]
            case "asset-calendar", "calendars_of":
                return {key: api.calendar for key in api.assets}
        return original(resource, operation, args)

    monkeypatch.setattr(api, "run_row_operation", rows)
    return api


def bootstrap(catalog, tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(venue.InfoReader, "universe", lambda _: UNIVERSE)
    options = ["--calendar", "24H", "--index-pattern", "{coin}-INDEX"]
    operator.main(["plan", *options])
    plan = json.loads(capsys.readouterr().out)
    assert set(plan) == {"BTC", "ETH"} and not catalog.futures
    assert plan["BTC"]["terms"]["metadata"]["native_id"] == 2
    approved = tmp_path / "approved.json"
    approved.write_text(json.dumps(plan))
    operator.main(["register", *options, "--approved-plan", str(approved)])
    assert len(catalog.futures) == 2
    return json.loads(capsys.readouterr().out)


@pytest.mark.parametrize("network", ["mainnet", "testnet"])
def test_clean_install(network, catalog, tmp_path, monkeypatch, capsys, empty_hosted_store):
    for name in ("HYPERLIQUID_MARKETS_CONFIG", "HYPERLIQUID_REGISTRATION_APPROVALS"):
        monkeypatch.delenv(name, raising=False)
    context = SimpleNamespace(
        is_authenticated_runtime=True,
        organization_environment_uid=str(uuid4()),
        code_repository_branch_uid=str(uuid4()),
    )
    monkeypatch.setattr(production, "require_code_repository_branch_context", lambda _: context)
    monkeypatch.setenv("HYPERLIQUID_STORAGE", "metatables")
    monkeypatch.setattr(application, "production_cipher", lambda: AESGCM(AESGCM.generate_key(256)))
    monkeypatch.setattr(venue, "_INTERVAL", 0)
    monkeypatch.setenv("MAINSEQUENCE_ENDPOINT", "https://identity.invalid")
    users = {"Bearer owner": str(uuid4()), "Bearer other": str(uuid4())}

    def identity(endpoint, *, headers, **kwargs):
        assert endpoint == "https://identity.invalid/api/v1/users/me/"
        return Mock(status_code=200, json=lambda: {"uid": users[headers["Authorization"]]})

    monkeypatch.setattr("requests.get", identity)

    def info(request):
        expected = "api.hyperliquid.xyz" if network == "mainnet" else "api.hyperliquid-testnet.xyz"
        assert request.url.host == expected and request.url.path == "/info"
        body = json.loads(request.content)
        if body["type"] != "meta":
            assert body["user"] == ADDRESS
        universe = UNIVERSE if network == "mainnet" else list(reversed(UNIVERSE))
        return httpx.Response(
            200,
            json={
                "meta": {"universe": universe},
                "clearinghouseState": {
                    "time": 1736220955123,
                    "marginSummary": {"accountValue": "10"},
                    "assetPositions": [{"position": {"coin": "BTC", "szi": "0.02"}}],
                },
                "userFillsByTime": [],
            }[body["type"]],
        )

    monkeypatch.setattr(
        application, "InfoReader", lambda: venue.InfoReader(httpx.MockTransport(info))
    )
    components = application.configured()
    with pytest.raises(DiscoveryError, match="register"):
        components.ready()
    verified = bootstrap(catalog, tmp_path, monkeypatch, capsys)
    assert components.ready()
    assert components.markets.config.model_dump(mode="json") == verified
    app = application.create_app()
    with client(app) as own:
        body = {"account_name": "A", "address": ADDRESS, "network": network}
        assert own.post("/v1/accounts/registration/preflight", json=body).json()["allowed"]
        assert not catalog.account
        account = own.post("/v1/accounts", json=body).json()
        uid = account["uid"]
        assert account["is_paper"] == (network == "testnet")
        path = "/v1/accounts/" + uid
        assert client(app, "other").get(path).status_code == 404
        result = own.post(path + "/actions/sync").json()
        assert result["status"] == "succeeded", result
        assert result["result"]["holdings_set_uid"]
    with client(application.create_app()) as restart:
        assert restart.get(path).json()["uid"] == uid
        assert restart.post("/v1/accounts", json=body).json()["uid"] == uid
    assert len(catalog.futures) == 2


def test_discovery_fails_closed(catalog, monkeypatch, tmp_path, capsys):
    with pytest.raises(DiscoveryError, match="calendar"):
        proposed(UNIVERSE, "wrong", "{coin}-INDEX", [])
    with pytest.raises(DiscoveryError, match="indices"):
        proposed(UNIVERSE, "24H", "unknown-{coin}", [])
    assert not catalog.futures
    bootstrap(catalog, tmp_path, monkeypatch, capsys)
    catalog.futures[0]["metadata"]["network"] = "testnet"
    with pytest.raises(DiscoveryError, match="Conflicting"):
        MarketsPublisher.from_registry().ready()
    assert not catalog.requests


def test_public_source_and_upgrade_guards():
    import re
    from pathlib import Path

    import yaml

    root = Path(__file__).resolve().parents[1]
    code = [
        p
        for folder in ("src", "api")
        for p in (root / folder).rglob("*")
        if p.suffix in {".py", ".json", ".yaml", ".toml"}
    ]
    assert code
    for path in code:
        source = path.read_text()
        if re.search(
            r"(?i)\b(?:[\da-f]{8}(-[\da-f]{4}){3}-[\da-f]{12}|[\da-f]{32}|0x[\da-f]{40})\b|\.main-sequence\.app|HYPERLIQUID_REGISTRATION_APPROVALS",
            source,
        ):
            pytest.fail(f"Remove embedded deployment identifiers from {path}")
    workflow = yaml.safe_load((root / ".mainsequence/workflows/hyperliquid.yaml").read_text())
    assert workflow["scope"]["environments"] == ["production"]
    api = next(r for r in workflow["resources"] if r["key"] == "hyperliquid")
    assert api["spec"]["public_ingress"] == []
    assert all("*" not in host for host in api["spec"].get("cors_allowed_origins", []))
    assert workflow["execution"]["steps"]["deploy"]["needs"] == ["migrate"]


def test_foreign_override_is_rejected(monkeypatch):
    context = SimpleNamespace(
        is_authenticated_runtime=True, organization_environment_uid=str(uuid4())
    )
    monkeypatch.setattr(production, "require_code_repository_branch_context", lambda _: context)
    monkeypatch.setenv("MARKETS_API_RELEASE_UID", str(uuid4()))
    with pytest.raises(RuntimeError, match="overrides"):
        production.production_publisher()
