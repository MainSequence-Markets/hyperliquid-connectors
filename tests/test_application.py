"""Hosted components exercised through the real request middleware with offline peers."""

import json
from types import SimpleNamespace
from unittest.mock import Mock
from uuid import uuid4

import httpx
import pytest
from fastapi.testclient import TestClient
from ms_markets_connectors.contracts.account_sync import (
    ACCOUNT_SYNC_PATH,
    OPERATION_PATH,
    AccountSyncOperation,
)
from ms_markets_connectors.services.ownership import AccountOwner
from ms_markets_connectors.testing.reader import assert_reader_readback, assert_reader_surface
from test_hosted import empty_hosted_store as empty_hosted_store
from test_ledger import url as url
from test_markets import ADDRESS, UNIVERSE
from test_markets import api as api
from test_markets import bound as bound

from hyperliquid_connectors import application, operator, venue
from hyperliquid_connectors.application import Runtime, create_app
from hyperliquid_connectors.ledger import Ledger

READY = "/v1/project-state/readiness"
USER = str(uuid4())
OWNER = AccountOwner.main_sequence_user(USER)


@pytest.fixture
def live_components(url, bound, monkeypatch):
    markets, uid = bound
    ledger = Ledger(url)
    ledger.migrate()
    ledger.enroll(uid, OWNER, ADDRESS)
    tokens = {"Bearer owner": USER, "Bearer other": str(uuid4())}

    def identity(endpoint, *, headers, **kwargs):
        assert endpoint == "https://identity.invalid/api/v1/users/me/"
        reply = Mock(status_code=200)
        reply.json.return_value = {"uid": tokens[headers["Authorization"]]}
        return reply

    monkeypatch.setenv("MAINSEQUENCE_ENDPOINT", "https://identity.invalid")
    monkeypatch.setattr("requests.get", identity)
    monkeypatch.setattr(venue, "_INTERVAL", 0)
    monkeypatch.setattr(venue, "_next_request", 0)
    state = {
        "time": 1736220955123,
        "marginSummary": {"accountValue": "16.73"},
        "assetPositions": [{"position": {"coin": "ETH", "szi": "-0.032"}}],
    }
    fills = [
        {"coin": "ETH", "tid": 7, "time": state["time"], "px": "121.05", "sz": "0.032", "side": "A"}
    ]
    calls = []

    def info(request):
        body = json.loads(request.content)
        assert request.url.path == "/info"
        if body["type"] != "meta":
            assert body["user"] == ADDRESS
        calls.append(body["type"])
        return httpx.Response(
            200,
            json={
                "meta": {"universe": UNIVERSE},
                "clearinghouseState": state,
                "userFillsByTime": fills,
            }[body["type"]],
        )

    reader = venue.InfoReader(httpx.MockTransport(info))

    def server():
        return create_app(Runtime(Ledger(url), reader, markets))

    return SimpleNamespace(
        server=server,
        reader=reader,
        markets=markets,
        ledger=ledger,
        uid=uid,
        sync=ACCOUNT_SYNC_PATH.format(account_uid=uid),
        calls=calls,
        state=state,
        fills=fills,
    )


def client(app, who="owner"):
    return TestClient(app, headers={"Authorization": "Bearer " + who})


def test_release_round_trip(live_components, api):
    env = live_components
    app = env.server()
    assert_reader_surface(
        app,
        additional={
            ("GET", READY),
            ("GET", "/v1/assets/perpetuals"),
            ("GET", "/v1/project-state/configuration"),
            ("POST", "/v1/accounts/{account_uid}/actions/enroll-api-wallet"),
            ("POST", "/v1/accounts/{account_uid}/actions/remove-keys"),
            ("POST", OPERATION_PATH + "/actions/recover"),
            ("GET", "/v1/accounts"),
            ("GET", "/v1/accounts/discovery"),
            ("POST", "/v1/accounts"),
            ("POST", "/v1/accounts/registration/preflight"),
            ("GET", "/v1/accounts/{account_uid}"),
            ("GET", "/v1/accounts/{account_uid}/holdings"),
            ("GET", "/v1/accounts/{account_uid}/holdings/latest"),
            ("GET", "/v1/accounts/{account_uid}/holdings/discovery"),
            ("GET", "/v1/accounts/{account_uid}/holdings/latest/discovery"),
        },
    )
    with client(app) as owner:
        assert owner.get(READY).json() == {"ready": True}
        assert client(app, "other").post(env.sync).status_code == 404
        assert TestClient(app).post(env.sync).status_code == 401
        assert not env.calls
        response = owner.post(env.sync)
        assert response.status_code == 200
        op = AccountSyncOperation.model_validate(response.json())
        assert op.status == "succeeded"
        assert op.result.holdings_set_uid == api.header["uid"]
        assert op.result.extra["new_fill_count"] == 1
        assert op.result.extra["positions"] == {"ETH": "-0.032"}
        assert api.requests[0].positions[0].direction == -1
    app = env.server()
    with client(app) as owner:
        before = len(env.calls)
        assert_reader_readback(owner, client(app, "other"), TestClient(app), op)
        assert len(env.calls) == before
        assert owner.post(env.sync).json()["result"]["extra"]["new_fill_count"] == 0
        env.fills[0]["px"] = "122.1"
        assert owner.post(env.sync).json()["status"] == "failed"
        env.fills.clear()
        env.state["assetPositions"].clear()
        env.state["time"] += 10
        flat = owner.post(env.sync).json()["result"]
        assert flat["holdings_set_uid"] == api.header["uid"] != op.result.holdings_set_uid
        assert flat["holdings_rows"] == 0 and flat["extra"]["positions"] == {}
        assert owner.post(env.sync).json()["result"]["holdings_set_uid"] == api.header["uid"]
        assert len(api.requests) == 1
        env.ledger.revoke(env.uid, OWNER)
        assert owner.get(OPERATION_PATH.format(operation_uid=op.operation_uid)).status_code == 404
        assert owner.post(env.sync).status_code == 404


def test_recover_without_second_venue_read(live_components, api, monkeypatch):
    env = live_components
    app = env.server()
    with client(app) as owner:
        with monkeypatch.context() as m:
            m.setattr(env.markets, "publish", Mock(side_effect=TimeoutError("private diagnostic")))
            response = owner.post(env.sync)
        assert "private diagnostic" not in response.text
        op = response.json()
        assert op["error"]["code"] == "publication_unresolved"
        path = OPERATION_PATH.format(operation_uid=op["operation_uid"])
        blocked = owner.post(env.sync)
        assert blocked.status_code == 409 and blocked.headers["location"] == path
    app = env.server()
    with client(app) as owner:
        recover = path + "/actions/recover"
        assert client(app, "other").post(recover).status_code == 404
        assert owner.post(recover).json()["status"] == "succeeded"
        assert owner.post(recover).json() == owner.get(path).json()
        assert len(api.requests) == 1 and len(env.calls) == 3


def test_readiness_redaction_and_operator(live_components, monkeypatch):
    env = live_components
    app = env.server()
    with client(app) as owner:
        response = owner.get("/v1/operations/invalid-sensitive-value")
        assert response.status_code == 422 and "invalid-sensitive-value" not in response.text
        monkeypatch.setattr(
            env.markets, "ready", Mock(side_effect=RuntimeError("private diagnostic"))
        )
        response = owner.get(READY)
        assert response.status_code == 503 and "private diagnostic" not in response.text
    monkeypatch.setattr(operator, "database", lambda: env.ledger)
    monkeypatch.setattr(operator, "publisher", lambda: env.markets)
    assert (
        operator.main(
            ["enroll", "--account-uid", env.uid, "--owner-uid", USER, "--address", ADDRESS]
        )
        == 0
    )
    assert operator.main(["revoke", "--account-uid", env.uid, "--owner-uid", USER]) == 0
    with pytest.raises(PermissionError):
        env.ledger.binding(env.uid, OWNER)


def test_mismatched_registered_address_blocks_info(live_components, api):
    env = live_components
    api.account["unique_identifier"] = "different"
    with client(env.server()) as owner:
        assert owner.post(env.sync).json()["status"] == "failed"
    assert not env.calls and not api.requests


def test_requester_precedes_caller(live_components, monkeypatch, empty_hosted_store, api):
    """Verify local test assertions with the SDK's hosted middleware."""
    from time import time

    import jwt
    from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
    from mainsequence.server.caller_assertions import (
        ASSERTION_HEADER,
        ASSERTION_TYPE,
        CallerAssertionVerifier,
    )

    release, environment, caller = (str(uuid4()) for _ in range(3))
    issuer = "https://issuer.invalid"
    monkeypatch.setenv("MAINSEQUENCE_CALLER_AUTH_MODE", "assertion")
    monkeypatch.setenv("MAINSEQUENCE_CALLER_ASSERTION_ISSUER", issuer)
    monkeypatch.setenv("MAINSEQUENCE_CALLER_ASSERTION_JWKS_URL", issuer + "/jwks")
    monkeypatch.setenv("MAINSEQUENCE_ORGANIZATION_ENVIRONMENT_UID", environment)
    monkeypatch.setenv("APP_NAME", release)
    key = Ed25519PrivateKey.generate()
    public = json.loads(jwt.algorithms.OKPAlgorithm.to_jwk(key.public_key()))
    public.update(kid="local", alg="EdDSA", use="sig")
    monkeypatch.setattr(
        CallerAssertionVerifier, "_fetch_public_keys", lambda self: {"keys": [public]}
    )

    def assertion(user, target=environment):
        now = int(time())
        payload = dict(
            iss=issuer,
            aud=f"urn:mainsequence:fapi:{release}",
            sub=caller,
            resource_release_uid=release,
            organization_environment_uid=target,
            iat=now,
            nbf=now,
            exp=now + 60,
            is_organization_admin=False,
            requester={"sub": user, "is_organization_admin": False},
        )
        token = jwt.encode(
            payload, key, algorithm="EdDSA", headers={"typ": ASSERTION_TYPE, "kid": "local"}
        )
        return {ASSERTION_HEADER: token}

    env = live_components
    with TestClient(env.server()) as session:
        assert session.post(env.sync, headers=assertion(USER, str(uuid4()))).status_code == 401
        assert session.post(env.sync, headers=assertion(str(uuid4()))).status_code == 404
        assert not env.calls
        assert session.post(env.sync, headers=assertion(USER)).json()["status"] == "succeeded"

    # Start with a new Markets account and the hosted MetaTables ledger. The signed
    # requester owns registration and readback, even when the caller is a gateway.
    api.account = None
    api.headers.clear()
    api.snapshots.clear()
    env.calls.clear()
    runtime = Runtime(empty_hosted_store, env.reader, env.markets)
    body = {"account_name": "Hosted", "address": ADDRESS, "network": "mainnet"}
    with TestClient(create_app(runtime)) as session:
        accounts = "/v1/accounts"
        assert session.get(accounts, headers=assertion(caller)).json()["items"] == []
        assert not env.calls
        review = session.post(
            accounts + "/registration/preflight", headers=assertion(USER), json=body
        )
        assert review.json()["allowed"] and not api.account
        registered = session.post(accounts, headers=assertion(USER), json=body)
        assert registered.status_code == 201
        uid = registered.json()["account_uid"]
        detail = accounts + "/" + uid
        assert session.get(accounts, headers=assertion(USER)).json()["items"][0]["uid"] == uid
        assert session.get(detail, headers=assertion(caller)).status_code == 404
        op = session.post(detail + "/actions/sync", headers=assertion(USER)).json()
        assert op["status"] == "succeeded"
        assert (
            session.get(detail + "/holdings/latest", headers=assertion(USER)).json()["items"][0][
                "direction"
            ]
            == -1
        )
    reopened = Runtime(application.HostedLedger(), env.reader, env.markets)
    with TestClient(create_app(reopened)) as session:
        assert session.get(detail, headers=assertion(USER)).json()["status"] == "Positions open"
        env.state["assetPositions"].clear()
        env.state["time"] += 1
        assert (
            session.post(detail + "/actions/sync", headers=assertion(USER)).json()["result"][
                "holdings_rows"
            ]
            == 0
        )
        assert (
            session.get(detail + "/holdings/latest", headers=assertion(USER)).json()["items"] == []
        )
        assert (
            session.get(detail + "/holdings", headers=assertion(USER)).json()["items"][0][
                "direction"
            ]
            == -1
        )
        reopened.ledger.revoke(uid, OWNER)
        assert session.post(accounts, headers=assertion(USER), json=body).status_code == 404


def test_configured_entry_point(url, bound, monkeypatch, tmp_path):
    if isinstance(url, str):
        monkeypatch.setenv("HYPERLIQUID_DATABASE_URL", url)
        with pytest.raises(ValueError):
            application.database()
        return
    config = tmp_path / "markets.json"
    config.write_text(bound[0].config.model_dump_json())
    monkeypatch.setenv("HYPERLIQUID_MARKETS_CONFIG", str(config))
    monkeypatch.setenv("HYPERLIQUID_DATABASE_URL", url.render_as_string(hide_password=False))
    assert operator.main(["migrate"]) == 0
    assert operator.main(["check"]) == 0
    with TestClient(application.app) as session:
        assert session.get(READY).status_code == 401
        assert application.app.state.runtime.ready()


def test_missing_configuration_fails_closed(monkeypatch):
    monkeypatch.delenv("HYPERLIQUID_DATABASE_URL", raising=False)
    with pytest.raises(RuntimeError, match="startup failed"), TestClient(application.app):
        pass


def test_warm_sync_call_budget_and_safe_metrics(live_components):
    env = live_components
    app = env.server()
    reports = []

    @app.middleware("http")
    async def observe(request, call_next):
        response = await call_next(request)
        reports.append(request.state.platform_log_fields["data"]["sync"])
        return response

    with client(app) as owner:
        assert owner.post(env.sync).json()["status"] == "succeeded"
        env.state["time"] += 1
        env.fills.clear()
        assert owner.post(env.sync).json()["status"] == "succeeded"
    cold, warm = reports
    assert cold["counts"]["instrument_misses"] == 1
    assert warm["counts"]["instrument_hits"] == 1
    assert warm["counts"]["markets"] == 6
    assert warm["counts"]["venue"] == 3
    assert {"instruments", "publication", "venue"} <= warm["durations_ms"].keys()
    assert env.uid not in json.dumps(reports) and ADDRESS not in json.dumps(reports)
