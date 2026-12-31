"""Black box contract tests with real request identity, SDK row decoding and local storage."""

import json
from base64 import urlsafe_b64decode
from dataclasses import replace
from uuid import uuid4

import httpx
import pytest
import sqlalchemy as sa
from Crypto.Hash import keccak
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from fastapi.testclient import TestClient
from test_application import OWNER, USER, client
from test_application import live_components as live_components
from test_hosted import empty_hosted_store as empty_hosted_store
from test_ledger import url as url
from test_markets import ADDRESS
from test_markets import api as api
from test_markets import bound as bound

from hyperliquid_connectors import credentials, hosted
from hyperliquid_connectors.application import Runtime, create_app
from hyperliquid_connectors.ledger import Ledger
from hyperliquid_connectors.venue import InfoReader

ROOT = "/v1/accounts"
PLAN = ROOT + "/registration/preflight"
BODY = dict(account_name="Perpetuals", address=ADDRESS, network="mainnet")


@pytest.fixture
def fresh(live_components, api, tmp_path):
    api.account = None
    ledger = Ledger(f"sqlite:///{tmp_path}/registration.db")
    ledger.migrate()
    runtime = Runtime(ledger, live_components.reader, live_components.markets)
    yield runtime
    ledger.engine.dispose()


def test_enroll_list_sync_flat_and_revoke(fresh, api, live_components):
    app = create_app(fresh)
    with client(app) as session:
        other = client(app, "other")
        for path in (ROOT, PLAN):
            assert TestClient(app).post(path, json=BODY).status_code == 401
        assert session.get(ROOT).json()["items"] == []
        assert session.get(ROOT + "/discovery").is_success
        assert other.get("/v1/project-state/capabilities").json()["accounts"]["register"] is True
        assert session.get("/v1/project-state/capabilities").json()["accounts"]["register"]
        assert not live_components.calls
        mixed = dict(BODY, address="0x" + ADDRESS[2:].upper())
        plan = session.post(PLAN, json=mixed)
        assert plan.status_code == 200 and plan.json()["allowed"]
        assert api.account is None and not api.requests
        assert session.get(ROOT).json()["items"] == []
        result = session.post(ROOT, json=mixed)
        assert result.status_code == 201, result.text
        row = result.json()
        assert row["credential_source"] == "none" and not row["credentials_stored"]
        assert row["network"] == "mainnet" and row["unique_identifier"].endswith(ADDRESS)
        assert row["account_uid"] == api.account["uid"]
        assert session.post(ROOT, json=BODY).json() == row
        assert session.post(ROOT, json=dict(BODY, account_name="Other")).status_code == 409
        assert not api.requests and "userFillsByTime" not in live_components.calls
        uid = row["account_uid"]
        detail = ROOT + "/" + uid
        history = detail + "/holdings"
        latest = history + "/latest"
        assert (
            session.get(
                ROOT, params={"search": "perp", "active": "true", "is_paper": "false"}
            ).json()["items"][0]["uid"]
            == uid
        )
        assert session.get(ROOT + "?search=foo").json()["items"] == []
        assert session.get(ROOT + "?active=false").json()["items"] == []
        assert session.get(ROOT + "?is_paper=true").json()["items"] == []
        assert session.get(ROOT + "?ordering=owner").status_code == 400
        assert session.get(ROOT + "?offset=3").status_code == 400
        assert session.get(ROOT + "?limit=0").status_code == 422
        assert session.get(ROOT + "?limit=1&offset=1").json()["items"] == []
        assert other.get(ROOT).json()["items"] == []
        for path in (detail, latest, history, latest + "/discovery", history + "/discovery"):
            assert other.get(path).status_code == 404
            assert session.get(path).is_success, path
        assert session.get(latest).json()["items"] == []
        assert session.post(detail + "/actions/sync").json()["status"] == "succeeded"
        assert session.get(detail).json()["equity"] == "16.73"
        (position,) = session.get(latest).json()["items"]
        assert position["direction"] == -1 and position["quantity"] == "0.032"
        assert session.get(history + "?asset_identifier=missing").json()["items"] == []
        assert session.get(
            history + "?asset_identifier=missing&asset_identifier=HYPERLIQUID:PERP:ETH"
        ).json()["items"] == [position]
        live_components.state["assetPositions"].clear()
        live_components.state["time"] += 1
        assert session.post(detail + "/actions/sync").json()["result"]["holdings_rows"] == 0
    with client(create_app(fresh)) as session:
        assert session.get(detail).json()["status"] == "Flat"
        assert session.get(latest).json()["items"] == []
        assert session.get(history).json()["items"] == [position]
        assert session.get(detail).json()["credentials_stored"] is False
        fresh.ledger.revoke(uid, OWNER)
        assert session.get(ROOT).json()["items"] == []
        for path in (detail, latest, history):
            assert session.get(path).status_code == 404
        assert session.post(ROOT, json=BODY).status_code == 404


@pytest.mark.parametrize(
    "changes",
    [
        {"owner_uid": USER},
        {"account_uid": str(uuid4())},
        {"private_key": "never-echo"},
        {"address": "never-echo"},
        {"network": "staging"},
        {"address": "0x" + "0" * 40},
        {"account_name": "   "},
        {"account_name": "a\nb"},
    ],
)
def test_bad_input(fresh, live_components, changes):
    with client(create_app(fresh)) as session:
        for path in (PLAN, ROOT):
            result = session.post(path, json={**BODY, **changes})
            assert result.status_code == 422 and "never-echo" not in result.text
    assert not live_components.calls


def test_registration_independent_of_asset_inventory(fresh, live_components, api):
    with client(create_app(fresh)) as session:
        fresh.markets.config.contracts.clear()
        api.indices.clear()
        api.assets.clear()
        api.futures.clear()
        live_components.state["assetPositions"] = [
            {"position": {"coin": "NOT_REGISTERED", "szi": "3"}}
        ]
        plan = session.post(PLAN, json=BODY).json()
        assert (
            plan["allowed"] and not plan["unresolved_symbols"] and plan["would_write_holdings"] == 0
        )
        row = session.post(ROOT, json=BODY)
        assert row.status_code == 201
        assert live_components.calls == ["clearinghouseState"] * 2
        assert not api.indices and not api.futures and not api.requests
        op = session.post(ROOT + "/" + row.json()["account_uid"] + "/actions/sync").json()
        assert op["status"] == "failed" and not api.requests


def test_read_only_universe_includes_unregistered_symbols(fresh, live_components):
    path = "/v1/assets/perpetuals"
    app = create_app(fresh)
    with client(app) as session:
        assert TestClient(app).get(path + "?network=mainnet").status_code == 401
        assert session.get(path + "?network=other").status_code == 422
        rows = session.get(path + "?network=testnet").json()["items"]
        assert rows == [
            dict(
                symbol="ETH",
                native_id=1,
                size_decimals=4,
                delisted=False,
                asset_identifier="HYPERLIQUID:PERP:TESTNET:ETH",
            )
        ]
        assert len(session.get(path + "?network=mainnet&active_only=false").json()["items"]) == 2


def test_legacy_registration_uses_existing_mainnet_identity(live_components):
    with client(live_components.server()) as session:
        assert session.get("/v1/project-state/capabilities").json()["accounts"]["register"]
        assert (
            session.post(ROOT, json=dict(BODY, account_name="My wallet")).json()["uid"]
            == live_components.uid
        )


def test_registration_can_resume_after_lost_binding_write(fresh, api, monkeypatch):
    with client(create_app(fresh)) as session:
        with monkeypatch.context() as m:

            def failed(*args):
                raise TimeoutError("private diagnostic")

            m.setattr(fresh.ledger, "enroll", failed)
            result = session.post(ROOT, json=BODY)
            assert result.status_code == 503 and "diagnostic" not in result.text
        uid = api.account["uid"]
        assert not session.get(ROOT).json()["items"]
        assert session.post(ROOT, json=BODY).json()["account_uid"] == uid


def test_revoked_during_listing(live_components, monkeypatch):
    from msm.api.accounts import Account

    fetch = Account.get_many_by_unique_identifier

    def revoked(identifiers):
        rows = fetch(identifiers)
        live_components.ledger.revoke(live_components.uid, OWNER)
        return rows

    monkeypatch.setattr(Account, "get_many_by_unique_identifier", revoked)
    with client(live_components.server()) as session:
        result = session.get(ROOT)
        assert result.status_code == 404 and ADDRESS not in result.text


def test_multi_page_ledger_does_not_drop_or_duplicate_bindings(fresh):
    uids = set()
    for i in range(1, 102):
        uid = str(uuid4())
        uids.add(uid)
        fresh.ledger.enroll(uid, OWNER, "0x" + format(i, "040x"))
    assert [row["uid"] for row in fresh.ledger.owned_bindings(OWNER)] == sorted(uids)


def test_multi_user_both_networks(fresh, api, monkeypatch, empty_hosted_store):
    rows = {}
    original = api.run_row_operation

    def call(resource, operation, args):
        if resource != "account":
            return original(resource, operation, args)
        if operation == "create":
            key = args["unique_identifier"]
            assert key not in rows
            rows[key] = dict(uid=str(uuid4()), **args)
            return rows[key]
        if operation == "get_by_unique_identifier":
            return rows.get(args["unique_identifier"])
        if operation == "get_by_uid":
            return next(r for r in rows.values() if r["uid"] == str(args["uid"]))
        if operation == "get_many_by_unique_identifier":
            return {k: rows[k] for k in args["unique_identifiers"]}
        raise AssertionError(operation)

    monkeypatch.setattr(api, "run_row_operation", call)
    runtime = replace(fresh, ledger=empty_hosted_store)
    app = create_app(runtime)
    with client(app) as session:
        other = client(app, "other")
        ids = []
        for i, user in enumerate((session, other)):
            for network in ("mainnet", "testnet"):
                body = dict(BODY, network=network, account_name=f"user {i}")
                plan = user.post(PLAN, json=body).json()
                assert plan["network"] == network and plan["address"] == ADDRESS
                response = user.post(ROOT, json=body)
                assert response.status_code == 201, response.text
                row = response.json()
                assert row["is_paper"] == (network == "testnet")
                assert (
                    row["network"] == network
                    and row["unique_identifier"] == plan["account_unique_identifier"]
                )
                ids.append(row["uid"])
                assert user.post(ROOT, json=body).json()["uid"] == ids[-1]
            assert {a["uid"] for a in user.get(ROOT).json()["items"]} == set(ids[-2:])
        assert len(set(ids)) == 4
        for user, foreign in ((other, ids[:2]), (session, ids[2:])):
            for uid in foreign:
                path = ROOT + "/" + uid
                assert user.get(path).status_code == 404
                assert user.post(path + "/actions/sync").status_code == 404
                assert user.get(path + "/holdings").status_code == 404
                assert user.post(path + "/actions/remove-keys").status_code == 404


@pytest.mark.parametrize("use_hosted", [False, True])
def test_testnet_enrollment_is_scoped_and_never_used_for_reads(
    fresh, api, empty_hosted_store, use_hosted, caplog
):
    # An ephemeral local key, never sent to Hyperliquid.
    key = ec.generate_private_key(ec.SECP256K1())
    private = key.private_numbers().private_value.to_bytes(32, "big")
    public = key.public_key().public_bytes(
        serialization.Encoding.X962, serialization.PublicFormat.UncompressedPoint
    )
    agent = "0x" + keccak.new(digest_bits=256, data=public[1:]).hexdigest()[-40:]
    agents = []

    def venue(request):
        assert str(request.url) == "https://api.hyperliquid-testnet.xyz/info"
        assert private.hex() not in request.content.decode()
        body = json.loads(request.content)
        assert body.get("user", ADDRESS) == ADDRESS
        return httpx.Response(
            200,
            json={
                "meta": {"universe": [{"name": "ETH", "szDecimals": 4}]},
                "clearinghouseState": {
                    "time": 1736220955123,
                    "marginSummary": {"accountValue": "3.1"},
                    "assetPositions": [{"position": {"coin": "ETH", "szi": "0.1"}}],
                },
                "extraAgents": agents,
                "userFillsByTime": [],
            }[body["type"]],
        )

    cipher = AESGCM(AESGCM.generate_key(bit_length=256))
    db = empty_hosted_store if use_hosted else fresh.ledger
    runtime = replace(
        fresh, ledger=db, reader=InfoReader(httpx.MockTransport(venue)), cipher=cipher
    )
    app = create_app(runtime)
    with client(app) as session:
        access = session.get("/v1/project-state/configuration").json()["account_access"]
        assert access["api_wallet_enrollment"] and not access["trading_enabled"]
        row = session.post(ROOT, json=dict(BODY, network="testnet")).json()
        uid = row["uid"]
        url = ROOT + "/" + uid + "/actions/"
        path = url + "enroll-api-wallet"
        payload = dict(
            network="testnet",
            address=ADDRESS,
            api_wallet_address=agent,
            api_wallet_private_key=private.hex(),
        )

        def check(body, status):
            response = session.post(path, json=body)
            assert private.hex() not in response.text
            assert response.status_code == status, response.text

        assert client(app, "other").post(path, json=payload).status_code == 404
        check(dict(payload, owner_uid=USER), 422)
        check(dict(payload, network="mainnet"), 400)
        check(dict(payload, api_wallet_address=ADDRESS), 400)
        check(dict(payload, api_wallet_private_key="0" * 64), 400)
        check(payload, 400)
        agents.append(dict(address=agent, validUntil=1))
        check(payload, 400)
        agents[0]["validUntil"] = 4102444800000
        check(payload, 200)
        assert session.get(ROOT).json()["items"][0]["api_wallet_address"] == agent
        locator = db.binding(uid, OWNER)
        if use_hosted:
            sealed = hosted._read(sa.select(hosted.wallets.c.envelope))[0]["envelope"]
        else:
            from hyperliquid_connectors.ledger import wallets

            with db.engine.connect() as conn:
                sealed = conn.execute(sa.select(wallets.c.envelope)).scalar_one()
        assert private.hex() not in sealed
        raw = urlsafe_b64decode(sealed.removeprefix("v1."))
        assert (
            cipher.decrypt(raw[:12], raw[12:], credentials.context(uid, OWNER, locator, agent))
            == private
        )
        check(payload, 200)
        assert session.post(url + "remove-keys").json()["keys_removed"]
        assert db.wallet_agent(uid, OWNER) is None
        assert session.post(url + "sync").json()["status"] == "succeeded"
        assert api.requests[0].account.is_paper
        check(payload, 200)
        db.revoke(uid, OWNER)
        check(payload, 404)
        assert private.hex() not in caplog.text
