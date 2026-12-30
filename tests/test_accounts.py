"""Black box contract tests with real request identity, SDK row decoding and local storage."""

import json
from uuid import uuid4

import pytest
from fastapi.testclient import TestClient
from test_application import OWNER, USER, client
from test_application import live_components as live_components
from test_ledger import url as url
from test_markets import ADDRESS
from test_markets import api as api
from test_markets import bound as bound

from hyperliquid_connectors.accounts import approvals
from hyperliquid_connectors.application import Runtime, create_app
from hyperliquid_connectors.ledger import Ledger

ROOT = "/v1/accounts"
PLAN = ROOT + "/registration/preflight"
BODY = dict(account_name="Perpetuals", address=ADDRESS, network="mainnet")


@pytest.fixture
def fresh(live_components, api, tmp_path):
    api.account = None
    ledger = Ledger(f"sqlite:///{tmp_path}/registration.db")
    ledger.migrate()
    runtime = Runtime(ledger, live_components.reader, live_components.markets, {ADDRESS: USER})
    yield runtime
    ledger.engine.dispose()


def test_enroll_list_sync_flat_and_revoke(fresh, api, live_components):
    app = create_app(fresh)
    with client(app) as session:
        other = client(app, "other")
        for path in (ROOT, PLAN):
            assert TestClient(app).post(path, json=BODY).status_code == 401
            assert other.post(path, json=BODY).status_code == 404
        assert session.get(ROOT).json()["items"] == []
        assert session.get(ROOT + "/discovery").is_success
        assert other.get("/v1/project-state/capabilities").json()["accounts"]["register"] is False
        assert session.get("/v1/project-state/capabilities").json()["accounts"]["register"]
        assert not live_components.calls
        mixed = dict(BODY, address="0x" + ADDRESS[2:].upper())
        plan = session.post(PLAN, json=mixed)
        assert plan.status_code == 200 and plan.json()["allowed"]
        assert api.account is None and not api.requests
        assert session.get(ROOT).json()["items"] == []
        fresh.approved.clear()
        assert session.post(ROOT, json=BODY).status_code == 404
        fresh.approved[ADDRESS] = USER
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
        fresh.approved[ADDRESS] = str(uuid4())
        assert session.post(PLAN, json=BODY).status_code == 404
        fresh.approved[ADDRESS] = USER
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
        {"network": "testnet"},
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


def test_blockers_checked_on_create(fresh, live_components, api):
    with client(create_app(fresh)) as session:
        assert session.post(ROOT, json=dict(BODY, address="0x" + "11" * 20)).status_code == 404
        assert session.post(PLAN, json=BODY).json()["allowed"]
        # The approved instruments can change between review and confirmation.
        fresh.markets.config.contracts.clear()
        assert session.post(PLAN, json=BODY).json()["unresolved_symbols"] == ["ETH"]
        assert session.post(ROOT, json=BODY).status_code == 409
        assert api.account is None


def test_operator_policy(monkeypatch):
    entry = dict(address=ADDRESS, owner_uid=USER)
    monkeypatch.delenv("HYPERLIQUID_REGISTRATION_APPROVALS", raising=False)
    assert approvals() == {}
    monkeypatch.setenv("HYPERLIQUID_REGISTRATION_APPROVALS", json.dumps([entry]))
    assert approvals() == {ADDRESS: USER}
    monkeypatch.setenv("HYPERLIQUID_REGISTRATION_APPROVALS", json.dumps([entry, entry]))
    with pytest.raises(ValueError):
        approvals()


def test_no_grants_disables_registration_without_hiding_existing_accounts(
    live_components, monkeypatch
):
    monkeypatch.delenv("HYPERLIQUID_REGISTRATION_APPROVALS", raising=False)
    with client(live_components.server()) as session:
        assert not session.get("/v1/project-state/capabilities").json()["accounts"]["register"]
        assert session.post(PLAN, json=BODY).status_code == 404
        assert session.post(ROOT, json=BODY).status_code == 404
        assert session.get(ROOT).json()["items"][0]["uid"] == live_components.uid
        assert not live_components.calls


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
