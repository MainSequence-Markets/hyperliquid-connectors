"""Exercise SDK argument encoding, row result decoding and receipt validation offline."""

import json
from datetime import datetime
from decimal import Decimal
from uuid import uuid4

import pytest
from msm.api.accounts import AccountRegistrationRequest, AccountRegistrationResponse
from msm.api.remote import active_remote_backend, use_remote_backend, use_runtime_backend
from msm.client import LazyRemoteBackend

from hyperliquid_connectors.holdings import read_snapshot
from hyperliquid_connectors.markets import MarketsPublisher

ADDRESS = "0x" + "ab" * 20
UNIVERSE = [{"name": "OLD", "szDecimals": 0, "isDelisted": True}, {"name": "ETH", "szDecimals": 4}]
KEY = "HYPERLIQUID:PERP:ETH"
SNAPSHOT = dict(
    address=ADDRESS,
    time_ms=1736220955123,
    universe=UNIVERSE,
    equity="17.1",
    fills=[],
    coverage="partial",
    positions={"ETH": "-0.0320", "OLD": "0"},
)


class Double:
    def __init__(self):
        cal, usdc, index = (str(uuid4()) for _ in range(3))
        self.config = dict(
            calendar_uid=cal,
            margin_asset_uid=usdc,
            settlement_asset_uid=usdc,
            quote_unit="USD",
            contracts={"ETH": dict(native_id=1, sz_decimals=4, underlying_index_uid=index)},
        )
        self.calendar = dict(
            uid=cal,
            source_identifier="24/7",
            calendar_type="TRADING",
            unique_identifier="24H",
            display_name="Crypto",
        )
        self.collateral = dict(uid=usdc, unique_identifier="USDC", asset_type="crypto")
        self.indices = [
            dict(
                uid=index,
                unique_identifier="ETH-INDEX",
                display_name="Ether",
                index_type="crypto",
                calculation_method="external",
                value_format="decimal",
            )
        ]
        self.futures = []
        self.assets = {}
        self.account = None
        self.header = None
        self.headers = {}
        self.snapshots = {}
        self.requests = []
        self.lost_response = False

    def run_row_operation(self, resource, operation, args):
        match resource, operation:
            case "account", "get_by_unique_identifier" | "get_by_uid":
                return self.account
            case "account", "get_many_by_unique_identifier":
                assert self.account and args["unique_identifiers"] == [
                    self.account["unique_identifier"]
                ]
                return {self.account["unique_identifier"]: self.account}
            case "account-holdings", "get_many":
                assert args["account_uid"] == self.account["uid"]
                return [
                    self.snapshots[k] for k in sorted(self.snapshots, reverse=True)[: args["limit"]]
                ]
            case "account", "create":
                assert self.account is None
                self.account = dict(uid=str(uuid4()), **args)
                return self.account
            case "calendar", "get_by_uid":
                return self.calendar
            case "asset", "get_by_uid":
                return self.collateral
            case "index", "get_many_by_unique_identifier":
                return {
                    i["unique_identifier"]: i
                    for i in self.indices
                    if i["unique_identifier"] in args["unique_identifiers"]
                }
            case "index", "create":
                row = dict(uid=str(uuid4()), **args)
                self.indices.append(row)
                return row
            case "index", "filter_by_uids":
                return [i for i in self.indices if i["uid"] in args["uids"]]
            case "asset", "get_many_by_unique_identifier":
                return {k: self.assets[k] for k in args["unique_identifiers"] if k in self.assets}
            case "asset", "get_by_unique_identifier":
                return self.assets.get(args["unique_identifier"])
            case "future", "upsert":
                uid = str(uuid4())
                assert not self.futures
                self.futures.append(dict(asset_uid=uid, **args["payload"]))
                self.assets[KEY] = dict(uid=uid, unique_identifier=KEY, asset_type="future")
                return self.futures[0]
            case "future", "upsert_many":
                new = []
                for payload in args["payloads"]:
                    uid = str(uuid4())
                    key = payload["unique_identifier"]
                    assert key not in self.assets
                    self.assets[key] = dict(uid=uid, unique_identifier=key, asset_type="future")
                    new.append(dict(asset_uid=uid, **payload))
                self.futures.extend(new)
                return new
            case "future", "filter":
                return [f for f in self.futures if f["asset_uid"] in args["asset_uids"]]
            case "asset-calendar", "calendars_of":
                return {key: self.calendar for key in self.assets}
            case "account-holdings", "get":
                assert args["account_uid"] == self.account["uid"]
                assert args["include_asset_detail"]
                return self.snapshots.get(
                    args["holdings_date"],
                    dict(holdings_date=None, holdings_set_uid=None, holdings=[]),
                )
            case "account-holdings-set", "filter":
                assert args["account_uid"] == self.account["uid"]
                assert args["order_by"] == "-time_index" and args["limit"] == 2
                if "time_index" in args:
                    at = args["time_index"]
                    return [self.headers[at]] if at in self.headers else []
                return [self.headers[k] for k in sorted(self.headers, reverse=True)[:2]]
            case "account-holdings-set", "create":
                assert args["account_uid"] == self.account["uid"]
                assert args["time_index"] not in self.headers
                self.header = self.headers[args["time_index"]] = dict(uid=str(uuid4()), **args)
                if self.lost_response:
                    raise TimeoutError
                return self.header
        raise AssertionError((resource, operation))

    def register_account(self, data):
        request = AccountRegistrationRequest.model_validate(data)
        self.requests.append(request)
        assert not request.assets and not request.overwrite and not request.cash_currency
        uid, at = str(uuid4()), data["holdings_date"]
        self.header = self.headers[at] = dict(
            uid=uid, account_uid=self.account["uid"], time_index=at
        )
        uids = {
            p.asset_identifier: self.assets[p.asset_identifier]["uid"] for p in request.positions
        }
        self.snapshots[at] = dict(
            holdings_set_uid=uid,
            holdings_date=at,
            holdings=[
                dict(time_index=at, asset={"uid": uids[p["asset_identifier"]]}, **p)
                for p in data["positions"]
            ],
        )
        if self.lost_response:
            raise TimeoutError
        return AccountRegistrationResponse(
            account=self.account, asset_uids=uids, holdings_set_uid=uid, holdings_date=at
        )


@pytest.fixture
def api():
    previous = active_remote_backend()
    double = Double()
    use_remote_backend(LazyRemoteBackend(lambda: double))
    try:
        yield double
    finally:
        if previous is None:
            use_runtime_backend()
        else:
            use_remote_backend(previous)


@pytest.fixture
def bound(api):
    operator = MarketsPublisher.from_config(api.config)
    plan = json.loads(json.dumps(operator.plan(UNIVERSE)))
    assert plan["ETH"]["status"] == "new" and not api.futures
    config = operator.register(UNIVERSE, plan)
    service = MarketsPublisher.from_config(config)
    assert service.ready()
    uid = service.provision_account(ADDRESS, "My wallet")
    return service, uid


def test_registration_and_replay(api, bound):
    service, uid = bound
    assert service.provision_account(ADDRESS, "ignored") == uid
    assert service.register(UNIVERSE, service.plan(UNIVERSE)) == service.config.model_dump(
        mode="json"
    )
    assert len(api.futures) == 1
    assert api.futures[0]["metadata"]["native_id"] == 1
    assert api.futures[0]["expires_at"] is None
    first = service.publish(uid, SNAPSHOT)
    assert first == api.header["uid"]
    assert service.publish(uid, SNAPSHOT) == first
    (position,) = api.requests[0].positions
    assert position.quantity == Decimal("0.032") and position.direction == -1
    assert api.requests[0].holdings_date.microsecond == 123000
    with pytest.raises(ValueError, match="(?i)conflicting"):
        service.publish(uid, dict(SNAPSHOT, positions={"ETH": "0.032"}))
    close = dict(SNAPSHOT, time_ms=SNAPSHOT["time_ms"] + 1, positions={})
    flat = service.publish(uid, close)
    assert flat and flat != first
    assert service.publish(uid, close) == flat
    assert read_snapshot(uid).holdings == []
    assert str(read_snapshot(uid).holdings_set_uid) == flat
    assert service.publish(uid, SNAPSHOT) == first
    with pytest.raises(ValueError, match="(?i)conflicting"):
        service.publish(uid, dict(close, positions={"ETH": "1"}))
    with pytest.raises(ValueError, match="(?i)conflicting"):
        service.publish(uid, dict(SNAPSHOT, positions={}))
    assert len(api.requests) == 1


def test_lost_receipt_then_conflict(api, bound):
    service, uid = bound
    api.lost_response = True
    assert service.publish(uid, SNAPSHOT) == api.header["uid"]
    api.header["account_uid"] = str(uuid4())
    with pytest.raises(ValueError, match="(?i)conflicting"):
        service.publish(uid, SNAPSHOT)
    assert len(api.requests) == 1


def test_unapproved_or_mismatched(api, bound):
    service, uid = bound
    for changes in (
        dict(positions={"ETH": "1", "BTC": "2"}),
        dict(positions={"ETH": "0.00001"}),
        dict(address="0x" + "cd" * 20),
        dict(universe=UNIVERSE[1:]),
    ):
        with pytest.raises(ValueError):
            service.publish(uid, dict(SNAPSHOT, **changes))
    api.futures[0]["settlement_model"] = "INVERSE"
    with pytest.raises(ValueError):
        service.publish(uid, SNAPSHOT)
    assert not api.requests


def test_stale_plan_and_missing_dependencies(api):
    operator = MarketsPublisher.from_config(api.config)
    plan = operator.plan(UNIVERSE)
    assert (
        operator.plan([UNIVERSE[0], dict(UNIVERSE[1], isDelisted=True)])["ETH"]["status"]
        == "ineligible"
    )
    api.indices = []
    assert operator.plan(UNIVERSE)["ETH"]["status"] == "unresolved"
    with pytest.raises(ValueError):
        operator.register(UNIVERSE, plan)
    assert not api.futures


def test_lost_flat_receipt_and_reopen(api, bound):
    service, uid = bound
    assert read_snapshot(uid) is None
    api.lost_response = True
    zero = dict(SNAPSHOT, positions={"ETH": "-0.00"})
    flat = service.publish(uid, zero)
    assert flat == api.header["uid"]
    at = datetime.fromisoformat(api.header["time_index"])
    assert read_snapshot(uid, at).holdings == []
    assert service.publish(uid, zero) == flat
    assert not api.requests and len(api.headers) == 1
    reopened = service.publish(uid, dict(SNAPSHOT, time_ms=SNAPSHOT["time_ms"] + 1))
    assert str(read_snapshot(uid).holdings_set_uid) == reopened != flat
    assert read_snapshot(uid, at).holdings == []
    assert len(api.headers) == 2 and len(api.requests) == 1


def test_new_market_batch_reuse_and_conflict(api, bound):
    service, uid = bound
    universe = [
        *UNIVERSE,
        {"name": "BTC", "szDecimals": 5},
        {"name": "kSMALL", "szDecimals": 1},
        {"name": "UNHELD", "szDecimals": 2},
    ]
    book = dict(
        SNAPSHOT, universe=universe, positions={"ETH": "-0.1", "BTC": "0.12345", "kSMALL": "10.1"}
    )
    with pytest.raises(ValueError):
        service.publish(uid, dict(book, positions={**book["positions"], "OLD": "3"}))
    assert len(api.futures) == len(api.indices) == 1 and not api.requests
    first = service.publish(uid, book)
    assert len(api.futures) == len(api.indices) == 3
    assert {r["metadata"]["coin"]: r["metadata"]["native_id"] for r in api.futures} == {
        "BTC": 2,
        "ETH": 1,
        "kSMALL": 3,
    }
    assert sorted(p.direction for p in api.requests[0].positions) == [-1, 1, 1]
    reopened = MarketsPublisher.from_config(service.config.model_dump(mode="json"))
    assert reopened.publish(uid, book) == first
    api.futures[1]["metadata"]["native_id"] = 9
    with pytest.raises(ValueError):
        reopened.publish(uid, dict(book, time_ms=book["time_ms"] + 1))
    assert len(api.requests) == 1 and len(api.futures) == 3


def test_empty_catalog_all_active_contracts(api):
    config = dict(api.config, contracts={})
    api.indices.clear()
    service = MarketsPublisher.from_config(config)
    uid = service.provision_account(ADDRESS, "Empty inventory")
    names = [f"SYM{i}" for i in range(90)]
    universe = [{"name": coin, "szDecimals": 2} for coin in names]
    service.publish(
        uid, dict(SNAPSHOT, universe=universe, positions={coin: "1.01" for coin in names})
    )
    assert len(api.futures) == len(api.indices) == len(api.requests[0].positions) == 90
    assert len({r["asset_uid"] for r in api.futures}) == 90


def test_warm_book_reuses_verified_ids_and_rechecks_terms(api, bound, monkeypatch):
    from ms_markets_connectors.services.sync_context import SyncContext

    service, uid = bound
    live = dict(
        SNAPSHOT, universe=[*UNIVERSE, {"name": "M", "szDecimals": 2}], positions={"M": "1"}
    )
    with SyncContext().activate() as ctx:
        first = service.publish(uid, live, fresh=True)
    counts = ctx.metrics()["counts"]
    assert counts["instrument_misses"] == counts["contract_creates"] == 1
    assert counts["lookup_reuse"] >= 2
    calls = []
    previous = api.run_row_operation

    def track(resource, operation, args):
        calls.append((resource, operation))
        return previous(resource, operation, args)

    monkeypatch.setattr(api, "run_row_operation", track)
    second = dict(live, time_ms=live["time_ms"] + 1)
    with SyncContext().activate() as ctx:
        assert service.publish(uid, second, fresh=True) != first
    counts = ctx.metrics()["counts"]
    assert counts["instrument_hits"] == 1 and counts["instrument_misses"] == 0
    assert counts["markets"] == 5
    assert sorted(calls) == sorted(
        [
            ("account", "get_by_uid"),
            ("future", "filter"),
            ("asset-calendar", "calendars_of"),
            ("account-holdings", "get"),
        ]
    )
    api.futures[-1]["metadata"]["native_id"] = 9
    with pytest.raises(ValueError):
        service.publish(uid, dict(second, time_ms=second["time_ms"] + 1), fresh=True)
    assert len(api.requests) == 2
    assert not service.instruments._cache


def test_changed_precision_and_account_state_bypass_cached_identity(api, bound):
    service, uid = bound
    live = dict(
        SNAPSHOT, universe=[*UNIVERSE, {"name": "M", "szDecimals": 2}], positions={"M": "1"}
    )
    service.publish(uid, live, fresh=True)
    changed = dict(
        live, time_ms=live["time_ms"] + 1, universe=[*UNIVERSE, {"name": "M", "szDecimals": 3}]
    )
    with pytest.raises(ValueError):
        service.publish(uid, changed, fresh=True)
    api.account["account_is_active"] = False
    with pytest.raises(ValueError):
        service.publish(uid, dict(live, time_ms=live["time_ms"] + 2), fresh=True)
    assert len(api.requests) == 1
