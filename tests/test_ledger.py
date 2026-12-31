"""Set HYPERLIQUID_TEST_POSTGRES_URL to a disposable database for the same suite."""

import os
from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
from threading import Barrier, Event
from uuid import uuid4

import pytest
import sqlalchemy as sa
from ms_markets_connectors.services.ownership import AccountOwner

from hyperliquid_connectors import ledger
from hyperliquid_connectors.ledger import Busy, Ledger, bindings, fills, operations, version

PG = os.getenv("HYPERLIQUID_TEST_POSTGRES_URL")
OWNER = AccountOwner("gateway", "person")
OTHER = AccountOwner("different", "person")
ADDRESS = "0x" + "ab" * 20
UID = str(uuid4())
SET = str(uuid4())
SNAP = dict(
    address=ADDRESS,
    time_ms=1765491216123,
    equity="9.010",
    positions={"BTC": "-0.12345678901234567890123456789012345679"},
    universe=[{"name": "BTC", "szDecimals": 5}],
    fills=[dict(coin="BTC", tid=2**64, time=1765491216122, sz="0.100", px="90.10", side="A")],
    coverage="partial",
)


@pytest.fixture(params=["sqlite"] + (["postgresql"] if PG else []))
def url(request, tmp_path):
    if request.param == "sqlite":
        yield f"sqlite:///{tmp_path}/state.sqlite"
        return
    # Use an isolated schema and drop only that schema.
    base = sa.create_engine(PG)
    assert base.dialect.name == "postgresql"
    schema = f"test_hl_{uuid4().hex}"
    with base.begin() as db:
        db.execute(sa.schema.CreateSchema(schema))
    try:
        yield base.url.update_query_dict({"options": f"-csearch_path={schema}"})
    finally:
        with base.begin() as db:
            db.execute(sa.schema.DropSchema(schema, cascade=True))
        base.dispose()


@pytest.fixture
def store(url):
    service = Ledger(url)
    assert not service.ready()
    service.migrate()
    service.enroll(UID, OWNER, ADDRESS.upper())
    return service


def read(address, *, since_ms):
    assert address == ADDRESS and since_ms is None
    return deepcopy(SNAP)


def never(*args, **kwargs):
    pytest.fail("Unexpected call")


def test_upgrade(url):
    service = Ledger(url)
    with service.engine.begin() as db:
        version.create(db)
        bindings.create(db)
        db.execute(version.insert().values(revision=1))
    service.enroll(UID, OWNER, ADDRESS)
    assert not service.ready()
    service.migrate()
    service.migrate()
    assert service.ready() and service.binding(UID, OWNER) == ADDRESS
    with service.engine.begin() as db:
        db.execute(version.update().values(revision=4))
    assert not service.ready()
    with pytest.raises(RuntimeError):
        service.migrate()


def test_authorization_and_replay(store, url):
    store = Ledger(url)
    store.enroll(UID, OWNER, ADDRESS)
    for uid, owner, addr in [
        (UID, OTHER, ADDRESS),
        (UID, OWNER, "0x" + "cd" * 20),
        (str(uuid4()), OWNER, ADDRESS),
    ]:
        with pytest.raises(PermissionError):
            store.enroll(uid, owner, addr)
    for uid, owner in [(UID, OTHER), (str(uuid4()), OWNER)]:
        with pytest.raises(PermissionError):
            store.run(uid, owner, never, never)
    with pytest.raises(PermissionError):
        Ledger(url, environment="other").binding(UID, OWNER)
    with store.engine.connect() as db:
        assert not db.execute(sa.select(operations)).first()
    op = store.run(UID, OWNER, read, lambda *_: SET)
    assert op.status == "succeeded"
    assert op.result.time_index.microsecond == 123000
    assert [s.status for s in op.steps] == ["succeeded", "skipped", "skipped"]
    assert op.result.extra == dict(
        equity="9.010",
        positions=SNAP["positions"],
        fill_count=1,
        new_fill_count=1,
        coverage="partial",
    )
    assert Ledger(url).get(op.operation_uid, OWNER) == op
    assert store.get(op.operation_uid, OTHER) is None
    store.revoke(UID, OWNER)
    assert Ledger(url).get(op.operation_uid, OWNER) is None
    with pytest.raises(PermissionError):
        store.recover(op.operation_uid, OWNER, never)
    with pytest.raises(PermissionError):
        store.enroll(UID, OWNER, ADDRESS)


def test_lost_receipt(store, url):
    remote = {}

    def publish(uid, snapshot):
        key = uid, snapshot["time_ms"]
        assert uid == UID and snapshot == SNAP
        if key not in remote:
            remote[key] = deepcopy(snapshot)
            snapshot["positions"].clear()
            raise TimeoutError("private text")
        assert remote[key] == snapshot
        return SET

    op = store.run(UID, OWNER, read, publish)
    assert op.error.code == "publication_unresolved" and "private text" not in op.model_dump_json()
    with pytest.raises(Busy):
        store.run(UID, OWNER, never, never)
    with pytest.raises(PermissionError):
        store.recover(op.operation_uid, OTHER, never)
    recovered = Ledger(url).recover(op.operation_uid, OWNER, publish)
    assert recovered.status == "succeeded" and recovered.result.holdings_set_uid == SET
    assert Ledger(url).recover(op.operation_uid, OWNER, never) == recovered
    assert len(remote) == 1


def test_checkpoint_and_fill_conflict(store, url):
    store.run(UID, OWNER, read, lambda *_: SET)
    changed = deepcopy(SNAP)
    changed.update(positions={}, time_ms=SNAP["time_ms"] + 1)

    def resume(address, *, since_ms):
        assert since_ms == SNAP["time_ms"]
        return changed

    original = SNAP["fills"][0]
    for field, value in [
        ("time", 1),
        ("sz", "0.10000000000000000000001"),
        ("side", "B"),
        ("px", "100"),
    ]:
        changed["fills"] = [dict(original, tid=2), dict(original, **{field: value})]
        failed = store.run(UID, OWNER, resume, never)
        assert failed.error.code == "capture_failed"
    with store.engine.connect() as db:
        assert db.execute(sa.select(fills.c.data)).scalars().all() == [original]
    changed["fills"] = [dict(original, sz="0.1"), dict(original, coin="ETH")]
    changed["positions"] = {"BTC": "-0.00"}
    empty_uid = str(uuid4())
    flat = Ledger(url).run(UID, OWNER, resume, lambda *_: empty_uid)
    assert flat.result.extra["new_fill_count"] == 1 and flat.result.holdings_rows == 0
    assert flat.result.holdings_set_uid == empty_uid
    with store.engine.connect() as db:
        assert set(db.execute(sa.select(fills.c.coin)).scalars()) == {"BTC", "ETH"}
    stale = store.run(UID, OWNER, lambda *a, **k: SNAP, never)
    assert stale.status == "failed"


def test_same_observation(store, url):
    first = store.run(UID, OWNER, read, lambda *_: SET)
    reopened = Ledger(url)

    def replay(**changes):
        return reopened.run(UID, OWNER, lambda *a, **k: dict(SNAP, **changes), never)

    repeated = replay(equity="9.01", fills=[], positions={**SNAP["positions"], "ETH": "0"})
    assert repeated.result.holdings_set_uid == first.result.holdings_set_uid
    assert repeated.result.extra["new_fill_count"] == 0 and repeated.result.extra["fill_count"] == 0
    assert replay(positions={}).status == "failed"
    assert replay(equity="9.02").status == "failed"
    assert replay(fills=[dict(SNAP["fills"][0], tid=2)]).status == "failed"
    assert replay(fills=[dict(SNAP["fills"][0], side="B")]).status == "failed"
    with store.engine.connect() as db:
        assert db.execute(sa.select(fills.c.data)).scalars().all() == SNAP["fills"]
    assert reopened.get(first.operation_uid, OWNER) == first


def test_incomplete_page_and_wrong_address(store):
    for fields in [
        dict(coverage="partial: fill page budget reached"),
        dict(coverage="partial: page saturated at one millisecond"),
        dict(address="0x" + "cd" * 20),
    ]:
        failed = store.run(UID, OWNER, lambda *a, fields=fields, **k: dict(SNAP, **fields), never)
        assert failed.status == "failed"
    with store.engine.connect() as db:
        assert db.execute(sa.select(bindings.c.checkpoint)).scalar_one() is None
        assert not db.execute(sa.select(fills)).first()


def test_abandoned_worker(store, url, monkeypatch):
    clock = [100.0]
    monkeypatch.setattr(ledger, "time", lambda: clock[0])
    other = Ledger(url)

    def crash(*args, **kwargs):
        with pytest.raises(Busy) as busy:
            other.run(UID, OWNER, never, never)
        key = other.pending(UID, OWNER)
        assert key == busy.value.operation_uid
        with pytest.raises(Busy):
            other.recover(key, OWNER, never)
        raise SystemExit

    with pytest.raises(SystemExit):
        store.run(UID, OWNER, crash, never)
    clock[0] += 301
    assert (
        other.recover(other.pending(UID, OWNER), OWNER, never).error.code == "capture_interrupted"
    )
    with pytest.raises(SystemExit):
        store.run(UID, OWNER, read, crash)
    key = other.pending(UID, OWNER)
    clock[0] += 301
    recovered = other.recover(key, OWNER, lambda *_: SET)
    assert recovered.result.extra["new_fill_count"] == 1


def test_timed_out_writer_fenced(store, url, monkeypatch):
    clock = [100.0]
    monkeypatch.setattr(ledger, "time", lambda: clock[0])
    other = Ledger(url)

    def slow(*args):
        clock[0] += 301
        key = other.pending(UID, OWNER)
        other.recover(key, OWNER, lambda *_: SET)
        return str(uuid4())

    with pytest.raises(Busy) as busy:
        store.run(UID, OWNER, read, slow)
    assert store.get(busy.value.operation_uid, OWNER).result.holdings_set_uid == SET


def test_racing_workers(store, url):
    start = Barrier(2, timeout=10)
    refused = Event()

    def wait_for_peer(address, *, since_ms):
        assert refused.wait(timeout=10)
        return read(address, since_ms=since_ms)

    def run(service):
        start.wait()
        try:
            return service.run(UID, OWNER, wait_for_peer, lambda *_: SET)
        except Busy as exc:
            refused.set()
            return exc

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(run, [store, Ledger(url)]))
    busy, op = sorted(results, key=lambda result: not isinstance(result, Busy))
    assert isinstance(busy, Busy) and busy.operation_uid == op.operation_uid
    assert op.status == "succeeded"


def test_failed_terminal_write(store, url, monkeypatch):
    clock = [100.0]
    monkeypatch.setattr(ledger, "time", lambda: clock[0])
    remote = {}

    def publish(uid, snapshot):
        return remote.setdefault((uid, snapshot["time_ms"]), str(uuid4()))

    def fail(*a, **k):
        raise sa.exc.OperationalError(None, None, Exception())

    monkeypatch.setattr(store, "_finish", fail)
    with pytest.raises(sa.exc.OperationalError):
        store.run(UID, OWNER, read, publish)
    reopened = Ledger(url)
    key = reopened.pending(UID, OWNER)
    assert reopened.get(key, OWNER).status == "running"
    clock[0] += 301
    recovered = reopened.recover(key, OWNER, publish)
    assert recovered.result.holdings_set_uid == remote[(UID, SNAP["time_ms"])]
    assert reopened.recover(key, OWNER, never) == recovered


def test_unresolved_revoked(store, url):
    op = store.run(UID, OWNER, read, lambda *_: None)
    assert op.error.code == "publication_unresolved"
    store.revoke(UID, OWNER)
    with pytest.raises(PermissionError):
        Ledger(url).recover(op.operation_uid, OWNER, never)


def test_missing_flat_receipt_needs_recovery(store, url):
    flat = dict(SNAP, positions={})
    failed = store.run(UID, OWNER, lambda *a, **k: flat, lambda *_: None)
    assert failed.error.code == "publication_unresolved"
    reopened = Ledger(url)
    recovered = reopened.recover(failed.operation_uid, OWNER, lambda *_: SET)
    assert recovered.result.holdings_rows == 0 and recovered.result.holdings_set_uid == SET
    assert reopened.run(UID, OWNER, lambda *a, **k: flat, never).result.holdings_set_uid == SET


def test_legacy_flat_replay_requires_a_newer_capture(store):
    flat = dict(SNAP, positions={})
    op = store.run(UID, OWNER, lambda *a, **k: flat, lambda *_: SET)
    op.result.holdings_set_uid = None
    with store.engine.begin() as db:
        db.execute(
            operations.update().filter_by(uid=op.operation_uid).values(payload=op.model_dump_json())
        )
    assert store.run(UID, OWNER, lambda *a, **k: flat, never).error.code == "capture_failed"
    newer = dict(flat, time_ms=flat["time_ms"] + 1)
    assert (
        store.run(UID, OWNER, lambda *a, **k: newer, lambda *_: SET).result.holdings_set_uid == SET
    )
