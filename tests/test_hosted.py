"""Exercise compiled statements locally. The platform owns execution on hosted databases."""

from copy import deepcopy
from functools import partial
from uuid import uuid4

import pytest
import sqlalchemy as sa
from alembic.migration import MigrationContext
from alembic.operations import Operations
from metatables import MetaTable, MetaTableTransactionGuardError
from ms_markets_connectors.services.ownership import AccountOwner
from test_ledger import ADDRESS, SET, SNAP, UID

from hyperliquid_connectors import hosted, production
from hyperliquid_connectors.ledger import Busy
from hyperliquid_connectors.migrations.versions.hyperliquid import (
    hl0001_create_hyperliquid_account_ledger as first,
)

OWNER = AccountOwner.main_sequence_user(str(uuid4()))
OTHER = AccountOwner.main_sequence_user(str(uuid4()))


@pytest.fixture
def live_store(monkeypatch):
    engine = sa.create_engine("sqlite://")
    with engine.begin() as db, Operations.context(MigrationContext.configure(db)):
        first.upgrade()
    for name in ("compile_sqlalchemy_statement", "compile_sqlalchemy_statements"):
        monkeypatch.setattr(
            hosted,
            name,
            partial(
                getattr(hosted, name),
                dialect="sqlite",
                paramstyle="qmark",
                data_source_uid=str(uuid4()),
            ),
        )

    def execute(db, step):
        return db.exec_driver_sql(step.sql, tuple(step.parameters))

    def read(op):
        with engine.connect() as db:
            return {"rows": [dict(row) for row in execute(db, op.statement).mappings()]}

    def write(tx):
        with engine.begin() as db:
            for i, step in enumerate(tx.statements):
                if execute(db, step).rowcount != step.expect_rows:
                    raise MetaTableTransactionGuardError("stale", statement_index=i)

    monkeypatch.setattr(MetaTable, "execute_operation", read)
    monkeypatch.setattr(MetaTable, "execute_transaction", write)
    store = hosted.HostedLedger()
    assert store.ready()
    store.enroll(UID, OWNER, ADDRESS)
    yield store
    engine.dispose()


def test_hosted_open_flat_restart_revocation(live_store):
    db = live_store
    source = deepcopy(SNAP)
    first = db.run(UID, OWNER, lambda *a, **kw: source, lambda *_: SET)
    assert first.status == "succeeded"
    db = hosted.HostedLedger()
    assert db.get(first.operation_uid, OWNER) == first
    assert db.get(first.operation_uid, OTHER) is None
    with pytest.raises(PermissionError):
        db.run(UID, OTHER, None, None)
    with pytest.raises(PermissionError):
        db.enroll(UID, OTHER, ADDRESS)
    next_set = str(uuid4())
    source.update(positions={}, time_ms=source["time_ms"] + 1)
    flat = db.run(UID, OWNER, lambda *a, **kw: source, lambda *_: next_set)
    assert flat.result.holdings_rows == 0 and flat.result.holdings_set_uid == next_set
    assert db.run(UID, OWNER, lambda *a, **kw: source, None).result.holdings_set_uid == next_set
    source["fills"][0]["px"] = "0.33"
    assert db.run(UID, OWNER, lambda *a, **kw: source, None).status == "failed"
    db.revoke(UID, OWNER)
    assert db.get(first.operation_uid, OWNER) is None
    with pytest.raises(PermissionError):
        db.enroll(UID, OWNER, ADDRESS)


def test_lost_receipt_and_fencing(live_store):
    db = live_store
    before = db._binding(UID, OWNER)
    op = db.run(UID, OWNER, lambda *a, **kw: SNAP, lambda *_: None)
    assert op.error.code == "publication_unresolved"
    with pytest.raises(Busy):
        db.run(UID, OWNER, None, None)
    with pytest.raises(Busy):
        hosted._write(hosted._advance(before, revoked=True))

    def publish(uid, snapshot):
        assert uid == UID and snapshot == SNAP
        return SET

    saved = hosted.HostedLedger().recover(op.operation_uid, OWNER, publish)
    assert saved.result.holdings_set_uid == SET
    assert db.recover(op.operation_uid, OWNER, None) == saved


def test_wrong_environment(monkeypatch):
    monkeypatch.setattr(production, "resolve_organization_environment_uid", lambda *_: str(uuid4()))
    with pytest.raises(RuntimeError):
        production.production_publisher()
