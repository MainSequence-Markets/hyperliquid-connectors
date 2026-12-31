"""Private, branch-owned MetaTables ledger. Only the migration Job touches DDL."""

import json
import logging
from time import time
from uuid import UUID, uuid4

import sqlalchemy as sa
from mainsequence.client import ReleaseCallError
from metatables import MetaTable, MetaTableTransactionGuardError
from metatables.compiled_sql.v1 import (
    GuardedStatement,
    compile_sqlalchemy_statement,
    compile_sqlalchemy_statements,
)
from ms_markets_connectors.contracts.account_sync import AccountSyncOperation
from ms_markets_connectors.services.sync_context import counted

from .binding import Wallet
from .ledger import (
    Busy,
    _binding_pages,
    _economics,
    _fill_batch,
    _freeze,
    _new,
    _publish_capture,
    _terminal,
    _verified_replay,
)
from .tables import ApiWallet, Binding, Fill, Operation

wallets = ApiWallet.__table__

bindings, fills, operations = (model.__table__ for model in (Binding, Fill, Operation))


def _read(query):
    statement = compile_sqlalchemy_statement(query, operation="select")
    return counted("ledger_reads", MetaTable.execute_operation, statement)["rows"]


def _write(*statements):
    transaction = compile_sqlalchemy_statements(
        [GuardedStatement(statement, expect_rows=count) for statement, count in statements],
        operation="update",
    )
    try:
        counted("ledger_writes", MetaTable.execute_transaction, transaction)
    except MetaTableTransactionGuardError:
        raise Busy(None) from None


def _actor(owner):
    if owner.is_external or not owner.user_uid:
        raise PermissionError
    return str(UUID(owner.user_uid))


def _advance(row, **changes):
    # Revalidate the exact generation and owner at commit, even after slow network calls.
    return (
        bindings.update()
        .where(
            bindings.c.uid == row["uid"],
            bindings.c.owner == row["owner"],
            bindings.c.revoked.is_(False),
            bindings.c.generation == row["generation"],
        )
        .values(generation=bindings.c.generation + 1, **changes),
        1,
    )


def _fill_writes(uid, snapshot):
    batch = _fill_batch(snapshot)
    keys = list(batch)
    for start in range(0, len(keys), 250):
        rows = _read(
            sa.select(fills).where(
                fills.c.account == uid,
                sa.tuple_(fills.c.coin, fills.c.tid).in_(keys[start : start + 250]),
            )
        )
        for old in rows:
            if _economics(json.loads(old["data"])) != _economics(
                batch.pop((old["coin"], old["tid"]))
            ):
                raise ValueError("Conflicting fill")
    values = [
        dict(account=uid, coin=coin, tid=tid, data=json.dumps(row))
        for (coin, tid), row in batch.items()
    ]
    writes = []
    for start in range(0, len(values), 400):
        chunk = values[start : start + 400]
        writes.append((fills.insert().values(chunk), len(chunk)))
    return len(values), writes


class HostedLedger:
    """Transactions use the MetaTables API. A lost commit never starts a new capture."""

    lease_seconds = 360

    def ready(self):
        for table in (bindings, operations, fills, wallets):
            _read(sa.select(table).where(sa.false()))
        return True

    def _binding(self, uid, owner):
        rows = _read(sa.select(bindings).filter_by(uid=uid, owner=_actor(owner), revoked=False))
        if len(rows) != 1:
            raise PermissionError
        return rows[0]

    def binding(self, uid, owner):
        return self._binding(uid, owner)["address"]

    def owned_bindings(self, owner):
        query = sa.select(bindings.c.uid, bindings.c.address, bindings.c.checkpoint).where(
            bindings.c.owner == _actor(owner), bindings.c.revoked.is_(False)
        )
        return _binding_pages(query, bindings.c.uid, _read)

    def own_legacy(self, address, owner):
        return bool(
            _read(sa.select(bindings.c.uid).filter_by(address=address, owner=_actor(owner)))
        )

    def wallet_agents(self, uids, owner):
        accounts = sa.select(bindings.c.uid).where(
            bindings.c.uid.in_(uids),
            bindings.c.owner == _actor(owner),
            bindings.c.revoked.is_(False),
        )
        rows = _read(
            sa.select(wallets.c.account, wallets.c.agent).where(wallets.c.account.in_(accounts))
        )
        return {r["account"]: r["agent"] for r in rows}

    def wallet_agent(self, uid, owner):
        self._binding(uid, owner)
        rows = _read(sa.select(wallets.c.agent).where(wallets.c.account == uid))
        return rows[0]["agent"] if rows else None

    def set_wallet(self, uid, owner, credential=None, *, revoke=False):
        row = self._binding(uid, owner)
        if not revoke and row["token"] and row["expires"] > int(time() * 1000):
            raise Busy(row["active"])
        changes = dict(revoked=True, token=None) if revoke else {}
        writes = [_advance(row, **changes)]
        if self.wallet_agent(uid, owner):
            writes.append((wallets.delete().where(wallets.c.account == uid), 1))
        if credential:
            writes.append((wallets.insert().values(account=uid, **credential), 1))
        _write(*writes)

    def registration_uid(self, address, owner):
        rows = _read(sa.select(bindings.c.uid).filter_by(address=address))
        if not rows:
            return None
        uid = rows[0]["uid"]
        if self.binding(uid, owner) != address:
            raise PermissionError
        return uid

    def last_published(self, uid, owner):
        self._binding(uid, owner)
        rows = _read(
            sa.select(operations.c.payload)
            .where(
                operations.c.account == uid,
                operations.c.owner == _actor(owner),
                operations.c.observation.is_not(None),
            )
            .order_by(operations.c.observation.desc())
            .limit(2)
        )
        return [row["payload"] for row in rows]

    def enroll(self, uid, owner, address):
        Wallet.parse(address, owner)
        if str(UUID(uid)) != uid:
            raise ValueError("Invalid registration")
        if _read(sa.select(bindings.c.uid).filter_by(uid=uid)):
            if self._binding(uid, owner)["address"] != address:
                raise PermissionError
            return
        _write(
            (
                bindings.insert().values(
                    uid=uid,
                    owner=_actor(owner),
                    address=address,
                    revoked=False,
                    expires=0,
                    generation=0,
                ),
                1,
            )
        )

    def revoke(self, uid, owner):
        self.set_wallet(uid, owner, revoke=True)

    def _operation(self, key, owner):
        rows = _read(sa.select(operations).filter_by(uid=key, owner=_actor(owner)))
        if len(rows) != 1:
            raise PermissionError
        row = rows[0]
        op = AccountSyncOperation.model_validate_json(row["payload"])
        if op.operation_uid != key or op.request.account_uid != row["account"]:
            raise RuntimeError("Inconsistent operation")
        return row, op

    def get(self, key, owner):
        try:
            row, op = self._operation(key, owner)
            self._binding(row["account"], owner)
            return op
        except PermissionError:
            return None

    def _lease(self):
        return dict(token=str(uuid4()), expires=int((time() + self.lease_seconds) * 1000))

    def run(self, uid, owner, read, publish):
        row = self._binding(uid, owner)
        if row["active"]:
            raise Busy(row["active"])
        op = _new(uid)
        lease = self._lease()
        _write(
            _advance(row, active=op.operation_uid, **lease),
            (
                operations.insert().values(
                    uid=op.operation_uid,
                    owner=_actor(owner),
                    account=uid,
                    payload=op.model_dump_json(),
                ),
                1,
            ),
        )
        try:
            raw = read(row["address"], since_ms=row["checkpoint"])
            frozen = _freeze(raw, row)
            ms = frozen["time_ms"]
            added, writes = _fill_writes(uid, frozen)
            if ms == row["checkpoint"]:
                (previous,) = _read(
                    sa.select(operations).filter_by(
                        account=uid, owner=_actor(owner), observation=ms
                    )
                )
                result = _verified_replay(
                    json.loads(previous["snapshot"]), previous["payload"], frozen, added
                )
            else:
                result = None
        except ReleaseCallError:
            self._finish(op, owner, lease["token"], code="capture_failed")
            raise
        except Exception as exc:
            logging.getLogger(__name__).error("Capture failed (%s)", type(exc).__name__)
            return self._finish(op, owner, lease["token"], code="capture_failed")
        if result is not None:
            return self._finish(op, owner, lease["token"], result=result)
        # Keep commit failures outside the capture handler. A lost acknowledgement
        # may already have advanced the checkpoint and staged the frozen observation.
        current = dict(row, generation=row["generation"] + 1)
        lease = self._lease()
        _write(
            _advance(current, checkpoint=ms, **lease),
            (
                operations.update()
                .filter_by(uid=op.operation_uid)
                .values(snapshot=json.dumps(frozen), added=added, observation=ms),
                1,
            ),
            *writes,
        )
        return _publish_capture(self, op, owner, lease["token"], frozen, added, publish)

    def recover(self, key, owner, publish):
        initial, _ = self._operation(key, owner)
        row = self._binding(initial["account"], owner)
        operation, op = self._operation(key, owner)
        if row["active"] != key:
            return op
        if row["expires"] > time() * 1000:
            raise Busy(key)
        lease = self._lease()
        _write(_advance(row, **lease))
        if operation["snapshot"] is None:
            return self._finish(op, owner, lease["token"], code="capture_interrupted")
        return _publish_capture(
            self,
            op,
            owner,
            lease["token"],
            json.loads(operation["snapshot"]),
            operation["added"],
            publish,
        )

    def _finish(self, op, owner, token, *, result=None, code=None):
        # Test ownership, revocation and the exact claim in the committing update.
        # Recovery rotates the opaque lease token. A stale writer changes zero rows,
        # aborting the operation update in the same guarded transaction.
        terminal = _terminal(op, result, code)
        pending = op.operation_uid if code == "publication_unresolved" else None
        _write(
            (
                bindings.update()
                .where(
                    bindings.c.uid == op.request.account_uid,
                    bindings.c.owner == _actor(owner),
                    bindings.c.revoked.is_(False),
                    bindings.c.active == op.operation_uid,
                    bindings.c.token == token,
                )
                .values(
                    generation=bindings.c.generation + 1, token=None, expires=0, active=pending
                ),
                1,
            ),
            (
                operations.update()
                .filter_by(uid=op.operation_uid, owner=_actor(owner))
                .values(payload=terminal.model_dump_json()),
                1,
            ),
        )
        return terminal
