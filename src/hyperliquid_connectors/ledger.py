"""Private Hyperliquid state. Migrate separately. Only trusted enrollment may call enroll.

Revocation keeps tombstones and evidence for audit and blocks future access. The
publisher must reconcile by account and observation time before writing, verify
the holdings and never replace a conflicting observation. A worker can lose its
lease during a network call. The same frozen request may reach Markets twice.
"""

import json
import logging
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from time import time
from uuid import UUID, uuid4

import sqlalchemy as sa
from mainsequence.client import ReleaseCallError
from mainsequence_command_center import OperationError
from ms_markets_connectors.contracts.account_sync import AccountSyncOperation, AccountSyncResult
from ms_markets_connectors.operations.steps import finished_steps
from ms_markets_connectors.services.ownership import AccountOwner, OwnerPolicy
from ms_markets_connectors.services.sync import ALLOCATE_STEP, CAPTURE_STEP, SIZE_STEP

from .binding import Wallet

metadata = sa.MetaData()
Column = sa.Column
version = sa.Table(
    "hl_schema", metadata, Column("revision", sa.Integer, primary_key=True, autoincrement=False)
)
bindings = sa.Table(
    "hl_bindings",
    metadata,
    Column("uid", sa.Text, primary_key=True),
    Column("source", sa.Text, nullable=False),
    Column("environment", sa.Text, nullable=False),
    Column("address", sa.Text, nullable=False),
    Column("owner_gateway_uid", sa.Text, nullable=False),
    Column("owner_user_uid", sa.Text, nullable=False),
    Column("revoked", sa.Boolean, nullable=False),
    Column("checkpoint", sa.BigInteger),
    Column("active", sa.Text),
    Column("token", sa.Text),
    Column("expires", sa.BigInteger),
    sa.UniqueConstraint("source", "environment", "address"),
)
wallets = sa.Table(
    "hl_api_wallets",
    metadata,
    Column("account", sa.ForeignKey(bindings.c.uid), primary_key=True),
    Column("agent", sa.Text, nullable=False),
    Column("envelope", sa.Text, nullable=False),
)
operations = sa.Table(
    "hl_operations",
    metadata,
    Column("uid", sa.Text, primary_key=True),
    Column("account", sa.ForeignKey(bindings.c.uid), nullable=False),
    Column("owner_gateway_uid", sa.Text, nullable=False),
    Column("owner_user_uid", sa.Text, nullable=False),
    Column("payload", sa.Text, nullable=False),
    Column("observation", sa.BigInteger),
    Column("snapshot", sa.JSON(none_as_null=True)),
    Column("added", sa.Integer),
    sa.UniqueConstraint("account", "observation"),
)
fills = sa.Table(
    "hl_fills",
    metadata,
    Column("account", sa.ForeignKey(bindings.c.uid), primary_key=True),
    Column("coin", sa.Text, primary_key=True),
    Column("tid", sa.Text, primary_key=True),
    Column("data", sa.JSON, nullable=False),
)

policy = OwnerPolicy(PermissionError, PermissionError)
source = "hyperliquid"
steps = (CAPTURE_STEP, SIZE_STEP, ALLOCATE_STEP)


class Busy(RuntimeError):
    def __init__(self, operation_uid):
        self.operation_uid = operation_uid
        super().__init__("An account sync is active or needs recovery.")


def _new(uid):
    at = datetime.now(UTC)
    return AccountSyncOperation(
        operation_uid=str(uuid4()),
        status="running",
        current_step=CAPTURE_STEP,
        request={"account_uid": uid},
        created_at=at,
        updated_at=at,
        started_at=at,
        steps=[{"key": k, "label": k} for k in steps],
    )


def _terminal(op, result=None, code=None):
    at = datetime.now(UTC)
    message = {
        "publication_unresolved": "Verify publication and recover this operation.",
        "capture_failed": "Holdings capture failed.",
        "capture_interrupted": "Capture was interrupted before staging.",
    }.get(code)
    data = op.model_dump()
    data.update(
        status="failed" if code else "succeeded",
        result=result,
        error=OperationError(code=code, message=message) if code else None,
        updated_at=at,
        completed_at=at,
        current_step=None,
        steps=finished_steps(
            op,
            now=at,
            failed_step=CAPTURE_STEP if code else None,
            skipped=steps[1:],
            skipped_message="Read-only capture.",
            message=message,
            times={CAPTURE_STEP: (op.started_at, at)},
        ),
    )
    return AccountSyncOperation.model_validate(data)


def _timestamp(ms):
    if type(ms) is not int or ms < 0:
        raise ValueError("Invalid observation time.")
    return datetime(1970, 1, 1, tzinfo=UTC) + timedelta(milliseconds=ms)


def _number(value):
    if not isinstance(value, str) or not Decimal(value).is_finite():
        raise ValueError("Expected finite decimal text.")
    return Decimal(value)


def _economics(row):
    sz, px = _number(row["sz"]), _number(row["px"])
    if (
        row["side"] not in ("A", "B")
        or min(sz, px) <= 0
        or not row["coin"]
        or type(row["tid"]) is not int
        or row["tid"] < 0
    ):
        raise ValueError("Invalid fill.")
    return row["coin"], _timestamp(row["time"]), sz, px, row["side"]


def _fill_batch(snapshot):
    batch = {}
    for row in snapshot["fills"]:
        key = (row["coin"], str(row["tid"]))
        terms = _economics(row)
        if row["time"] > snapshot["time_ms"] or (key in batch and terms != _economics(batch[key])):
            raise ValueError("Inconsistent fill.")
        batch[key] = row
    return batch


def _insert_fills(db, uid, snapshot):
    batch = _fill_batch(snapshot)
    keys = list(batch)
    for start in range(0, len(keys), 400):
        query = sa.select(fills).where(
            fills.c.account == uid,
            sa.tuple_(fills.c.coin, fills.c.tid).in_(keys[start : start + 400]),
        )
        for old in db.execute(query):
            if _economics(old.data) != _economics(batch.pop((old.coin, old.tid))):
                raise ValueError("Conflicting replay.")
    if batch:
        db.execute(
            fills.insert(),
            [dict(account=uid, coin=k[0], tid=k[1], data=v) for k, v in batch.items()],
        )
    return len(batch)


def _freeze(raw, account):
    frozen = json.loads(json.dumps(raw, allow_nan=False))
    ms = frozen["time_ms"]
    _timestamp(ms)
    _number(frozen["equity"])
    coverage = frozen["coverage"]
    if (
        frozen["address"] != account["address"]
        or (account["checkpoint"] is not None and ms < account["checkpoint"])
        or not isinstance(coverage, str)
        or coverage
        in {"partial: page saturated at one millisecond", "partial: fill page budget reached"}
        or not isinstance(frozen["universe"], list)
        or not isinstance(frozen["positions"], dict)
        or not isinstance(frozen["fills"], list)
    ):
        raise ValueError("Invalid, incomplete or stale snapshot.")
    frozen["positions"] = {coin: q for coin, q in frozen["positions"].items() if _number(q)}
    return frozen


def _replay(db, uid, frozen, added):
    # An inclusive read from the checkpoint can omit all earlier fills.
    # _insert_fills has compared every reported row against the durable history.
    row = db.execute(
        sa.select(operations).filter_by(account=uid, observation=frozen["time_ms"])
    ).one()
    return _verified_replay(row.snapshot, row.payload, frozen, added)


def _verified_replay(old, payload, frozen, added):
    result = AccountSyncOperation.model_validate_json(payload).result
    if (
        added
        or result is None
        or result.holdings_set_uid is None  # Legacy local-only capture. Require fresh evidence.
        or old["universe"] != frozen["universe"]
        or _number(old["equity"]) != _number(frozen["equity"])
        or {k: _number(v) for k, v in old["positions"].items()}
        != {k: _number(v) for k, v in frozen["positions"].items()}
    ):
        raise ValueError("Conflicting observation.")
    result.extra.update(
        new_fill_count=0, fill_count=len(frozen["fills"]), coverage=frozen["coverage"]
    )
    return result


def _binding_pages(query, key, read):
    """Use a stable keyset and bounded ledger requests before joining Markets names."""
    rows = []
    query = query.order_by(key).limit(100)
    while True:
        page = read(query.where(key > rows[-1]["uid"]) if rows else query)
        rows.extend(page)
        if len(page) < 100:
            return rows


class Ledger:
    def __init__(self, url, *, environment="mainnet", lease_seconds=300):
        if not environment or lease_seconds <= 0:
            raise ValueError("Invalid configuration.")
        settings = {}
        if sa.engine.make_url(url).get_backend_name() == "postgresql":
            settings = {"pool_timeout": 10, "connect_args": {"connect_timeout": 10}}
        self.engine = sa.create_engine(url, hide_parameters=True, pool_pre_ping=True, **settings)
        self.environment = environment
        self.lease_seconds = lease_seconds

    @contextmanager
    def _write(self):
        with self.engine.begin() as db:
            if db.dialect.name == "sqlite":
                db.exec_driver_sql("BEGIN IMMEDIATE")
            elif db.dialect.name == "postgresql":
                db.exec_driver_sql("SET LOCAL lock_timeout = '5s'")
                db.exec_driver_sql("SET LOCAL statement_timeout = '30s'")
            yield db

    def migrate(self):
        """Revision one stores registrations. Revision two adds the sync journal."""
        with self._write() as db:
            if not sa.inspect(db).has_table(version.name):
                version.create(db)
                bindings.create(db)
                db.execute(version.insert().values(revision=1))
            revision = db.execute(sa.select(version)).scalar_one()
            if revision == 1:
                operations.create(db)
                fills.create(db)
                db.execute(version.update().values(revision=2))
                revision = 2
            if revision == 2:
                wallets.create(db)
                db.execute(version.update().values(revision=3))
            elif revision != 3:
                raise RuntimeError("Unknown schema revision.")
        if not self.ready():
            raise RuntimeError("Incompatible schema.")

    def ready(self):
        try:
            with self.engine.connect() as db:
                if db.execute(sa.select(version)).scalars().all() != [3]:
                    return False
                inspector = sa.inspect(db)
                for table in metadata.sorted_tables:
                    db.execute(sa.select(table).limit(0))
                    if inspector.get_pk_constraint(table.name)["constrained_columns"] != list(
                        table.primary_key.columns.keys()
                    ):
                        return False
                    keys = {
                        tuple(c["column_names"])
                        for c in inspector.get_unique_constraints(table.name)
                    }
                    if any(
                        tuple(c.columns.keys()) not in keys
                        for c in table.constraints
                        if isinstance(c, sa.UniqueConstraint)
                    ):
                        return False
                return True
        except sa.exc.SQLAlchemyError:
            return False

    def _binding(self, db, uid, owner: AccountOwner, *, lock=False):
        query = sa.select(bindings).filter_by(
            uid=uid, source=source, environment=self.environment, revoked=False
        )
        row = db.execute(query.with_for_update() if lock else query).mappings().one_or_none()
        if not row:
            raise PermissionError
        policy.require_account_owner(row, owner)
        return row

    def enroll(self, uid, owner: AccountOwner, address):
        address = address.lower()
        Wallet.parse(address, owner)
        if str(UUID(uid)) != uid or not owner.gateway_uid or not owner.user_uid:
            raise ValueError("Invalid registration.")
        try:
            with self._write() as db:
                db.execute(
                    bindings.insert().values(
                        uid=uid,
                        address=address,
                        environment=self.environment,
                        source=source,
                        revoked=False,
                        **owner.column_values(),
                    )
                )
        except sa.exc.IntegrityError:
            if self.binding(uid, owner) != address:
                raise PermissionError from None

    def binding(self, uid, owner):
        with self.engine.connect() as db:
            return self._binding(db, uid, owner)["address"]

    def owned_bindings(self, owner):
        with self.engine.connect() as db:
            query = (
                sa.select(bindings.c.uid, bindings.c.address, bindings.c.checkpoint)
                .where(
                    bindings.c.source == source,
                    bindings.c.environment == self.environment,
                    bindings.c.revoked.is_(False),
                )
                .filter_by(**owner.column_values())
            )
            return _binding_pages(query, bindings.c.uid, lambda q: db.execute(q).mappings().all())

    def own_legacy(self, address, owner):
        with self.engine.connect() as db:
            return (
                db.execute(
                    sa.select(bindings.c.uid).filter_by(
                        source=source,
                        environment=self.environment,
                        address=address,
                        **owner.column_values(),
                    )
                ).scalar_one_or_none()
                is not None
            )

    def wallet_agents(self, uids, owner):
        accounts = (
            sa.select(bindings.c.uid)
            .filter_by(
                source=source, environment=self.environment, revoked=False, **owner.column_values()
            )
            .where(bindings.c.uid.in_(uids))
        )
        with self.engine.connect() as db:
            return dict(
                db.execute(
                    sa.select(wallets.c.account, wallets.c.agent).where(
                        wallets.c.account.in_(accounts)
                    )
                ).all()
            )

    def wallet_agent(self, uid, owner):
        with self.engine.connect() as db:
            self._binding(db, uid, owner)
            return db.execute(
                sa.select(wallets.c.agent).filter_by(account=uid)
            ).scalar_one_or_none()

    def set_wallet(self, uid, owner, credential=None):
        with self._write() as db:
            self._binding(db, uid, owner, lock=True)
            db.execute(wallets.delete().where(wallets.c.account == uid))
            if credential:
                db.execute(wallets.insert().values(account=uid, **credential))

    def registration_uid(self, address, owner):
        with self.engine.connect() as db:
            uid = db.execute(
                sa.select(bindings.c.uid).filter_by(
                    source=source, environment=self.environment, address=address
                )
            ).scalar_one_or_none()
            if uid is not None:
                self._binding(db, uid, owner)
            return uid

    def last_published(self, uid, owner):
        with self.engine.connect() as db:
            self._binding(db, uid, owner)
            return (
                db.execute(
                    sa.select(operations.c.payload)
                    .filter_by(account=uid, **owner.column_values())
                    .where(operations.c.observation.is_not(None))
                    .order_by(operations.c.observation.desc())
                    .limit(2)
                )
                .scalars()
                .all()
            )

    def revoke(self, uid, owner):
        with self._write() as db:
            self._binding(db, uid, owner, lock=True)
            db.execute(wallets.delete().where(wallets.c.account == uid))
            db.execute(
                bindings.update().where(bindings.c.uid == uid).values(revoked=True, token=None)
            )

    def _operation(self, db, key, owner):
        row = (
            db.execute(sa.select(operations).filter_by(uid=key, **owner.column_values()))
            .mappings()
            .one_or_none()
        )
        if not row:
            raise PermissionError
        op = AccountSyncOperation.model_validate_json(row["payload"])
        if op.request.account_uid != row["account"] or op.operation_uid != key:
            raise RuntimeError("Damaged operation.")
        return row, op

    def get(self, operation_uid, owner):
        try:
            with self.engine.connect() as db:
                row, op = self._operation(db, operation_uid, owner)
                self._binding(db, row["account"], owner)
                return op
        except PermissionError:
            return None

    def pending(self, uid, owner):
        with self.engine.connect() as db:
            return self._binding(db, uid, owner)["active"]

    def _lease(self, db, uid, key):
        token = str(uuid4())
        db.execute(
            bindings.update()
            .where(bindings.c.uid == uid)
            .values(active=key, token=token, expires=int((time() + self.lease_seconds) * 1000))
        )
        return token

    def _check(self, db, op, owner, token):
        row = self._binding(db, op.request.account_uid, owner, lock=True)
        if row["token"] != token or row["active"] != op.operation_uid:
            raise Busy(op.operation_uid)
        return row

    def run(self, uid, owner, read, publish):
        with self._write() as db:
            account = self._binding(db, uid, owner, lock=True)
            if account["active"]:
                raise Busy(account["active"])
            op = _new(uid)
            db.execute(
                operations.insert().values(
                    uid=op.operation_uid,
                    account=uid,
                    payload=op.model_dump_json(),
                    **owner.column_values(),
                )
            )
            token = self._lease(db, uid, op.operation_uid)
        try:
            raw = read(account["address"], since_ms=account["checkpoint"])
            frozen = _freeze(raw, account)
            ms = frozen["time_ms"]
            with self._write() as db:
                self._check(db, op, owner, token)
                added = _insert_fills(db, uid, frozen)
                if ms == account["checkpoint"]:
                    replay = _replay(db, uid, frozen, added)
                else:
                    replay = None
                    db.execute(
                        operations.update()
                        .where(operations.c.uid == op.operation_uid)
                        .values(observation=ms, snapshot=frozen, added=added)
                    )
                    db.execute(bindings.update().where(bindings.c.uid == uid).values(checkpoint=ms))
                    token = self._lease(db, uid, op.operation_uid)
        except (sa.exc.SQLAlchemyError, Busy, ReleaseCallError):
            raise
        except Exception:
            return self._finish(op, owner, token, code="capture_failed")
        if replay is not None:
            return self._finish(op, owner, token, result=replay)
        return self._publish(op, owner, token, frozen, added, publish)

    def recover(self, operation_uid, owner, publish):
        with self._write() as db:
            row, _ = self._operation(db, operation_uid, owner)
            uid = row["account"]
            account = self._binding(db, uid, owner, lock=True)
            row, op = self._operation(db, operation_uid, owner)
            if account["active"] != operation_uid:
                return op
            if account["expires"] > time() * 1000:
                raise Busy(operation_uid)
            token = self._lease(db, uid, operation_uid)
        if row["snapshot"] is None:
            return self._finish(op, owner, token, code="capture_interrupted")
        return self._publish(op, owner, token, row["snapshot"], row["added"], publish)

    def _publish(self, op, owner, token, snapshot, added, publish):
        return _publish_capture(self, op, owner, token, snapshot, added, publish)

    def _finish(self, op, owner, token, *, result=None, code=None):
        saved = _terminal(op, result, code)
        with self._write() as db:
            self._check(db, op, owner, token)
            db.execute(
                operations.update()
                .where(operations.c.uid == op.operation_uid)
                .values(payload=saved.model_dump_json())
            )
            db.execute(
                bindings.update()
                .where(bindings.c.uid == op.request.account_uid)
                .values(
                    token=None,
                    expires=0,
                    active=op.operation_uid if code == "publication_unresolved" else None,
                )
            )
        return saved


def _publish_capture(self, op, owner, token, snapshot, added, publish):
    uid = op.request.account_uid
    try:
        receipt = publish(uid, json.loads(json.dumps(snapshot)))
        if receipt is None:
            raise ValueError("Invalid holdings receipt.")
        result = AccountSyncResult(
            account_uid=uid,
            holdings_set_uid=receipt,
            time_index=_timestamp(snapshot["time_ms"]),
            holdings_rows=len(snapshot["positions"]),
            extra=dict(
                equity=snapshot["equity"],
                positions=snapshot["positions"],
                fill_count=len(snapshot["fills"]),
                new_fill_count=added,
                coverage=snapshot["coverage"],
            ),
        )
    except ReleaseCallError:
        self._finish(op, owner, token, code="publication_unresolved")
        raise
    except Exception as exc:
        logging.getLogger(__name__).error("Publish failed (%s)", type(exc).__name__)
        return self._finish(op, owner, token, code="publication_unresolved")
    return self._finish(op, owner, token, result=result)
