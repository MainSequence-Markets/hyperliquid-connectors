"""Owner-scoped account enrollment and public projections for the Command Center site."""

from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from typing import TYPE_CHECKING
from uuid import UUID

from ms_markets_connectors.contracts.account_sync import AccountSyncOperation
from ms_markets_connectors.contracts.explorer import (
    AccountHolding,
    AddressAccountResponse,
    AddressRegistration,
    RegistrationReview,
)
from ms_markets_connectors.services.ownership import AccountOwner
from msm.api.accounts import Account, AccountHoldingsSnapshots
from pydantic import field_validator

from . import holdings
from .binding import Wallet
from .credentials import seal
from .ledger import _timestamp
from .markets import PREFIX, _account_key

if TYPE_CHECKING:
    from .application import Runtime

HISTORY_LIMIT = 100


class Registration(AddressRegistration):
    @field_validator("address")
    @classmethod
    def normalize(cls, value):
        if int(value[2:], 16) == 0:
            raise ValueError("Invalid address")
        return value.lower()

    @field_validator("account_name")
    @classmethod
    def clean_name(cls, value):
        if not value.strip() or not value.isprintable():
            raise ValueError("Invalid name")
        return value.strip()


class Blocked(Exception):
    """A reviewed registration cannot be committed."""


def describe(row, uid, address, *, agent=None, snapshot_time=None, equity=None, status=None):
    if (
        row is None
        or str(row.uid) != uid
        or row.unique_identifier != _account_key(address)
        or row.is_paper != Wallet.parse(address).paper
    ):
        raise ValueError("Inconsistent Markets binding")
    return AddressAccountResponse(
        uid=uid,
        account_uid=uid,
        unique_identifier=row.unique_identifier,
        account_name=row.account_name,
        account_is_active=row.account_is_active,
        is_paper=row.is_paper,
        network=Wallet.parse(address).network,
        address=Wallet.parse(address).address,
        api_wallet_address=agent,
        credential_source="none",
        currency="USD",
        equity=equity,
        snapshot_time=snapshot_time,
        status=status,
    )


@dataclass(frozen=True)
class Accounts:
    runtime: "Runtime"
    owner: AccountOwner

    def authorize(self, uid):
        self.runtime.ledger.binding(uid, self.owner)

    def listed(self):
        bindings = self.runtime.ledger.owned_bindings(self.owner)
        result = []
        for i in range(0, len(bindings), 100):
            batch = bindings[i : i + 100]
            rows = Account.get_many_by_unique_identifier(
                [_account_key(b["address"]) for b in batch]
            )
            agents = self.runtime.ledger.wallet_agents([b["uid"] for b in batch], self.owner)
            for b in batch:
                key = _account_key(b["address"])
                last = b["checkpoint"]
                result.append(
                    describe(
                        rows[key],
                        b["uid"],
                        b["address"],
                        agent=agents.get(b["uid"]),
                        snapshot_time=_timestamp(last) if last is not None else None,
                    )
                )
        # A concurrent revocation must also hide the result of a slow Markets read.
        if bindings and {b["uid"] for b in bindings} - {
            b["uid"] for b in self.runtime.ledger.owned_bindings(self.owner)
        }:
            raise PermissionError
        return result

    def detail(self, uid):
        db = self.runtime.ledger
        address = db.binding(uid, self.owner)
        row = Account.get_by_uid(UUID(uid))
        agent = db.wallet_agent(uid, self.owner)
        # A staged but unresolved publication can precede the last confirmed receipt.
        for payload in db.last_published(uid, self.owner):
            op = AccountSyncOperation.model_validate_json(payload)
            if op.request.account_uid != uid:
                raise ValueError("Unexpected account")
            receipt = op.result
            if op.status != "succeeded" or not receipt or not receipt.holdings_set_uid:
                continue
            if receipt.account_uid != uid:
                raise ValueError("Unexpected receipt")
            return describe(
                row,
                uid,
                address,
                agent=agent,
                snapshot_time=receipt.time_index,
                equity=(receipt.extra or {}).get("equity"),
                status="Flat" if receipt.holdings_rows == 0 else "Positions open",
            )
        return describe(row, uid, address, agent=agent, status="No confirmed snapshot")

    def enroll_wallet(self, uid, body):
        db = self.runtime.ledger
        locator = db.binding(uid, self.owner)
        if self.runtime.cipher is None:
            raise Blocked
        self.runtime.markets.verify_account(uid, locator)
        credential = seal(self.runtime.cipher, self.runtime.reader, uid, self.owner, locator, body)
        db.set_wallet(uid, self.owner, credential)
        return self.detail(uid)

    def remove_keys(self, uid):
        self.runtime.ledger.set_wallet(uid, self.owner)
        return dict(account_uid=uid, keys_removed=True)

    def locator(self, request):
        if self.owner.is_external or not self.owner.user_uid:
            raise PermissionError
        wallet = Wallet(request.network, request.address)
        if not wallet.paper and self.runtime.ledger.own_legacy(request.address, self.owner):
            return request.address
        return wallet.scoped(self.owner)

    def review(self, request: Registration):
        address = self.locator(request)
        uid = self.runtime.ledger.registration_uid(address, self.owner)
        key = _account_key(address)
        existing = Account.get_by_unique_identifier(key)
        if uid is not None and (not existing or str(existing.uid) != uid):
            raise PermissionError
        identity = dict(
            account_unique_identifier=key,
            is_paper=request.network == "testnet",
            network=request.network,
            address=request.address,
            credential_source="none",
        )
        if existing:
            self.runtime.markets.verify_account(str(existing.uid), address)
            if existing.account_name != request.account_name:
                return RegistrationReview(
                    **identity,
                    unresolved_symbols=[],
                    allowed=False,
                    would_write_holdings=0,
                    blockers=["This address already has a Markets account. Use its existing name."],
                )
        report = self.runtime.reader.review(request.address, network=request.network)
        if report["address"] != request.address:
            raise ValueError("Unexpected address")
        unresolved = self.runtime.markets.unresolved(dict(report, address=address))
        return RegistrationReview(
            **identity,
            equity=report["equity"],
            unresolved_symbols=unresolved,
            allowed=not unresolved,
            would_write_holdings=0,
        )

    def register(self, request: Registration):
        # Repeat policy and market checks, even for direct callers skipping preflight.
        review = self.review(request)
        if not review.allowed or review.unresolved_symbols:
            raise Blocked
        address = review.account_unique_identifier.removeprefix(PREFIX)
        uid = self.runtime.markets.provision_account(address, request.account_name)
        # An existing UID can win a race with account creation. Never silently rename it.
        if self.runtime.markets.verify_account(uid, address).account_name != request.account_name:
            raise Blocked
        db = self.runtime.ledger
        db.enroll(uid, self.owner, address)
        return self.detail(uid)

    def positions(self, uid, *, history):
        db = self.runtime.ledger
        address = db.binding(uid, self.owner)
        self.runtime.markets.verify_account(uid, address)
        if history:
            snapshots = AccountHoldingsSnapshots.get_many(
                account_uid=UUID(uid), limit=HISTORY_LIMIT, order="desc", include_asset_detail=True
            )
            if snapshots is None:
                raise ValueError("Account unavailable")
        else:
            latest = holdings.read_snapshot(uid)
            snapshots = (
                []
                if latest is None
                else [
                    dict(
                        holdings_date=latest.time_index,
                        holdings_set_uid=latest.holdings_set_uid,
                        holdings=latest.holdings,
                    )
                ]
            )
        items = []
        for snap in snapshots:
            if str(snap.get("account_uid", uid)) != uid:
                raise ValueError("Inconsistent snapshot")
            when = datetime.fromisoformat(str(snap["holdings_date"]))
            header = str(UUID(str(snap["holdings_set_uid"])))
            for row in snap["holdings"]:
                if (
                    datetime.fromisoformat(str(row["time_index"])) != when
                    or str(row.get("account_uid", uid)) != uid
                    or str(row.get("holdings_set_uid", header)) != header
                    or not row["asset_identifier"].startswith(PREFIX)
                    or not Decimal(str(row["quantity"])).is_finite()
                    or Decimal(str(row["quantity"])) <= 0
                ):
                    raise ValueError("Inconsistent position")
                items.append(
                    AccountHolding(
                        account_uid=uid,
                        time_index=when,
                        holdings_set_uid=header,
                        asset_identifier=row["asset_identifier"],
                        asset_uid=str(UUID(str(row["asset"]["uid"]))),
                        quantity=str(row["quantity"]),
                        direction=row["direction"],
                    )
                )
        if db.binding(uid, self.owner) != address:
            raise PermissionError
        return items
