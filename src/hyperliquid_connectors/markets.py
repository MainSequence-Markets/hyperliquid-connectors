"""Verify original perpetuals on both networks and publish complete Markets snapshots."""

from datetime import UTC, datetime, timedelta
from decimal import Decimal
from threading import RLock
from typing import Literal
from uuid import UUID

from ms_markets_connectors.services import markets
from ms_markets_connectors.services.instrument_sync import ensure_catalog_rows, held_perpetuals
from ms_markets_connectors.services.transactions import MarketsTransactions
from msm.api.accounts import (
    Account,
    AccountRegistrationPosition,
    AccountRegistrationRequest,
)
from msm.api.assets import Asset, AssetCalendar
from msm.api.calendars import Calendar
from msm.api.derivatives import Future, FutureUpsert
from msm.api.indices import Index
from msm.api.remote import active_remote_backend, use_remote_backend
from msm.client import LazyRemoteBackend
from pydantic import BaseModel, Field, StrictInt

from . import holdings
from .binding import PREFIX, Wallet
from .catalog import asset_key, catalog, resolve_oracles

_registration_lock = RLock()


class Contract(BaseModel, extra="forbid", frozen=True):
    native_id: StrictInt = Field(ge=0)
    sz_decimals: StrictInt = Field(ge=0, le=6)
    underlying_index_uid: UUID
    asset_uid: UUID | None = None


class Config(BaseModel, extra="forbid", frozen=True):
    calendar_uid: UUID
    margin_asset_uid: UUID
    settlement_asset_uid: UUID
    collateral_identifier: str = Field(default="USDC", min_length=1)
    quote_unit: Literal["USD"]
    # Optional mainnet identity pins for previously provisioned contracts.
    contracts: dict[str, Contract] = Field(default_factory=dict)

    def terms(
        self, coin: str, *, contract: Contract | None = None, network="mainnet"
    ) -> FutureUpsert:
        c = contract or self.contracts[coin]
        return FutureUpsert(
            unique_identifier=asset_key(network, coin),
            calendar_uid=self.calendar_uid,
            kind="PERPETUAL",
            underlying_index_uid=c.underlying_index_uid,
            quote_unit=self.quote_unit,
            settlement_asset=self.settlement_asset_uid,
            margin_asset=self.margin_asset_uid,
            settlement_model="LINEAR",
            settlement_method="CASH",
            contract_size=Decimal(1),
            contract_unit=coin,
            expires_at=None,
            settles_at=None,
            metadata={
                "network": network,
                "dex": "",
                "coin": coin,
                "native_id": c.native_id,
                "szDecimals": c.sz_decimals,
            },
        )


def _account_key(address: str) -> str:
    Wallet.parse(address)
    return PREFIX + address


class MarketsPublisher:
    def __init__(self, config: Config | None, transactions: MarketsTransactions):
        self._config = self._checked(config) if config is not None else None
        self.transactions = transactions

    @staticmethod
    def _checked(cfg: Config) -> Config:
        if cfg.margin_asset_uid != cfg.settlement_asset_uid:
            raise ValueError("Original perpetuals require a single USDC collateral asset")
        if len({c.native_id for c in cfg.contracts.values()}) != len(cfg.contracts):
            raise ValueError("Duplicate native asset ID")
        if any(not name or ":" in name or name.strip() != name for name in cfg.contracts):
            raise ValueError("Invalid original perpetual name")
        return cfg

    @property
    def config(self) -> Config:
        # Keep startup independent of request-scoped Markets access. Never cache failure.
        if self._config is None:
            from .discovery import registered

            with _registration_lock:
                if self._config is None:
                    self._config = self._checked(registered())
        return self._config

    @staticmethod
    def transactions_for_environment():
        with _registration_lock:
            backend = active_remote_backend()
            if backend is None:
                backend = LazyRemoteBackend()
                use_remote_backend(backend)
        return MarketsTransactions(lambda: backend.client)

    @classmethod
    def from_registry(cls):
        return cls(None, cls.transactions_for_environment())

    @classmethod
    def from_config(cls, config: dict):
        return cls(Config.model_validate(config), cls.transactions_for_environment())

    def verify_account(self, uid: str, address: str) -> Account:
        key = _account_key(address)
        account = Account.get_by_uid(UUID(uid))
        if (
            account is None
            or account.uid != UUID(uid)
            or account.unique_identifier != key
            or account.is_paper != Wallet.parse(address).paper
            or not account.account_is_active
        ):
            raise ValueError("Markets account binding mismatch")
        return account

    def provision_account(self, address: str, account_name: str) -> str:
        """Requires an authenticated binding scope. Never reactivate or rename an existing account."""
        key = _account_key(address)
        row = Account.get_by_unique_identifier(key)
        if row is None:
            row = Account.create(
                unique_identifier=key,
                account_name=account_name,
                is_paper=Wallet.parse(address).paper,
                account_is_active=True,
            )
        return str(self.verify_account(str(row.uid), address).uid)

    def _dependencies_ok(self):
        cfg = self.config
        calendar = Calendar.get_by_uid(cfg.calendar_uid)
        collateral = Asset.get_by_uid(cfg.margin_asset_uid)
        return (
            calendar
            and calendar.uid == cfg.calendar_uid
            and calendar.source_identifier == "24/7"
            and collateral
            and collateral.uid == cfg.margin_asset_uid
            and collateral.unique_identifier == cfg.collateral_identifier
            and collateral.asset_type in {"currency", "crypto"}
        )

    def _inspect(
        self,
        contracts: dict[str, Contract],
        universe: list | None,
        *,
        network="mainnet",
        legacy_paper=False,
    ) -> dict:
        cfg = self.config
        dependencies_ok = self._dependencies_ok()
        indices = {
            row.uid: row
            for row in markets.read_in_batches(
                Index.filter_by_uids, (c.underlying_index_uid for c in contracts.values())
            )
        }
        assets = markets.assets_by_identifier(asset_key(network, coin) for coin in contracts)
        futures = {
            row.uid: row
            for row in markets.read_in_batches(
                lambda batch: Future.filter(asset_uids=batch, limit=len(batch)),
                (asset.uid for asset in assets.values()),
            )
        }
        links = {}
        for batch in markets.batches(assets):
            links.update(AssetCalendar.calendars_of(batch))
        if universe is not None and len({row["name"] for row in universe}) != len(universe):
            raise ValueError("Duplicate native symbol")
        result = {}
        for coin, contract in contracts.items():
            terms = cfg.terms(coin, contract=contract, network=network)
            key = terms.unique_identifier
            index = indices.get(contract.underlying_index_uid)
            asset = assets.get(key)
            uid = asset.uid if asset else None
            future = futures.get(uid)
            native = (
                None
                if universe is None
                else (universe[contract.native_id] if contract.native_id < len(universe) else {})
            )
            # A pre-upgrade paper operation may already have published against mainnet terms.
            if legacy_paper and universe is not None:
                native = next((row for row in universe if row["name"] == coin), {})
            if native is not None and (
                native.get("name") != coin or native.get("szDecimals") != contract.sz_decimals
            ):
                status = "conflicting"
            elif native and native.get("isDelisted", False):
                status = "ineligible"
            elif not dependencies_ok or index is None:
                status = "unresolved"
            elif contract.asset_uid is not None and uid != contract.asset_uid:
                status = "conflicting"
            elif asset is None:
                status = "new"
            elif (
                asset.asset_type != "future"
                or future is None
                or future.asset_uid != uid
                or future.unique_identifier != key
                or not links.get(key)
                or links[key].uid != cfg.calendar_uid
                or any(
                    getattr(future, field) != expected
                    for field, expected in terms.model_dump(
                        exclude={"calendar_identifier", "calendar_uid"}
                    ).items()
                )
            ):
                status = "conflicting"
            else:
                status = "unchanged"
            result[coin] = {
                "status": status,
                "asset_uid": str(uid) if uid else None,
                "terms": terms.model_dump(mode="json"),
                "underlying": index.unique_identifier if index else None,
                "collateral": cfg.collateral_identifier if dependencies_ok else None,
            }
        return result

    def plan(self, universe: list) -> dict:
        """Optional operator plan for explicit mainnet pins. Sync discovers all symbols."""
        return self._inspect(self.config.contracts, universe)

    def register(self, universe: list, approved: dict) -> dict:
        """Operator only. Run one writer per deployment. Return config to persist."""
        with _registration_lock:
            fresh = self.plan(universe)
            if fresh != approved or any(
                row["status"] not in {"unchanged", "new"} for row in fresh.values()
            ):
                raise ValueError("Stale or blocked registration plan")
            config = self.config.model_dump(mode="json")
            for coin, row in fresh.items():
                if row["status"] == "new":
                    terms = self.config.terms(coin)
                    if Asset.get_by_unique_identifier(terms.unique_identifier) is not None:
                        raise ValueError("Asset appeared during registration")
                    written = Future.upsert(terms)
                    row["asset_uid"] = str(written.uid)
                    row["status"] = "unchanged"
                config["contracts"][coin]["asset_uid"] = row["asset_uid"]
            if self.plan(universe) != fresh:
                raise ValueError("Contract readback mismatch")
            return config

    def ready(self) -> bool:
        # An empty instrument inventory is a supported startup state.
        if not self._dependencies_ok():
            raise ValueError("Invalid calendar or collateral")
        return True

    def _ensure(self, required, universe, network, *, legacy_paper=False):
        """Resolve every held contract under the same policy, including cold starts."""
        pins = self.config.contracts if network == "mainnet" else {}
        for coin, native in required.items():
            pin = pins.get(coin)
            if pin and (
                pin.sz_decimals != native.size_decimals
                or (not legacy_paper and pin.native_id != native.native_id)
            ):
                raise ValueError("Pinned contract conflicts with native identity")
        with _registration_lock:
            self.ready()
            dynamic = [coin for coin in required if coin not in pins]
            oracles = resolve_oracles(network, dynamic)
            contracts = {
                coin: pins[coin]
                if coin in pins
                else Contract(
                    native_id=entry.native_id,
                    sz_decimals=entry.size_decimals,
                    underlying_index_uid=oracles[coin],
                )
                for coin, entry in required.items()
            }
            terms = {
                asset_key(network, coin): self.config.terms(coin, contract=c, network=network)
                for coin, c in contracts.items()
            }

            def read_verified(keys):
                rows = self._inspect(
                    contracts, universe, network=network, legacy_paper=legacy_paper
                )
                result = {}
                for coin, row in rows.items():
                    if row["status"] == "new":
                        continue
                    if row["status"] != "unchanged":
                        raise ValueError("Incompatible Markets contract")
                    result[asset_key(network, coin)] = UUID(row["asset_uid"])
                return result

            def create_missing(keys):
                # Another worker can win creation. Reconcile via verified readback.
                if markets.assets_by_identifier(keys):
                    raise ValueError("Asset appeared during registration")
                rows = markets.read_in_batches(
                    lambda batch: Future.upsert_many([terms[key] for key in batch]), keys
                )
                return {row.unique_identifier: row.asset_uid for row in rows}

            return ensure_catalog_rows(
                terms, read_verified=read_verified, create_missing=create_missing
            )

    def publish(self, account_uid: str, snapshot: dict) -> str:
        account = self.verify_account(account_uid, snapshot["address"])
        at = datetime(1970, 1, 1, tzinfo=UTC) + timedelta(milliseconds=snapshot["time_ms"])
        bound_network = "testnet" if account.is_paper else "mainnet"
        if snapshot.get("network", bound_network) != bound_network:
            raise ValueError("Snapshot network mismatch")
        legacy_paper = account.is_paper and "network" not in snapshot
        network = "mainnet" if legacy_paper else bound_network
        required = held_perpetuals(catalog(snapshot["universe"]), snapshot["positions"])
        positions = []
        for coin, raw in sorted(snapshot["positions"].items()):
            size = Decimal(raw)
            if not size.is_finite() or Decimal(str(float(size))) != size:
                raise ValueError("Quantity cannot round-trip through Markets storage")
            if not size:
                continue
            positions.append(
                AccountRegistrationPosition(
                    asset_identifier=asset_key(network, coin),
                    quantity=size.copy_abs(),
                    direction=-1 if size < 0 else 1,
                )
            )
        if not positions:
            return str(holdings.publish_flat(account.uid, at))
        uids = self._ensure(required, snapshot["universe"], network, legacy_paper=legacy_paper)
        expected = {
            p.asset_identifier: (uids[p.asset_identifier], p.quantity, p.direction)
            for p in positions
        }

        def readback():
            found = holdings.read_snapshot(account.uid, at)
            if found is None:
                return None
            rows = found.holdings
            observed = {
                r["asset_identifier"]: (
                    UUID(str(r["asset"]["uid"])),
                    Decimal(r["quantity"]),
                    r["direction"],
                )
                for r in rows
            }
            if len(rows) != len(expected) or observed != expected:
                raise ValueError("Conflicting Markets holdings")
            return str(found.holdings_set_uid)

        if existing := readback():
            return existing
        request = AccountRegistrationRequest(
            account={
                "unique_identifier": account.unique_identifier,
                "account_name": account.account_name,
                "is_paper": account.is_paper,
            },
            holdings_date=at,
            positions=positions,
            overwrite=False,
        )
        try:
            receipt = self.transactions.register_account(
                request.model_dump(mode="json", exclude_none=True)
            )
        except PermissionError:
            raise
        except Exception:
            if verified := readback():
                return verified
            raise
        if (
            receipt.account.uid != account.uid
            or receipt.account.unique_identifier != account.unique_identifier
            or receipt.account.is_paper != account.is_paper
            or receipt.holdings_date != at
            or receipt.asset_uids != uids
            or str(receipt.holdings_set_uid) != readback()
        ):
            raise ValueError("Invalid registration receipt")
        return str(receipt.holdings_set_uid)
