"""Verify original perpetuals on both networks and publish complete Markets snapshots."""

from datetime import UTC, datetime, timedelta
from decimal import Decimal
from functools import partial
from threading import RLock
from typing import Literal
from uuid import UUID

from ms_markets_connectors.services import markets
from ms_markets_connectors.services.instrument_resolver import InstrumentResolver
from ms_markets_connectors.services.instrument_sync import ensure_catalog_rows, held_perpetuals
from ms_markets_connectors.services.publication import HoldingsPublisher
from ms_markets_connectors.services.sync_context import SyncContext, counted, current_sync
from ms_markets_connectors.services.transactions import MarketsTransactions
from msm.api.accounts import (
    Account,
    AccountRegistrationPosition,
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
        self.instruments = InstrumentResolver[Contract](ttl=120)
        self.holdings = HoldingsPublisher(transactions)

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
        account = counted("markets", Account.get_by_uid, UUID(uid))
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

    def _dependencies_ok(self, ctx=None):
        cfg = self.config
        ctx = ctx or SyncContext()
        calendar, collateral = ctx.parallel(
            lambda: ctx.once(
                ("calendar", cfg.calendar_uid),
                partial(counted, "markets", Calendar.get_by_uid, cfg.calendar_uid),
            ),
            lambda: ctx.once(
                ("collateral", cfg.margin_asset_uid),
                partial(counted, "markets", Asset.get_by_uid, cfg.margin_asset_uid),
            ),
        )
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
        ctx=None,
        known_indices=None,
        cached=False,
    ) -> dict:
        cfg = self.config
        ctx = ctx or SyncContext()
        if known_indices is None:
            known_indices = self._indices(contracts)
        if cached:
            asset_uids = {asset_key(network, k): v.asset_uid for k, v in contracts.items()}
            dependencies_ok = True
        else:
            dependencies_ok = self._dependencies_ok(ctx)
            assets = self._assets(asset_key(network, coin) for coin in contracts)
            if any(
                row.asset_type != "future" or key != row.unique_identifier
                for key, row in assets.items()
            ):
                raise ValueError("Conflicting Markets asset")
            asset_uids = {k: v.uid for k, v in assets.items()}

        def read_futures():
            return {
                row.uid: row
                for row in markets.read_in_batches(
                    lambda batch: counted(
                        "markets", Future.filter, asset_uids=batch, limit=len(batch)
                    ),
                    asset_uids.values(),
                )
            }

        def read_links():
            links = {}
            for batch in markets.batches(asset_uids):
                links.update(counted("markets", AssetCalendar.calendars_of, batch))
            return links

        futures, links = ctx.parallel(read_futures, read_links) if asset_uids else ({}, {})
        if universe is not None and len({row["name"] for row in universe}) != len(universe):
            raise ValueError("Duplicate native symbol")
        result = {}
        for coin, contract in contracts.items():
            terms = cfg.terms(coin, contract=contract, network=network)
            key = terms.unique_identifier
            index = known_indices.get(contract.underlying_index_uid)
            uid = asset_uids.get(key)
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
            elif uid is None:
                status = "new"
            elif (
                future is None
                or future.asset_type != "future"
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
                "underlying": index,
                "collateral": cfg.collateral_identifier if dependencies_ok else None,
            }
        return result

    @staticmethod
    def _indices(contracts):
        return {
            row.uid: row.unique_identifier
            for row in markets.read_in_batches(
                partial(counted, "markets", Index.filter_by_uids),
                (c.underlying_index_uid for c in contracts.values()),
            )
        }

    @staticmethod
    def _assets(keys):
        return {
            key: asset
            for batch in markets.batches(keys)
            for key, asset in counted("markets", markets.assets_by_identifier, batch).items()
        }

    def plan(self, universe: list) -> dict:
        """Optional operator plan for explicit mainnet pins. Sync discovers all symbols."""
        return self._inspect(self.config.contracts, universe)

    def register(self, universe: list, approved: dict) -> dict:
        """Operator only. Run one writer per deployment. Return config to persist."""
        with self.instruments.guard(asset_key("mainnet", coin) for coin in self.config.contracts):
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

    def _ensure(self, required, universe, network, *, legacy_paper, ctx, fresh):
        cfg = self.config
        pins = cfg.contracts if network == "mainnet" else {}
        by_key = {asset_key(network, c): c for c in required}
        versions = {}
        for key, coin in by_key.items():
            native = required[coin]
            pin = pins.get(coin)
            if pin and (
                pin.sz_decimals != native.size_decimals
                or (not legacy_paper and pin.native_id != native.native_id)
            ):
                self.instruments.invalidate([key])
                raise ValueError("Pinned contract conflicts with native identity")
            versions[key] = (
                native,
                pin,
                cfg.calendar_uid,
                cfg.margin_asset_uid,
                cfg.quote_unit,
                legacy_paper,
            )

        def inspect(contracts, indices, *, cached=False):
            rows = self._inspect(
                contracts,
                universe,
                network=network,
                legacy_paper=legacy_paper,
                ctx=ctx,
                known_indices=indices,
                cached=cached,
            )
            result = {}
            for coin, row in rows.items():
                if row["status"] == "new" and not cached:
                    continue
                if row["status"] != "unchanged":
                    raise ValueError("Incompatible Markets contract")
                result[asset_key(network, coin)] = UUID(row["asset_uid"])
            return result

        def check_cached(rows):
            # Cache identities, but recheck mutable economic terms and calendar links.
            contracts = {by_key[key]: c for key, c in rows.items()}
            inspect(
                contracts,
                {c.underlying_index_uid: coin for coin, c in contracts.items()},
                cached=True,
            )

        def load(keys):
            coins = [by_key[k] for k in keys]
            pinned = {coin: pins[coin] for coin in coins if coin in pins}
            valid, indices = ctx.parallel(
                lambda: self._dependencies_ok(ctx), lambda: self._indices(pinned)
            )
            if not valid or any(pin.underlying_index_uid not in indices for pin in pinned.values()):
                raise ValueError("Invalid calendar, collateral or underlying")
            oracles = resolve_oracles(network, [coin for coin in coins if coin not in pins])
            indices.update({uid: coin for coin, uid in oracles.items()})
            contracts = dict(pinned)
            for coin, uid in oracles.items():
                native = required[coin]
                contracts[coin] = Contract(
                    native_id=native.native_id,
                    sz_decimals=native.size_decimals,
                    underlying_index_uid=uid,
                )

            def create_missing(missing):
                if self._assets(missing):
                    raise ValueError("Asset appeared during registration")

                def write(batch):
                    terms = [
                        cfg.terms(by_key[k], contract=contracts[by_key[k]], network=network)
                        for k in batch
                    ]
                    ctx.count("contract_creates", len(batch))
                    return counted("markets", Future.upsert_many, terms)

                return {
                    row.unique_identifier: row.asset_uid
                    for row in markets.read_in_batches(write, missing)
                }

            uids = ensure_catalog_rows(
                keys,
                read_verified=lambda _: inspect(contracts, indices),
                create_missing=create_missing,
            )
            return {
                k: contracts[by_key[k]].model_copy(update={"asset_uid": uid})
                for k, uid in uids.items()
            }

        resolved = self.instruments.resolve(
            versions, load_verified=load, check_cached=check_cached, refresh=not fresh
        )
        uids = {key: row.asset_uid for key, row in resolved.items()}
        if len(set(uids.values())) != len(uids) or None in uids.values():
            self.instruments.invalidate(versions)
            raise ValueError("Ambiguous contract identity")
        return uids

    def publish(self, account_uid: str, snapshot: dict, *, fresh=False) -> str:
        ctx = current_sync() or SyncContext()
        with ctx.measure("verify_before_publish"):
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
            with ctx.measure("publication"):
                return str(holdings.publish_flat(account.uid, at))
        with ctx.measure("instruments"):
            uids = self._ensure(
                required,
                snapshot["universe"],
                network,
                legacy_paper=legacy_paper,
                ctx=ctx,
                fresh=fresh,
            )
        with ctx.measure("publication"):
            try:
                return str(
                    self.holdings.publish(
                        account=account, at=at, positions=positions, asset_uids=uids, fresh=fresh
                    )
                )
            except Exception:
                self.instruments.invalidate(uids)
                raise
