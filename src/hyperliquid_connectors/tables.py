"""Private Hyperliquid account state. The migration Job owns the schema."""

import sqlalchemy as sa
from metatables import PlatformManagedMetaTable, schema_table_name
from sqlalchemy.orm import DeclarativeBase


class Base(DeclarativeBase):
    pass


metadata = Base.metadata
NS = "hyperliquid"


def col(label, description, kind=sa.Text, *, primary=False, optional=False, fk=None):
    keys = [sa.ForeignKey(fk)] if fk is not None else []
    return sa.Column(
        kind,
        *keys,
        primary_key=primary,
        nullable=optional,
        info={"label": label, "description": description},
    )


class Binding(PlatformManagedMetaTable, Base):
    __tablename__ = schema_table_name(NS, "bindings")
    __metatable_namespace__ = NS
    __metatable_identifier__ = "hyperliquid.bindings"
    __metatable_description__ = "One private binding per Markets account with its owner, wallet locator and latest capture lease."
    __metatable_labels__ = ["hyperliquid", "accounts"]
    uid = col("Account UID", "Markets account UID.", primary=True)
    owner = col("Owner", "Verified Main Sequence owner UID.")
    address = col("Address", "Legacy mainnet address or network, owner scope and public address.")
    revoked = col("Revoked", "Whether future sync and readback are denied.", sa.Boolean)
    checkpoint = col(
        "Checkpoint", "Last captured venue time in Unix milliseconds.", sa.BigInteger, optional=True
    )
    active = col("Active operation", "UID of the operation reserving this account.", optional=True)
    token = col(
        "Lease token", "Fencing identifier of the worker that may finish a capture.", optional=True
    )
    expires = col("Lease expiry", "Lease expiry in Unix milliseconds.", sa.BigInteger)
    generation = col(
        "Generation", "Monotonically increasing version for conditional writes.", sa.BigInteger
    )
    __table_args__ = (sa.UniqueConstraint("address", name="uq_hl_mainnet_address"),)


class Operation(PlatformManagedMetaTable, Base):
    __tablename__ = schema_table_name(NS, "operations")
    __metatable_namespace__ = NS
    __metatable_identifier__ = "hyperliquid.operations"
    __metatable_description__ = "One owner-scoped sync request with its frozen report, publication outcome and recovery state."
    __metatable_labels__ = ["hyperliquid", "operations"]
    uid = col("Operation UID", "Stable sync request identifier.", primary=True)
    account = col("Account UID", "Bound Markets account UID.", fk=Binding.uid)
    owner = col("Owner", "Verified Main Sequence owner UID.")
    payload = col("Operation", "Serialized account sync result.")
    observation = col(
        "Observation", "Venue observation in Unix milliseconds.", sa.BigInteger, optional=True
    )
    snapshot = col(
        "Frozen observation",
        "Normalized venue report for exact publication recovery.",
        optional=True,
    )
    added = col("New fills", "Count of newly captured fills.", sa.Integer, optional=True)
    __table_args__ = (sa.UniqueConstraint("account", "observation", name="uq_hl_observation"),)


class Fill(PlatformManagedMetaTable, Base):
    __tablename__ = schema_table_name(NS, "fills")
    __metatable_namespace__ = NS
    __metatable_identifier__ = "hyperliquid.fills"
    __metatable_description__ = (
        "One observed public perpetual fill per account, perpetual symbol and venue trade ID."
    )
    __metatable_labels__ = ["hyperliquid", "fills"]
    account = col("Account UID", "Bound Markets account UID.", primary=True, fk=Binding.uid)
    coin = col("Symbol", "Native perpetual asset symbol.", primary=True)
    tid = col("Trade ID", "Exact decimal text of the venue trade ID.", primary=True)
    data = col("Fill", "Normalized execution economics in venue units.")


class ApiWallet(PlatformManagedMetaTable, Base):
    __tablename__ = schema_table_name(NS, "api_wallets")
    __metatable_namespace__ = NS
    __metatable_identifier__ = "hyperliquid.api_wallets"
    __metatable_description__ = (
        "Optional delegated signing credentials sealed by the API per account."
    )
    __metatable_labels__ = ["hyperliquid", "accounts"]
    account = col("Account", "Bound Markets account UID.", primary=True, fk=Binding.uid)
    agent = col("API wallet", "Delegated public address at enrollment.")
    envelope = col(
        "Sealed credential",
        "Authenticated ciphertext scoped to the owner, account, network and agent.",
    )


def models():
    return [Binding, Operation, Fill, ApiWallet]
