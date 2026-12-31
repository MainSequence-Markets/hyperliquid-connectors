"""Authenticated read-only API. Only authorized Markets writes are possible."""

import json
import logging
import os
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from functools import partial
from pathlib import Path
from time import monotonic
from uuid import UUID

from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from mainsequence.client import User
from mainsequence.server.fastapi import install_request_identity
from mainsequence_command_center.fastapi import api_error, dependency_unavailable, not_found
from ms_markets_connectors.contracts.account_sync import (
    ACCOUNT_SYNC_PATH,
    OPERATION_PATH,
    AccountSyncOperation,
)
from ms_markets_connectors.contracts.explorer import (
    AccountAccess,
    AccountCapabilities,
    ConnectorConfiguration,
    ExplorerCatalog,
)
from ms_markets_connectors.contracts.resources import CapabilitySummary
from ms_markets_connectors.services.ownership import AccountOwner
from ms_markets_connectors.services.sync_context import SyncContext, current_sync

from .account_routes import account_router
from .binding import Wallet
from .catalog import Network, Universe, listings
from .credentials import production_cipher
from .hosted import HostedLedger
from .ledger import Busy, Ledger
from .markets import MarketsPublisher
from .venue import InfoReader

logger = logging.getLogger(__name__)


def database():
    url = os.environ["HYPERLIQUID_DATABASE_URL"]
    if not url.startswith("postgresql+psycopg://"):
        raise ValueError("A PostgreSQL database using psycopg is required")
    return Ledger(url)


def publisher():
    config = json.loads(Path(os.environ["HYPERLIQUID_MARKETS_CONFIG"]).read_text())
    return MarketsPublisher.from_config(config)


@dataclass(frozen=True)
class Runtime:
    ledger: Ledger | HostedLedger
    reader: InfoReader
    markets: MarketsPublisher
    cipher: AESGCM | None = field(default=None, repr=False)

    def ready(self):
        return self.ledger.ready() and self.markets.ready()

    def sync(self, uid, actor):
        ctx = current_sync() or SyncContext()

        def capture(address, *, since_ms):
            # Ledger.run has already authorized the local binding and claimed the account.
            with ctx.measure("verify_before_read"):
                self.markets.verify_account(uid, address)
            wallet = Wallet.parse(address, actor)
            with ctx.measure("venue"):
                report = self.reader.read(wallet.address, network=wallet.network, since_ms=since_ms)
            if report["address"] != wallet.address:
                raise ValueError("Unexpected address")
            # Freeze the complete locator so replay cannot cross owners or networks.
            return dict(report, address=address)

        with ctx.activate():
            return self.ledger.run(uid, actor, capture, partial(self.markets.publish, fresh=True))


def configured():
    if os.getenv("HYPERLIQUID_STORAGE") == "metatables":
        from .production import production_publisher

        return Runtime(HostedLedger(), InfoReader(), production_publisher(), production_cipher())
    components = Runtime(database(), InfoReader(), publisher())
    if not components.ledger.ready():
        raise RuntimeError("Run the provider migration before serving")
    return components


def owner():
    user = User.get_requester() or User.get_logged_user()
    return AccountOwner.main_sequence_user(user.uid)


def create_app(runtime: Runtime | None = None):
    @asynccontextmanager
    async def lifespan(app):
        try:
            app.state.runtime = runtime or configured()
        except Exception as exc:
            logger.error("Setup failed (%s)", type(exc).__name__)
            raise RuntimeError("Provider startup failed. Check configuration and schema.") from None
        try:
            yield
        finally:
            if runtime is None and isinstance(app.state.runtime.ledger, Ledger):
                app.state.runtime.ledger.engine.dispose()

    app = FastAPI(title="Hyperliquid read-only perpetuals", lifespan=lifespan)

    @app.exception_handler(RequestValidationError)
    async def invalid(request: Request, exc):
        return JSONResponse(
            status_code=422,
            content={"detail": {"code": "invalid_request", "message": "Invalid request."}},
        )

    @app.get("/v1/assets/perpetuals", tags=["Assets"])
    def perpetuals(network: Network, active_only: bool = True) -> Universe:
        owner()
        try:
            return listings(
                network, app.state.runtime.reader.universe(network=network), active_only
            )
        except Exception as exc:
            logger.error("Perpetuals unavailable (%s)", type(exc).__name__)
            raise dependency_unavailable() from None

    @app.get("/v1/project-state/configuration")
    def configuration() -> ConnectorConfiguration:
        actor = owner()
        return ConnectorConfiguration(
            request_user_uid=str(actor.user_uid),
            account_family="perpetuals",
            paper_environment="testnet",
            account_access=AccountAccess(
                read_auth="public_address",
                networks=["mainnet", "testnet"],
                api_wallet_enrollment=not actor.is_external
                and app.state.runtime.cipher is not None,
                trading_enabled=False,
            ),
        )

    @app.get("/v1/project-state/capabilities")
    def capabilities() -> ExplorerCatalog:
        actor = owner()
        register = not actor.is_external and bool(actor.user_uid)
        summary = CapabilitySummary(
            key="accounts",
            name="Accounts",
            purpose="Read original Hyperliquid perpetuals and publish verified holdings",
            contents=[
                "original perpetuals on mainnet and testnet",
                "holdings",
                "recent fill coverage",
            ],
            actions=["list", "detail", "sync", "recover"] + (["register"] if register else []),
            surfaces=["api"],
            availability="partial",
        )
        return ExplorerCatalog(
            accounts=AccountCapabilities(
                list=True,
                detail=True,
                registration=register,
                latest=True,
                history=True,
                sync=True,
                recover=True,
            ),
            capabilities=[summary],
            features=[{"id": summary.key, "status": summary.availability}],
        )

    @app.get("/v1/project-state/readiness")
    def readiness():
        try:
            if app.state.runtime.ready():
                return {"ready": True}
        except Exception as exc:
            logger.error("Readiness failed (%s)", type(exc).__name__)
        raise dependency_unavailable()

    def invoke(action, uid):
        actor = owner()
        clock = monotonic()
        result = "unavailable"
        operation_id = None
        rt = app.state.runtime
        try:
            if action == "sync":
                operation = rt.sync(uid, actor)
            elif action == "recover":
                operation = rt.ledger.recover(uid, actor, rt.markets.publish)
            else:
                operation = rt.ledger.get(uid, actor)
            if operation is None:
                raise PermissionError
            operation_id = operation.operation_uid
            result = operation.status
            return operation
        except PermissionError:
            result = "not_found"
            raise not_found("Resource not found.") from None
        except Busy as exc:
            result = "busy"
            operation_id = exc.operation_uid
            error = api_error(
                status_code=409,
                code="capture_pending",
                message="Check the pending operation before retrying.",
            )
            if operation_id:
                error.headers = {"Location": OPERATION_PATH.format(operation_uid=operation_id)}
            raise error from None
        except Exception as exc:
            logger.error("Dependency failed during %s (%s)", action, type(exc).__name__)
            raise dependency_unavailable() from None
        finally:
            logger.info(
                "connector_request",
                extra={
                    "action": action,
                    "operation_uid": operation_id,
                    "outcome": result,
                    "duration_ms": round((monotonic() - clock) * 1000),
                },
            )

    @app.post(ACCOUNT_SYNC_PATH)
    def sync(request: Request, account_uid: UUID) -> AccountSyncOperation:
        with SyncContext(timeout=270).activate() as ctx:
            try:
                return invoke("sync", str(account_uid))
            finally:
                fields = request.scope.setdefault("state", {}).setdefault("platform_log_fields", {})
                fields.setdefault("data", {})["sync"] = ctx.metrics()

    @app.get(OPERATION_PATH)
    def get(operation_uid: UUID) -> AccountSyncOperation:
        return invoke("get", str(operation_uid))

    @app.post(OPERATION_PATH + "/actions/recover")
    def recover(operation_uid: UUID) -> AccountSyncOperation:
        return invoke("recover", str(operation_uid))

    app.include_router(account_router(owner))
    install_request_identity(app)
    return app


app = create_app()
