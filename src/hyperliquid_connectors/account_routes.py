"""Authenticated account explorer routes. All access decisions live in Accounts."""

import logging
from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Query, Request
from mainsequence_command_center.fastapi import api_error, dependency_unavailable, not_found
from ms_markets_connectors.contracts.explorer import (
    AccountKeysRemoved,
    AccountPage,
    AddressAccountResponse,
    ApiWalletEnrollment,
    HoldingsPage,
    RegistrationReview,
)
from ms_markets_connectors.contracts.resources import ResourceDiscoveryResponse
from ms_markets_connectors.fastapi.resources import (
    collection_response,
    resource_discovery,
    validate_ordering,
    validate_page_window,
)

from .accounts import Accounts, Blocked, Registration
from .credentials import InvalidAgent
from .ledger import Busy

logger = logging.getLogger(__name__)
Limit = Annotated[int, Query(ge=1, le=100)]
Offset = Annotated[int, Query(ge=0)]
AssetFilter = Annotated[list[str] | None, Query(max_length=100)]
ACCOUNT_SORT = ["account_name", "unique_identifier"]
POSITION_SORT = ["time_index", "asset_identifier"]


def _columns(names, sorts):
    return [
        dict(id=key, header=header, **({"sortable_key": key} if key in sorts else {}))
        for key, header in names.items()
    ]


def _page(items, ordering, limit, offset, model):
    field = ordering.removeprefix("-")

    def key(item):
        value = getattr(item, field)
        return value.casefold() if isinstance(value, str) else value

    items.sort(key=key, reverse=ordering.startswith("-"))
    envelope = collection_response(
        items=items[offset : offset + limit], total=len(items), limit=limit, offset=offset
    )
    return model.model_validate(envelope.model_dump(by_alias=True))


def _invoke(request, owner, action, *args, **kwargs):
    try:
        return action(Accounts(request.app.state.runtime, owner), *args, **kwargs)
    except PermissionError:
        raise not_found("Resource not found.") from None
    except InvalidAgent:
        raise api_error(
            status_code=400,
            code="invalid_agent",
            message="A matching active named API wallet is required on this network.",
        ) from None
    except Busy:
        raise api_error(
            status_code=409, code="account_busy", message="Account changed. Refresh and retry."
        ) from None
    except Blocked:
        raise api_error(
            status_code=409,
            code="registration_blocked",
            message="Registration cannot be completed.",
        ) from None
    except Exception as exc:
        logger.error("Account %s unavailable (%s)", action.__name__, type(exc).__name__)
        raise dependency_unavailable() from None


def account_router(owner):
    router = APIRouter(prefix="/v1/accounts", tags=["Accounts"])

    @router.get("/discovery")
    def discovery() -> ResourceDiscoveryResponse:
        return resource_discovery(
            resource_id="connector-accounts",
            label="Hyperliquid Accounts",
            item_label="account",
            identity_fields=["account_uid"],
            columns=_columns(
                {
                    "account_name": "Account",
                    "unique_identifier": "Identifier",
                    "is_paper": "Environment",
                    "account_is_active": "Status",
                    "credentials_stored": "Access",
                    "snapshot_time": "Last refresh",
                },
                ACCOUNT_SORT,
            ),
            searchable_fields=ACCOUNT_SORT,
            orderable_fields=ACCOUNT_SORT,
            filterable_fields=["account_is_active", "is_paper"],
            filter_types={"account_is_active": "boolean", "is_paper": "boolean"},
        )

    @router.get("")
    def accounts(
        request: Request,
        limit: Limit = 25,
        offset: Offset = 0,
        ordering: str = "account_name",
        search: Annotated[str, Query(max_length=255)] = "",
        active: bool | None = None,
        is_paper: bool | None = None,
    ) -> AccountPage:
        validate_page_window(limit=limit, offset=offset)
        validate_ordering(ordering, allowed_fields=set(ACCOUNT_SORT))
        rows = _invoke(request, owner(), Accounts.listed)
        text = search.strip().casefold()
        items = [
            row
            for row in rows
            if (active is None or row.account_is_active == active)
            and (is_paper is None or row.is_paper == is_paper)
            and (text in row.account_name.casefold() or text in row.unique_identifier.casefold())
        ]
        return _page(items, ordering, limit, offset, AccountPage)

    @router.post("/registration/preflight")
    def preflight(request: Request, body: Registration) -> RegistrationReview:
        return _invoke(request, owner(), Accounts.review, body)

    @router.post("", status_code=201)
    def register(request: Request, body: Registration) -> AddressAccountResponse:
        return _invoke(request, owner(), Accounts.register, body)

    @router.post("/{account_uid}/actions/enroll-api-wallet")
    def enroll_wallet(
        request: Request, account_uid: UUID, body: ApiWalletEnrollment
    ) -> AddressAccountResponse:
        return _invoke(request, owner(), Accounts.enroll_wallet, str(account_uid), body)

    @router.post("/{account_uid}/actions/remove-keys")
    def remove_keys(request: Request, account_uid: UUID) -> AccountKeysRemoved:
        return _invoke(request, owner(), Accounts.remove_keys, str(account_uid))

    @router.get("/{account_uid}")
    def detail(request: Request, account_uid: UUID) -> AddressAccountResponse:
        return _invoke(request, owner(), Accounts.detail, str(account_uid))

    def discovery_for(request, uid, history):
        _invoke(request, owner(), Accounts.authorize, str(uid))
        return resource_discovery(
            resource_id="connector-holdings-history" if history else "connector-latest-holdings",
            label="Holdings history" if history else "Latest holdings",
            item_label="holding",
            identity_fields=["account_uid", "holdings_set_uid", "asset_identifier"],
            columns=_columns(
                {
                    "time_index": "Snapshot time",
                    "asset_identifier": "Asset",
                    "quantity": "Quantity",
                    "direction": "Direction",
                    "holdings_set_uid": "Snapshot UID",
                },
                POSITION_SORT,
            ),
            orderable_fields=POSITION_SORT,
        )

    @router.get("/{account_uid}/holdings/discovery")
    def history_discovery(request: Request, account_uid: UUID) -> ResourceDiscoveryResponse:
        return discovery_for(request, account_uid, True)

    @router.get("/{account_uid}/holdings/latest/discovery")
    def latest_discovery(request: Request, account_uid: UUID) -> ResourceDiscoveryResponse:
        return discovery_for(request, account_uid, False)

    def positions(request, uid, history, ordering, limit, offset, asset_identifier):
        validate_page_window(limit=limit, offset=offset)
        validate_ordering(ordering, allowed_fields=set(POSITION_SORT))
        rows = _invoke(request, owner(), Accounts.positions, str(uid), history=history)
        if asset_identifier:
            rows = [r for r in rows if r.asset_identifier in asset_identifier]
        return _page(rows, ordering, limit, offset, HoldingsPage)

    @router.get("/{account_uid}/holdings/latest")
    def latest(
        request: Request,
        account_uid: UUID,
        limit: Limit = 25,
        offset: Offset = 0,
        ordering: str = "asset_identifier",
        asset_identifier: AssetFilter = None,
    ) -> HoldingsPage:
        return positions(request, account_uid, False, ordering, limit, offset, asset_identifier)

    @router.get("/{account_uid}/holdings")
    def history(
        request: Request,
        account_uid: UUID,
        limit: Limit = 25,
        offset: Offset = 0,
        ordering: str = "-time_index",
        asset_identifier: AssetFilter = None,
    ) -> HoldingsPage:
        """Position rows from the 100 most recent nonempty Markets snapshots."""
        return positions(request, account_uid, True, ordering, limit, offset, asset_identifier)

    return router
