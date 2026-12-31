"""Local and Job operator actions. No exchange keys or trading commands."""

import argparse
import json
from pathlib import Path
from uuid import UUID

from ms_markets_connectors.services.ownership import AccountOwner

from .application import database, publisher
from .discovery import DiscoveryError
from .venue import InfoReader


def execute(args):
    if args.command == "migrate":
        db = database()
        db.migrate()
        if not db.ready():
            raise RuntimeError("Schema verification failed")
        return {"ready": True}

    if args.command == "revoke":
        database().revoke(
            str(args.account_uid), AccountOwner.main_sequence_user(str(args.owner_uid))
        )
        return {"revoked": True}

    if args.command == "universe":
        from .catalog import listings

        return listings(
            args.network, InfoReader().universe(network=args.network), not args.include_delisted
        ).model_dump()

    if args.command in {"plan", "register"}:
        universe = InfoReader().universe()
        if args.calendar or args.index_pattern or args.symbol:
            from .discovery import proposed
            from .markets import MarketsPublisher

            if not args.calendar or not args.index_pattern:
                raise ValueError("Both --calendar and --index-pattern are required")
            tx = MarketsPublisher.transactions_for_environment()
            cfg = proposed(universe, args.calendar, args.index_pattern, args.symbol)
            markets = MarketsPublisher(cfg, tx)
        else:
            markets = publisher()
        if args.command == "plan":
            return markets.plan(universe)
        approved = json.loads(args.approved_plan.read_text())
        return markets.register(universe, approved)

    markets = publisher()
    if args.command == "check":
        if not database().ready() or not markets.ready():
            raise RuntimeError("Readiness failed")
        return {"ready": True}

    db = database()
    if not db.ready():
        raise RuntimeError("Migrate storage first")
    address = args.address.lower()
    uid = (
        str(args.account_uid)
        if args.account_uid
        else str(markets.provision_account(address, args.name))
    )
    markets.verify_account(uid, address)
    db.enroll(uid, AccountOwner.main_sequence_user(str(args.owner_uid)), address)
    return {"account_uid": uid}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("migrate", help="Apply private database migrations")
    commands.add_parser("check", help="Verify schema and registered dependencies")
    universe = commands.add_parser("universe", help="List the complete original perpetuals catalog")
    universe.add_argument("--network", choices=("mainnet", "testnet"), required=True)
    universe.add_argument("--include-delisted", action="store_true")
    plan = commands.add_parser("plan", help="Print a read-only instrument registration plan")
    register = commands.add_parser(
        "register", help="Apply a reviewed plan and print verified config"
    )
    for action in (plan, register):
        action.add_argument("--calendar", help="Markets 24/7 calendar identifier")
        action.add_argument("--index-pattern", help="Markets index identifier containing {coin}")
        action.add_argument(
            "--symbol", action="append", default=[], help="Repeat to limit the plan"
        )
    register.add_argument("--approved-plan", required=True, type=Path)
    enroll = commands.add_parser(
        "enroll", help="Bind an operator-approved address to a verified owner"
    )
    enroll.add_argument("--address", required=True)
    enroll.add_argument("--owner-uid", type=UUID, required=True)
    target = enroll.add_mutually_exclusive_group(required=True)
    target.add_argument("--account-uid", type=UUID)
    target.add_argument("--name", help="Provision the Markets account with this name")
    revoke = commands.add_parser("revoke", help="Revoke the local account binding")
    revoke.add_argument("--owner-uid", type=UUID, required=True)
    revoke.add_argument("--account-uid", type=UUID, required=True)
    args = parser.parse_args(argv)
    try:
        answer = execute(args)
        print(json.dumps(answer, indent=2, sort_keys=True))
    except Exception as exc:
        if args.command == "plan" and isinstance(exc, DiscoveryError):
            parser.exit(1, f"Planning failed. {exc}\n")
        parser.exit(
            1,
            f"{args.command} failed ({type(exc).__name__}). Check permissions and configuration.\n",
        )
    return 0
