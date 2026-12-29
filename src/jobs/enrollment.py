"""Trusted operator Job. Authorize the owner's address before invoking this Job."""

from argparse import ArgumentParser
from uuid import UUID

from ms_markets_connectors.services.ownership import AccountOwner

from hyperliquid_connectors.hosted import HostedLedger
from hyperliquid_connectors.markets import PREFIX
from hyperliquid_connectors.production import production_publisher, require_production


def main():
    parser = ArgumentParser()
    parser.add_argument("action", choices=("enroll", "revoke"))
    parser.add_argument("--owner-uid", type=UUID, required=True)
    parser.add_argument("--account-uid", type=UUID, required=True)
    args = parser.parse_args()
    require_production()
    db = HostedLedger()
    owner = AccountOwner.main_sequence_user(str(args.owner_uid))
    uid = str(args.account_uid)
    if args.action == "revoke":
        db.revoke(uid, owner)
        print("Binding revoked")
        return
    from msm.api.accounts import Account

    service = production_publisher()
    account = Account.get_by_uid(uid)
    if not account or not account.unique_identifier.startswith(PREFIX):
        raise ValueError("Invalid Hyperliquid account")
    address = account.unique_identifier.removeprefix(PREFIX)
    service.verify_account(uid, address)
    db.enroll(uid, owner, address)
    print("Verified account binding registered")


if __name__ == "__main__":
    main()
