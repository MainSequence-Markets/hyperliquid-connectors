"""The workflow runs this Job before promoting the read-only API."""

from metatables import upgrade_application

from hyperliquid_connectors.production import require_production

if __name__ == "__main__":
    require_production()
    upgrade_application("hyperliquid_connectors.migrations:migration")
    print("Hyperliquid ledger migration finalized")
