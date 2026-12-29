"""Select the verified Production environment and instrument configuration."""

import json
import os
from pathlib import Path

from mainsequence.code_repository_context import (
    resolve_code_repository_branch_uid,
    resolve_organization_environment_uid,
)


def require_production():
    if (
        resolve_organization_environment_uid("Hyperliquid")
        != "18595d12-f92a-4960-84cd-0c6798a1ad25"
        or resolve_code_repository_branch_uid("Hyperliquid")
        != "43412fc5-a14b-4754-94c5-3e66381d5c12"
    ):
        raise RuntimeError("Unexpected Hyperliquid deployment context")


def production_publisher():
    from .markets import MarketsPublisher

    require_production()
    if any(
        os.getenv(var)
        for var in (
            "MARKETS_API_URL",
            "MARKETS_API_TOKEN",
            "MARKETS_API_RELEASE_UID",
            "MARKETS_API_RELEASE_NAME",
            "MARKETS_API_REPOSITORY_NAME",
        )
    ):
        raise RuntimeError("Markets endpoint overrides are disabled")
    return MarketsPublisher.from_config(
        json.loads(Path(__file__).with_name("production.json").read_text())
    )
