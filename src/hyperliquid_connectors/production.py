"""Hosted entry points. The workflow selects Production and the SDK verifies the target."""

import os

from mainsequence.code_repository_context import require_code_repository_branch_context


def require_production():
    # The SDK compares both the Environment and branch with the exchanged workload
    # identity. A signed-in local Git checkout alone cannot run these entry points.
    scope = require_code_repository_branch_context("Hyperliquid")
    if not scope.is_authenticated_runtime or not scope.organization_environment_uid:
        raise RuntimeError("Hyperliquid requires an authenticated workload Environment")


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
    return MarketsPublisher.from_registry()
