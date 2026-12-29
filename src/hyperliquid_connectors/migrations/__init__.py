from __future__ import annotations

from metatables.migrations import (
    build_alembic_version_metatable,
    build_metatable_migration_provider,
)

from hyperliquid_connectors.tables import metadata, models

CodeRepositoryAlembicVersion = build_alembic_version_metatable(
    class_name="CodeRepositoryAlembicVersion",
    namespace="hyperliquid",
    identifier="hyperliquid_connectors.alembic_version",
    schema="public",
    table_name="hyperliquid_schema_version",
)

migration = build_metatable_migration_provider(
    package="hyperliquid_connectors",
    migration_namespace="hyperliquid",
    script_location="hyperliquid_connectors.migrations:",
    version_location_prefix="hyperliquid_connectors.migrations:versions",
    target_metadata=metadata,
    alembic_registry=CodeRepositoryAlembicVersion,
    metatable_models=models(),
    branch_access={"hyperliquid": "editor"},
)


__all__ = ["CodeRepositoryAlembicVersion", "migration"]
