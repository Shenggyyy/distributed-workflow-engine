"""Configure migrations against test-owned schemas."""

from typing import Any

from alembic.config import Config
from sqlalchemy import Connection, Select, Table, select, text


def legacy_rows(table: Table) -> Select[tuple[Any, ...]]:
    """Project the columns that existed on both sides of the historical upgrade."""
    return select(*(c for c in table.c if c.name != "input_json")).order_by(
        *table.primary_key.columns
    )


def migration_config(connection: Connection, schema: str) -> Config:
    connection.execute(text(f'SET LOCAL search_path TO "{schema}"'))
    config = Config()
    config.set_main_option("script_location", "workflow_engine:migrations")
    config.attributes["connection"] = connection
    return config
