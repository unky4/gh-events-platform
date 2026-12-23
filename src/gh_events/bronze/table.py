"""Open the local Iceberg catalog and the bronze tables (ADR-0006).

Locally: PyIceberg's SQL catalog in one SQLite file, warehouse on the same disk as the raw zone:

    <root>/lakehouse/catalog.db
    <root>/lakehouse/warehouse/bronze/events/{data,metadata}/...

In the cloud (Module 7) only ``open_catalog`` changes: a managed, serverless Iceberg catalog.
"""

from __future__ import annotations

from pathlib import Path

from pyiceberg.catalog import Catalog
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.exceptions import NamespaceAlreadyExistsError, NoSuchTableError
from pyiceberg.table import Table

from gh_events.bronze.schema import (
    EVENTS, EVENTS_PARTITION_SPEC, EVENTS_SCHEMA, NAMESPACE, QUARANTINE, QUARANTINE_SCHEMA, TABLE_PROPERTIES,
)

LAKEHOUSE_DIR = "lakehouse"


def lakehouse_dir(root: str | Path) -> Path:
    return Path(root) / LAKEHOUSE_DIR


def open_catalog(root: str | Path) -> Catalog:
    base = lakehouse_dir(root)
    (base / "warehouse").mkdir(parents=True, exist_ok=True)
    return SqlCatalog("local", uri=f"sqlite:///{base / 'catalog.db'}", warehouse=f"file://{base / 'warehouse'}")


def _load_or_create(catalog: Catalog, name: str, **create_args) -> Table:
    try:
        return catalog.load_table(name)
    except NoSuchTableError:
        try:
            catalog.create_namespace(NAMESPACE)
        except NamespaceAlreadyExistsError:
            pass
        return catalog.create_table_if_not_exists(name, properties=TABLE_PROPERTIES, **create_args)


def events_table(catalog: Catalog) -> Table:
    return _load_or_create(catalog, EVENTS, schema=EVENTS_SCHEMA, partition_spec=EVENTS_PARTITION_SPEC)


def quarantine_table(catalog: Catalog) -> Table:
    return _load_or_create(catalog, QUARANTINE, schema=QUARANTINE_SCHEMA)
