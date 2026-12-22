from pathlib import Path

import polars as pl
import pytest
from dbt.adapters.contracts.relation import RelationType
from dbt_common.exceptions import DbtRuntimeError
from dbt_polars_catalog_local import LocalCatalog
from dbt_polars_catalog_local.catalog import LocalCatalogConfig
from deltalake import DeltaTable

from dbt.adapters.polars.catalogs import PolarsRelation


@pytest.fixture
def catalog(tmp_path):
    config = LocalCatalogConfig(
        name="local", type="local", schema="main", root=str(tmp_path)
    )
    return LocalCatalog(config, str(tmp_path))


def relation(file_format=None):
    return PolarsRelation.create(
        database="local",
        schema="main",
        identifier="table",
        type=RelationType.Table,
        catalog="local",
        file_format=file_format,
    )


def appended(catalog, batches=3):
    table = relation()
    catalog.create_schema(table)
    catalog.write_relation(table, pl.DataFrame({"id": [0]}), [])
    for i in range(1, batches):
        catalog.append_relation(table, pl.DataFrame({"id": [i]}))
    return table


def overwritten(catalog):
    table = appended(catalog)
    catalog.write_relation(table, pl.DataFrame({"id": [10]}), [])
    return table


def parquet_files(catalog, table) -> set[str]:
    # Polars 2.2 writes appends into a subdirectory per write
    return {path.name for path in Path(catalog.get_uri(table)).rglob("*.parquet")}


def rows(catalog, table) -> list[int]:
    return sorted(catalog.get_relation(table).collect()["id"])


def test_compact_rewrites_the_files_into_one(catalog):
    table = appended(catalog)

    summary = catalog.compact_relation(table)

    assert summary == "rewrote 3 file(s) into 1"
    assert len(DeltaTable(catalog.get_uri(table)).file_uris()) == 1
    assert rows(catalog, table) == [0, 1, 2]


def test_vacuum_below_the_table_retention_needs_force(catalog):
    table = overwritten(catalog)
    files = parquet_files(catalog, table)

    with pytest.raises(DbtRuntimeError, match="force=true"):
        catalog.vacuum_relation(table, 0, False)

    assert parquet_files(catalog, table) == files


def test_vacuum_with_force_removes_the_unused_files(catalog):
    table = overwritten(catalog)

    summary = catalog.vacuum_relation(table, 0, True)

    assert summary == "removed 3 file(s)"
    assert len(parquet_files(catalog, table)) == 1
    assert rows(catalog, table) == [10]


def test_vacuum_within_the_retention_keeps_the_files(catalog):
    table = overwritten(catalog)

    assert catalog.vacuum_relation(table, 168, False) == "removed 0 file(s)"
    assert len(parquet_files(catalog, table)) == 4


@pytest.mark.parametrize(
    "name, maintain",
    [
        ("compact", lambda c, t: c.compact_relation(t)),
        ("vacuum", lambda c, t: c.vacuum_relation(t, 168, False)),
    ],
)
def test_maintenance_needs_a_delta_table(catalog, name, maintain):
    table = relation(file_format="parquet")
    catalog.create_schema(table)
    catalog.write_relation(table, pl.DataFrame({"id": [1]}), [])

    with pytest.raises(DbtRuntimeError, match=f"{name} is only supported for delta"):
        maintain(catalog, table)
