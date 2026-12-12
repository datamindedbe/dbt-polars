from types import SimpleNamespace

import polars as pl
import pytest

from dbt.adapters.polars.catalogs import (
    PolarsRelation,
    create_catalog,
    resolve_catalog_plugin,
)
from dbt.adapters.polars.impl import (
    PolarsAdapter,
    _first_sql_keyword,
    _has_sql_tokens,
)


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        ("SELECT 1", True),
        ("  -- leading comment\n  INSERT INTO s.t VALUES (1);", True),
        ("-- comment only", False),
        ("/* block comment */ ; ", False),
        ("   ;  ", False),
    ],
)
def test_has_sql_tokens(sql: str, expected: bool) -> None:
    assert _has_sql_tokens(sql) is expected


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        ("SELECT 1", "SELECT"),
        ("  -- leading comment\n  insert into s.t values (1)", "INSERT"),
        ("/* block comment */ UPDATE s.t SET x = 1", "UPDATE"),
        ("DELETE FROM s.t WHERE id = 1", "DELETE"),
        ("MERGE INTO s.t USING s.u ON t.id = u.id WHEN MATCHED THEN DELETE", "MERGE"),
        ("CALL primary.system.rewrite_data_files(table => 's.t')", "CALL"),
        ("-- only a comment", ""),
        ("   ", ""),
    ],
)
def test_first_sql_keyword(sql: str, expected: str) -> None:
    assert _first_sql_keyword(sql) == expected


def test_supports_sql_hooks_false_without_register_catalog(
    monkeypatch, tmp_path
) -> None:
    pytest.importorskip("pyiceberg")
    config = resolve_catalog_plugin("iceberg").config_class(
        name="iceberg_test",
        type="iceberg",
        schema="main",
        pyiceberg_type="sql",
        uri=f"sqlite:///{tmp_path}/catalog.db",
        warehouse=f"file://{tmp_path}/warehouse",
    )
    catalog = create_catalog(config, "")
    adapter = object.__new__(PolarsAdapter)
    adapter.config = SimpleNamespace(
        credentials=SimpleNamespace(catalog_configs={"iceberg_test": config})
    )
    adapter.CatalogAdapters = {"iceberg_test": catalog}
    monkeypatch.setattr(
        "dbt.adapters.polars.impl._polars_supports_sql_catalog", lambda: False
    )
    assert adapter.supports_sql_hooks() is False


def test_local_catalog_does_not_support_sql_catalog(tmp_path) -> None:
    config = resolve_catalog_plugin("local").config_class(
        name="local",
        type="local",
        root=str(tmp_path),
        schema="main",
    )
    catalog = create_catalog(config, "")
    assert catalog.supports_sql_catalog() is False
    assert catalog.sql_catalog() is None


def test_iceberg_catalog_sql_catalog_and_cache_invalidation(tmp_path) -> None:
    pytest.importorskip("pyiceberg")
    config = resolve_catalog_plugin("iceberg").config_class(
        name="iceberg_test",
        type="iceberg",
        schema="main",
        pyiceberg_type="sql",
        uri=f"sqlite:///{tmp_path}/catalog.db",
        warehouse=f"file://{tmp_path}/warehouse",
    )
    catalog = create_catalog(config, "")
    assert catalog.supports_sql_catalog() is True

    entry = catalog.sql_catalog()
    assert entry is not None
    pyiceberg_cat, storage_options = entry
    assert pyiceberg_cat is catalog._catalog
    assert storage_options is None

    relation = PolarsRelation.create(schema="main", identifier="items")
    catalog.write_relation(relation, pl.DataFrame({"id": [1]}), [])
    assert ("main", "items") in catalog._table_cache
    assert "main" in catalog._known_namespaces

    catalog.invalidate_sql_catalog_cache()
    assert catalog._table_cache == {}
    assert catalog._known_namespaces == set()
