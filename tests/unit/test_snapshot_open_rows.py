from datetime import datetime
from types import SimpleNamespace

import polars as pl
import pytest

from dbt.adapters.polars.impl import PolarsAdapter

OLD = datetime(2024, 1, 1)
MID = datetime(2024, 1, 2)
NEW = datetime(2024, 1, 3)
NOW = datetime(2024, 1, 4)

OPEN_KEYS = 10  # rows 0..9 are open, and each has 99 closed versions before it
HISTORY = 99


class FakeCatalog:
    """A snapshot table, as a LazyFrame, that records what is applied to it."""

    def __init__(self, table: pl.DataFrame):
        self.table = table
        self.applied: tuple[pl.DataFrame, pl.DataFrame] | None = None

    def get_relation(self, relation):
        return self.table.lazy()

    def apply_snapshot_delta(self, relation, rows_to_close, rows_to_insert, scd_id_col):
        self.applied = (rows_to_close, rows_to_insert)


def snapshot_table(valid_to: str = "dbt_valid_to") -> pl.DataFrame:
    """For each of 10 keys: 99 closed versions and one open version."""
    rows: list[tuple] = []
    for key in range(OPEN_KEYS):
        for version in range(HISTORY):
            rows.append((key, f"v{version}", MID, OLD, MID))
        rows.append((key, "current", OLD, OLD, None))
    return pl.DataFrame(
        rows,
        schema={
            "id": pl.Int64,
            "value": pl.String,
            "updated_at": pl.Datetime("us"),
            "dbt_valid_from": pl.Datetime("us"),
            valid_to: pl.Datetime("us"),
        },
        orient="row",
    ).with_columns(
        pl.col("updated_at").alias("dbt_updated_at"),
        pl.format("id{}-{}", pl.col("id"), pl.col("value")).alias("dbt_scd_id"),
    )


def source(changed: set[int], new_keys: set[int]) -> pl.DataFrame:
    keys = sorted(set(range(OPEN_KEYS)) | new_keys)
    return pl.DataFrame(
        {
            "id": keys,
            "value": ["changed" if k in changed else "current" for k in keys],
            "updated_at": [NEW if k in changed else OLD for k in keys],
        },
        schema_overrides={"updated_at": pl.Datetime("us")},
    ).with_columns(
        pl.col("updated_at").alias("dbt_updated_at"),
        pl.format("id{}-{}", pl.col("id"), pl.col("value")).alias("dbt_scd_id"),
    )


def apply(table, src, meta_cols=None):
    catalog = FakeCatalog(table)
    PolarsAdapter._snapshot_apply_scd2(
        SimpleNamespace(),  # type: ignore[arg-type]
        catalog,  # type: ignore[arg-type]
        SimpleNamespace(),  # type: ignore[arg-type]
        src,
        "id",
        "timestamp",
        "updated_at",
        None,
        "ignore",
        NOW,
        meta_cols or {},
        None,
    )
    assert catalog.applied is not None
    return catalog.applied


@pytest.fixture
def collected_heights(monkeypatch):
    """The number of rows of every LazyFrame that gets collected."""
    heights: list[int] = []
    original = pl.LazyFrame.collect

    def spy(self, *args, **kwargs):
        frame = original(self, *args, **kwargs)
        heights.append(frame.height)
        return frame

    monkeypatch.setattr(pl.LazyFrame, "collect", spy)
    return heights


def test_closed_rows_are_not_read(collected_heights):
    table = snapshot_table()
    assert table.height == OPEN_KEYS * (HISTORY + 1)

    rows_to_close, rows_to_insert = apply(table, source({3}, {50}))

    assert max(collected_heights) <= OPEN_KEYS  # not 1,000
    assert rows_to_close["id"].to_list() == [3]
    assert rows_to_close["dbt_valid_to"].to_list() == [NEW]
    assert sorted(rows_to_insert["id"].to_list()) == [3, 50]
    assert rows_to_insert["dbt_valid_to"].is_null().all()


def test_unchanged_source_changes_nothing():
    rows_to_close, rows_to_insert = apply(snapshot_table(), source(set(), set()))
    assert rows_to_close.is_empty()
    assert rows_to_insert.is_empty()


def test_configured_column_names(collected_heights):
    table = snapshot_table(valid_to="valid_to")
    rows_to_close, rows_to_insert = apply(
        table, source({1}, set()), meta_cols={"dbt_valid_to": "valid_to"}
    )

    assert max(collected_heights) <= OPEN_KEYS
    assert rows_to_close["id"].to_list() == [1]
    assert rows_to_insert["id"].to_list() == [1]


@pytest.fixture(params=["delta", "iceberg"])
def real_catalog(request, tmp_path):
    """A real catalog, to check that its scan supports the filter on open rows."""
    from dbt.adapters.polars.catalogs import create_catalog, resolve_catalog_plugin

    if request.param == "iceberg":
        pytest.importorskip("pyiceberg")
        config = resolve_catalog_plugin("iceberg").config_class(
            name="snapshots",
            type="iceberg",
            schema="unused",
            pyiceberg_type="sql",
            uri=f"sqlite:///{tmp_path}/catalog.db",
            warehouse=f"file://{tmp_path}/warehouse",
        )
    else:
        config = resolve_catalog_plugin("local").config_class(
            name="snapshots", type="local", schema="main", root=str(tmp_path)
        )
    return create_catalog(config, str(tmp_path))


def test_snapshot_of_a_real_catalog(real_catalog):
    from dbt.adapters.polars.catalogs import PolarsRelation

    relation = PolarsRelation.create(schema="docs", identifier="customers_snapshot")
    real_catalog.write_relation(relation, snapshot_table(), [])

    PolarsAdapter._snapshot_apply_scd2(
        SimpleNamespace(),  # type: ignore[arg-type]
        real_catalog,
        relation,
        source({3}, {50}),
        "id",
        "timestamp",
        "updated_at",
        None,
        "ignore",
        NOW,
        {},
        None,
    )

    table = real_catalog.get_relation(relation).collect()
    open_rows = table.filter(pl.col("dbt_valid_to").is_null())
    assert table.height == OPEN_KEYS * (HISTORY + 1) + 2  # one new version, one new key
    assert open_rows.height == OPEN_KEYS + 1
    assert open_rows.filter(pl.col("id") == 3)["value"].to_list() == ["changed"]
    closed = table.filter((pl.col("id") == 3) & (pl.col("value") == "current"))
    assert closed["dbt_valid_to"].to_list() == [NEW]
