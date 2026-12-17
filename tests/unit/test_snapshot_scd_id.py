import hashlib
from datetime import datetime
from types import SimpleNamespace

import polars as pl
import pytest

import dbt.adapters.polars.impl as impl
from dbt.adapters.polars.impl import PolarsAdapter

OLD = datetime(2024, 1, 1)
NEW = datetime(2024, 1, 2)
OPEN = None
NOW = datetime(2024, 1, 3)


def md5(key: str, updated_at: datetime) -> str:
    """dbt's scd id: the md5 of the key and the timestamp, as Polars writes it."""
    text = pl.Series([updated_at], dtype=pl.Datetime("us")).cast(pl.String)[0]
    return hashlib.md5(f"{key}|{text}".encode()).hexdigest()


class FakeCatalog:
    """Holds a snapshot table and records what is applied to it."""

    def __init__(self, existing: pl.DataFrame):
        self.existing = existing
        self.applied: tuple[pl.DataFrame, pl.DataFrame] | None = None

    def get_relation(self, relation):
        return self.existing.lazy()

    def apply_snapshot_delta(self, relation, rows_to_close, rows_to_insert, scd_id_col):
        self.applied = (rows_to_close, rows_to_insert)


@pytest.fixture
def hashed_heights(monkeypatch):
    """The number of rows each _add_scd_id call hashes."""
    heights: list[int] = []
    original = impl._add_scd_id

    def spy(df, unique_key):
        heights.append(df.height)
        return original(df, unique_key)

    monkeypatch.setattr(impl, "_add_scd_id", spy)
    return heights


def existing_snapshot(n: int) -> pl.DataFrame:
    return pl.DataFrame(
        {
            "id": list(range(n)),
            "value": ["a"] * n,
            "updated_at": [OLD] * n,
            "dbt_updated_at": [OLD] * n,
            "dbt_scd_id": [md5(str(i), OLD) for i in range(n)],
            "dbt_valid_from": [OLD] * n,
            "dbt_valid_to": pl.Series([OPEN] * n, dtype=pl.Datetime("us")),
        },
    ).with_columns(
        pl.col("updated_at", "dbt_updated_at", "dbt_valid_from").cast(pl.Datetime("us"))
    )


def apply(existing, source):
    catalog = FakeCatalog(existing)
    PolarsAdapter._snapshot_apply_scd2(
        SimpleNamespace(),  # type: ignore[arg-type]
        catalog,  # type: ignore[arg-type]
        SimpleNamespace(),  # type: ignore[arg-type]
        source,
        "id",
        "timestamp",
        "updated_at",
        None,
        "ignore",
        NOW,
        {},
        None,
    )
    assert catalog.applied is not None
    return catalog.applied


def test_only_inserted_rows_are_hashed(hashed_heights):
    n = 1_000
    existing = existing_snapshot(n)
    # Row 0 changed, rows 1..n-1 did not, and row n is new
    source = pl.DataFrame(
        {
            "id": list(range(n + 1)),
            "value": ["b"] + ["a"] * (n - 1) + ["a"],
            "updated_at": [NEW] + [OLD] * n,
        },
    ).with_columns(
        pl.col("updated_at").cast(pl.Datetime("us")),
        pl.col("updated_at").cast(pl.Datetime("us")).alias("dbt_updated_at"),
    )

    rows_to_close, rows_to_insert = apply(existing, source)

    assert hashed_heights == [2]  # not n + 1
    assert rows_to_close["id"].to_list() == [0]
    inserted = rows_to_insert.sort("id")
    assert inserted["id"].to_list() == [0, n]
    assert inserted["dbt_scd_id"].to_list() == [md5("0", NEW), md5(str(n), OLD)]
    assert inserted["dbt_valid_to"].is_null().all()


def test_unchanged_source_hashes_nothing(hashed_heights):
    existing = existing_snapshot(100)
    source = existing.select("id", "value", "updated_at", "dbt_updated_at")

    rows_to_close, rows_to_insert = apply(existing, source)

    assert rows_to_close.is_empty()
    assert rows_to_insert.is_empty()
    assert hashed_heights == [0]
