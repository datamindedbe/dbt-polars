"""A merge whose keys are all new is committed as an append. It must leave the table
exactly as delta-rs' merge would, or fail where the merge fails: each case runs
both ways on twin tables and compares the schema and rows, or the error."""

from datetime import datetime
from decimal import Decimal
from pathlib import Path

import polars as pl
import pytest
from deltalake import DeltaTable

from dbt.adapters.polars.catalogs.formats.delta import DeltaFormat

TARGET = pl.DataFrame(
    {
        "id": pl.Series([1, 2], dtype=pl.Int64),
        "value": ["a", "b"],
        "amount": pl.Series(
            [Decimal("1.50"), Decimal("2.25")], dtype=pl.Decimal(18, 2)
        ),
        "ts": [datetime(2026, 1, 1), datetime(2026, 1, 2)],
        "tags": [["x"], ["y", "z"]],
        "nested": [{"k": 1}, {"k": 2}],
    }
)


def _new(**overrides) -> pl.DataFrame:
    """Two rows with new keys, in TARGET's schema, with columns overridden."""
    df = pl.DataFrame(
        {
            "id": pl.Series([3, 4], dtype=pl.Int64),
            "value": ["c", None],
            "amount": pl.Series([Decimal("3.00"), None], dtype=pl.Decimal(18, 2)),
            "ts": [datetime(2026, 1, 3), None],
            "tags": pl.Series([[], None], dtype=pl.List(pl.String)),
            "nested": [{"k": 3}, None],
        }
    )
    return df.with_columns(**overrides) if overrides else df


CASES = {
    "same schema": lambda: _new(),
    "narrower int key": lambda: _new(id=pl.col("id").cast(pl.Int32)),
    "columns reordered": lambda: _new().select(reversed(TARGET.columns)),
    "a column missing": lambda: _new().drop("tags"),
    "an extra column": lambda: _new(extra=pl.lit(True)),
    "float into a string column": lambda: _new(value=pl.lit(1.5)),
    "int into a decimal column": lambda: _new(amount=pl.lit(7)),
    "timestamp in ns": lambda: _new(ts=pl.col("ts").cast(pl.Datetime("ns"))),
    "timestamp with a time zone": lambda: _new(
        ts=pl.col("ts").dt.replace_time_zone("UTC")
    ),
    "null keys": lambda: _new(id=pl.lit(None, dtype=pl.Int64)),
    "string view value": lambda: _new(value=pl.col("value").cast(pl.String)),
    "no rows": lambda: _new().clear(),
    "a column of nulls": lambda: _new(value=pl.lit(None)),
    "a list of nulls": lambda: _new(tags=pl.Series([[], None])),
}


_MESSAGES: dict[str, str] = {}


# Sources the append refuses, so the merge writes them: columns of nulls, and a
# schema difference only schema evolution lets an append through.
FALLBACK = {"a column of nulls", "a list of nulls"}
FALLBACK_FIXED = {"a column missing", "an extra column"}


def _outcome(uri: str, df: pl.DataFrame, evolve: bool):
    try:
        DeltaFormat.merge(uri, df, ["id"], None, None, evolve)
    except Exception as e:  # noqa: BLE001 - compared between the two paths
        _MESSAGES[uri] = f"{type(e).__name__}: {e}"
        return ("error", type(e).__name__)
    table = pl.read_delta(uri)
    return (
        "ok",
        dict(table.schema),
        sorted(table.rows(), key=repr),
    )


def _last_operation(uri: str) -> str:
    return next(iter(DeltaTable(uri).history(1)))["operation"]


@pytest.mark.parametrize("partitioned", [False, True], ids=["flat", "partitioned"])
@pytest.mark.parametrize("evolve", [False, True], ids=["fixed", "evolve"])
@pytest.mark.parametrize("case", list(CASES))
def test_append_matches_the_merge(
    tmp_path: Path, monkeypatch, case, evolve, partitioned
):
    options = {"partition_by": ["value"]} if partitioned else {}
    merged, appended = str(tmp_path / "merged"), str(tmp_path / "appended")
    for uri in (merged, appended):
        TARGET.write_delta(uri, delta_write_options=options)
    source = CASES[case]()

    with monkeypatch.context() as m:
        m.setattr(DeltaFormat, "_append_if_all_new", staticmethod(lambda *a: False))
        expected = _outcome(merged, source, evolve)
    actual = _outcome(appended, source, evolve)

    assert actual == expected, (_MESSAGES.get(merged), _MESSAGES.get(appended))
    if expected[0] == "ok" and source.height:
        assert _last_operation(merged) == "MERGE"
        # What the append cannot write goes to the merge.
        assert _last_operation(appended) == (
            "MERGE"
            if case in FALLBACK or (case in FALLBACK_FIXED and not evolve)
            else "WRITE"
        )
