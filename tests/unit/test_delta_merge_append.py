"""A merge whose keys are all new is committed as an append. It must leave the table
exactly as delta-rs' merge would, or fail where the merge fails: each case runs
both ways on twin tables and compares the schema and rows, or the error."""

import subprocess
import sys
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


# ---- memory -----------------------------------------------------------------------

_MEASURE = """
import sys
from pathlib import Path
import polars as pl
from dbt.adapters.polars.catalogs.formats.delta import DeltaFormat
uri, start, rows = sys.argv[1], int(sys.argv[2]), int(sys.argv[3])
mode = sys.argv[4]
if mode == "merge":
    DeltaFormat._append_if_all_new = staticmethod(lambda *a: False)
df = pl.DataFrame({
    "id": pl.int_range(start, start + rows, eager=True),
    "file": pl.repeat("new", rows, eager=True),
    "value": pl.int_range(0, rows, eager=True) * 3,
})
if mode != "none":
    DeltaFormat.merge(uri, df, ["id"], None, None, False)
# VmHWM, the peak RSS of this process (ru_maxrss carries the parent's across exec).
status = Path("/proc/self/status").read_text().splitlines()
print(next(int(line.split()[1]) for line in status if line.startswith("VmHWM:")))
"""

_TARGET_ROWS = 30_000_000
_BATCH_ROWS = 3_000_000


def _peak_kb(uri: str, start: int, mode: str) -> int:
    """Peak RSS of a fresh process that builds the batch and merges it ("merge":
    delta-rs' merge, "auto": as DeltaFormat.merge decides, "none": no merge)."""
    out = subprocess.run(
        [
            sys.executable,
            "-c",
            _MEASURE,
            uri,
            str(start),
            str(_BATCH_ROWS),
            mode,
        ],
        capture_output=True,
        text=True,
        check=True,
    )
    return int(out.stdout.strip().splitlines()[-1])


@pytest.mark.skipif(sys.platform != "linux", reason="VmHWM from /proc")
def test_a_new_batch_into_a_large_table_takes_less_memory_than_the_merge(tmp_path):
    """3M new rows into a 30M-row table, each way in a fresh process: the append
    grows peak memory by well under what delta-rs' merge does."""
    target = pl.DataFrame(
        {
            "id": pl.int_range(0, _TARGET_ROWS, eager=True),
            "file": pl.repeat("old", _TARGET_ROWS, eager=True),
            "value": pl.int_range(0, _TARGET_ROWS, eager=True),
        }
    )
    merged, appended = str(tmp_path / "merged"), str(tmp_path / "appended")
    for uri in (merged, appended):
        target.write_delta(uri, delta_write_options={"target_file_size": 64 * 2**20})
    del target

    base_kb = _peak_kb(merged, _TARGET_ROWS, "none")
    merge_kb = _peak_kb(merged, _TARGET_ROWS, "merge") - base_kb
    append_kb = _peak_kb(appended, _TARGET_ROWS, "auto") - base_kb

    print(
        f"peak over {base_kb // 1024} MB: merge {merge_kb // 1024} MB, "
        f"append {append_kb // 1024} MB"
    )
    assert _last_operation(merged) == "MERGE"
    assert _last_operation(appended) == "WRITE"
    assert pl.scan_delta(appended).select(pl.len()).collect().item() == (
        _TARGET_ROWS + _BATCH_ROWS
    )
    assert append_kb < merge_kb / 2, (merge_kb // 1024, append_kb // 1024)
