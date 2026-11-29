"""DeltaFormat.merge / delete_matched against real Delta tables: many batches,
partitions, null keys, predicates, schema evolution and concurrent writers."""

import threading
from datetime import datetime, timedelta
from pathlib import Path

import polars as pl
import pytest
from deltalake import DeltaTable, write_deltalake

from dbt.adapters.polars.catalogs.formats.delta import DeltaFormat


@pytest.fixture
def table(tmp_path: Path) -> str:
    uri = str(tmp_path / "t")
    write_deltalake(uri, pl.DataFrame({"id": [1, 2], "value": ["a", "b"]}).to_arrow())
    return uri


def merge(uri: str, df: pl.DataFrame, keys=("id",), evolve=False, predicates=None):
    DeltaFormat.merge(uri, df, list(keys), None, predicates, evolve)


def rows(uri: str) -> list[tuple]:
    return sorted(pl.read_delta(uri).rows(), key=str)


@pytest.mark.parametrize("method", ["merge", "delete_matched"])
def test_delta_rs_reuses_the_collected_source(table, monkeypatch, method):
    """Both pass streamed_exec=False: delta-rs uses the collected source as its
    source table instead of building its own copy (#68)."""
    seen = {}
    real = DeltaTable.merge

    def spy(self, *args, **kwargs):
        seen.update(kwargs)
        return real(self, *args, **kwargs)

    monkeypatch.setattr(DeltaTable, "merge", spy)
    df = pl.DataFrame({"id": [2], "value": ["B"]})
    if method == "merge":
        merge(table, df)
    else:
        DeltaFormat.delete_matched(table, df, ["id"], None)

    assert seen["streamed_exec"] is False


def test_update_and_insert(table):
    merge(table, pl.DataFrame({"id": [2, 3], "value": ["B", "c"]}))

    assert rows(table) == [(1, "a"), (2, "B"), (3, "c")]


def test_delete_matched(table):
    DeltaFormat.delete_matched(table, pl.DataFrame({"id": [2, 9]}), ["id"], None)

    assert rows(table) == [(1, "a")]


def test_many_batches_into_a_many_file_table(tmp_path):
    """50 daily batches of 20k rows folded one by one, then one batch corrected:
    every key once, with its latest value."""
    uri = str(tmp_path / "fact")
    batch = 20_000

    def day(d: int, value: str) -> pl.DataFrame:
        start = datetime(2026, 1, 1) + timedelta(days=d)
        return pl.DataFrame(
            {
                "file": [f"f{d:03d}"] * batch,
                "row": range(batch),
                "ts": pl.datetime_range(
                    start, start + timedelta(seconds=batch - 1), "1s", eager=True
                ),
                "value": [value] * batch,
            }
        )

    day(0, "v0").write_delta(uri)
    for d in range(1, 50):
        merge(uri, day(d, "v0"), keys=("file", "row"))
    merge(uri, day(10, "v1"), keys=("file", "row"))

    table = pl.read_delta(uri)
    assert table.height == 50 * batch
    assert table.select(pl.struct("file", "row").is_unique().all()).item()
    assert table.filter(pl.col("file") == "f010")["value"].unique().to_list() == ["v1"]
    assert table.filter(pl.col("file") != "f010")["value"].unique().to_list() == ["v0"]


def test_partitioned_table(tmp_path):
    uri = str(tmp_path / "p")
    pl.DataFrame({"id": [1, 2], "day": ["d1", "d1"]}).write_delta(
        uri, delta_write_options={"partition_by": ["day"]}
    )
    merge(uri, pl.DataFrame({"id": [2, 3], "day": ["d1", "d2"]}))

    assert DeltaTable(uri).metadata().partition_columns == ["day"]
    assert rows(uri) == [(1, "d1"), (2, "d1"), (3, "d2")]


def test_null_keys_are_inserted(table):
    """A null key never equals a table key, so each null-key row is inserted."""
    nulls = pl.DataFrame(
        {"id": [None], "value": ["n"]}, schema_overrides={"id": pl.Int64}
    )
    write_deltalake(table, nulls.to_arrow(), mode="append")
    merge(
        table,
        pl.DataFrame(
            {"id": [None, 5], "value": ["m", "e"]}, schema_overrides={"id": pl.Int64}
        ),
    )

    assert pl.read_delta(table)["id"].null_count() == 2
    assert pl.read_delta(table).height == 5


def test_incremental_predicates_limit_the_match(table):
    merge(
        table,
        pl.DataFrame({"id": [1, 2], "value": ["A", "B"]}),
        predicates=["DBT_INTERNAL_DEST.id > 1"],
    )

    # id 1 is outside the predicate, so it does not match and is inserted again.
    assert rows(table) == [(1, "A"), (1, "a"), (2, "B")]


def test_schema_evolution(table):
    merge(
        table, pl.DataFrame({"id": [3], "value": ["c"], "extra": [True]}), evolve=True
    )

    assert pl.read_delta(table).columns == ["id", "value", "extra"]


# ---- concurrency ------------------------------------------------------------------


def run_concurrently(n: int, work) -> list[BaseException]:
    """Run work(i) on n threads released at once; the errors they raised."""
    barrier = threading.Barrier(n)
    errors: list[BaseException] = []

    def target(i: int) -> None:
        barrier.wait()
        try:
            work(i)
        except BaseException as e:  # noqa: BLE001 - collected for the assertions
            errors.append(e)

    threads = [threading.Thread(target=target, args=(i,)) for i in range(n)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    return errors


@pytest.mark.parametrize("attempt", range(5))
def test_the_same_batch_merged_concurrently_is_written_once(table, attempt):
    """Eight runs of one model merge the same new batch at once. delta-rs' conflict
    checker fails the losers; whatever lands, no key is written twice."""
    batch = pl.DataFrame({"id": range(100, 1100), "value": ["n"] * 1000})

    errors = run_concurrently(8, lambda _: merge(table, batch))

    assert len(errors) < 8
    ids = pl.read_delta(table)["id"]
    assert ids.is_unique().all()
    assert ids.len() == 1002


def test_disjoint_batches_merged_concurrently_all_land(table):
    """Eight models merge different batches at once, each retrying a conflict as a
    rerun would: every batch lands, each key once."""

    def work(i: int) -> None:
        start = 1000 * (i + 1)
        df = pl.DataFrame({"id": range(start, start + 500), "value": [f"b{i}"] * 500})
        for _ in range(10):
            try:
                merge(table, df)
                return
            except Exception:  # noqa: BLE001 - a commit conflict, retried
                continue
        raise AssertionError(f"batch {i} never landed")

    assert run_concurrently(8, work) == []
    ids = pl.read_delta(table)["id"]
    assert ids.is_unique().all()
    assert ids.len() == 2 + 8 * 500
