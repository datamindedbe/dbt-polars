"""DeltaFormat.merge / delete_matched: the model's write_options reach delta-rs' merge.

Without `max_spill_size` delta-rs' merge has no memory pool and does not spill, so a
large batch can take the process past its memory (#68)."""

import functools
from datetime import date
from pathlib import Path

import polars as pl
import pytest
from deltalake import DeltaTable, write_deltalake

from dbt.adapters.polars.catalogs.formats.delta import DeltaFormat

SPILL = {"write_options": {"max_spill_size": 2**30, "max_temp_directory_size": 2**34}}


@pytest.fixture
def table(tmp_path: Path) -> str:
    uri = str(tmp_path / "t")
    write_deltalake(uri, pl.DataFrame({"id": [1, 2], "value": ["a", "b"]}).to_arrow())
    return uri


@pytest.fixture
def merge_kwargs(monkeypatch) -> dict:
    """The keyword arguments DeltaTable.merge is called with."""
    seen: dict = {}
    real = DeltaTable.merge

    @functools.wraps(real)  # keeps the signature get_write_options reads
    def spy(self, *args, **kwargs):
        seen.update(kwargs)
        return real(self, *args, **kwargs)

    monkeypatch.setattr(DeltaTable, "merge", spy)
    return seen


@pytest.mark.parametrize("method", ["merge", "delete_matched"])
def test_write_options_reach_delta_rs_merge(table, merge_kwargs, method):
    df = pl.DataFrame({"id": [2], "value": ["B"]})
    if method == "merge":
        DeltaFormat.merge(table, df, ["id"], None, None, False, model_config=SPILL)
    else:
        DeltaFormat.delete_matched(table, df, ["id"], None, model_config=SPILL)

    assert merge_kwargs["max_spill_size"] == 2**30
    assert merge_kwargs["max_temp_directory_size"] == 2**34


@pytest.mark.parametrize("method", ["merge", "delete_matched"])
def test_no_write_options_leaves_delta_rs_defaults(table, merge_kwargs, method):
    df = pl.DataFrame({"id": [2], "value": ["B"]})
    if method == "merge":
        DeltaFormat.merge(table, df, ["id"], None, None, False)
    else:
        DeltaFormat.delete_matched(table, df, ["id"], None)

    assert "max_spill_size" not in merge_kwargs
    assert merge_kwargs["streamed_exec"] is False


@pytest.mark.parametrize("method", ["merge", "delete_matched"])
def test_write_options_override_streamed_exec(table, merge_kwargs, method):
    config = {"write_options": {"streamed_exec": True}}
    df = pl.DataFrame({"id": [2], "value": ["B"]})
    if method == "merge":
        DeltaFormat.merge(table, df, ["id"], None, None, False, model_config=config)
    else:
        DeltaFormat.delete_matched(table, df, ["id"], None, model_config=config)

    assert merge_kwargs["streamed_exec"] is True


def test_write_options_do_not_override_the_adapters_merge_arguments(
    table, merge_kwargs
):
    config = {
        "write_options": {
            "merge_schema": True,
            "source_alias": "x",
            "partition_by": ["value"],  # a write option delta-rs' merge does not take
        }
    }
    DeltaFormat.merge(
        table,
        pl.DataFrame({"id": [2], "value": ["B"]}),
        ["id"],
        None,
        None,
        False,
        model_config=config,
    )

    assert merge_kwargs["merge_schema"] is False
    assert merge_kwargs["source_alias"] == "DBT_INTERNAL_SOURCE"
    assert "partition_by" not in merge_kwargs


def test_a_merge_under_a_small_spill_limit_gives_the_merged_table(tmp_path):
    """A 200k-row batch, half matching, into a 1M-row table with a 256 MB pool:
    delta-rs works within it and the table is the merge's."""
    uri = str(tmp_path / "big")
    n = 1_000_000
    pl.DataFrame({"id": range(n), "value": ["old"] * n}).write_delta(uri)
    batch = pl.DataFrame(
        {"id": range(n - 100_000, n + 100_000), "value": ["new"] * 200_000}
    )
    # delta-rs splits the pool over its partitions, one per CPU core.
    config = {"write_options": {"max_spill_size": 256 * 2**20}}

    DeltaFormat.merge(uri, batch, ["id"], None, None, False, model_config=config)

    merged = pl.read_delta(uri)
    assert merged.height == n + 100_000
    assert merged["id"].is_unique().all()
    assert merged.filter(pl.col("value") == "new").height == 200_000


def test_delete_matched_under_a_small_spill_limit(tmp_path):
    uri = str(tmp_path / "big")
    n = 1_000_000
    pl.DataFrame({"id": range(n), "value": ["old"] * n}).write_delta(uri)
    config = {"write_options": {"max_spill_size": 256 * 2**20}}

    DeltaFormat.delete_matched(
        uri, pl.DataFrame({"id": range(0, n, 2)}), ["id"], None, model_config=config
    )

    assert pl.read_delta(uri).height == n // 2


def days(*day_numbers: int) -> pl.DataFrame:
    return pl.concat(
        pl.DataFrame({"day": [day] * 100, "id": range(100), "value": [1.0] * 100})
        for day in day_numbers
    )


@pytest.mark.parametrize("method", ["merge", "delete_matched"])
def test_keys_with_a_gap_skip_the_files_without_them(tmp_path, method):
    """New rows of a new day, an existing day and backlog days: their min/max range
    covers every target file, the key filters let delta-rs read only the file of
    the existing day (#76). The other files are deleted from disk, so reading any
    of them fails the merge; delta-rs' scan metrics don't show this reliably."""
    uri = tmp_path / "days"
    for day in range(20):
        days(day).write_delta(uri, mode="append")
    actions = pl.DataFrame(DeltaTable(uri).get_add_actions(flatten=True))
    for path in actions.filter(pl.col("min.day") != 5)["path"]:
        (uri / path).unlink()
    batch = days(100, 5, -4, -3, -2, -1)

    if method == "merge":
        DeltaFormat.merge(uri, batch, ["day", "id"], None, None, False)
        expected = {"num_target_rows_updated": 100, "num_target_rows_inserted": 500}
    else:
        DeltaFormat.delete_matched(uri, batch, ["day", "id"], None)
        expected = {"num_target_rows_deleted": 100}

    # history() returns a list before deltalake 1.7.0 and a generator from it
    metrics = next(iter(DeltaTable(uri).history(1)))["operationMetrics"]
    assert {key: metrics[key] for key in expected} == expected


def test_key_filters_per_column_of_a_composite_key():
    batch = pl.DataFrame({"day": [1] * 500 + [2] * 500, "id": range(1000)})

    assert DeltaFormat.key_filters(batch, ["day", "id"]) == [
        "DBT_INTERNAL_DEST.day IN (1, 2)"
    ]


def test_key_filters_leave_out_nulls_floats_and_empty_columns():
    batch = pl.DataFrame(
        {"id": [1, None, 3], "score": [1.0, 2.0, 3.0], "missing": [None, None, None]},
        schema_overrides={"missing": pl.Int64},
    )

    assert DeltaFormat.key_filters(batch, ["id", "score", "missing"]) == [
        "DBT_INTERNAL_DEST.id IN (1, 3)"
    ]


def test_key_filters_stop_at_the_value_limit():
    assert DeltaFormat.key_filters(pl.DataFrame({"id": range(100)}), ["id"])
    assert not DeltaFormat.key_filters(pl.DataFrame({"id": range(101)}), ["id"])


def test_merge_on_string_and_date_keys(tmp_path):
    uri = str(tmp_path / "t")
    existing = pl.DataFrame(
        {
            "name": ["O'Brien", "Smith"],
            "day": [date(2026, 1, 1), date(2026, 1, 2)],
            "value": ["old", "old"],
        }
    )
    existing.write_delta(uri)
    batch = pl.DataFrame(
        {
            "name": ["O'Brien", "Jones"],
            "day": [date(2026, 1, 1), date(2026, 1, 3)],
            "value": ["new", "new"],
        }
    )

    DeltaFormat.merge(uri, batch, ["name", "day"], None, None, False)

    assert sorted(pl.read_delta(uri).rows()) == [
        ("Jones", date(2026, 1, 3), "new"),
        ("O'Brien", date(2026, 1, 1), "new"),
        ("Smith", date(2026, 1, 2), "old"),
    ]


@pytest.mark.parametrize("streamed_exec", [False, True])
def test_lazy_new_rows_are_only_streamed_with_streamed_exec(
    table, monkeypatch, streamed_exec
):
    sink_calls = []
    real = pl.LazyFrame.sink_delta

    def spy(self, *args, **kwargs):
        sink_calls.append(kwargs)
        return real(self, *args, **kwargs)

    monkeypatch.setattr(pl.LazyFrame, "sink_delta", spy)
    config = {"write_options": {"streamed_exec": streamed_exec}}

    DeltaFormat.merge(
        table,
        pl.LazyFrame({"id": [2, 3], "value": ["B", "C"]}),
        ["id"],
        None,
        None,
        False,
        model_config=config,
    )

    assert len(sink_calls) == int(streamed_exec)
    assert sorted(pl.read_delta(table).rows()) == [(1, "a"), (2, "B"), (3, "C")]
