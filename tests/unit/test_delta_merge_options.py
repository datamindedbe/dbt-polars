"""DeltaFormat.merge / delete_matched: the model's write_options reach delta-rs' merge.

Without `max_spill_size` delta-rs' merge has no memory pool and does not spill, so a
large batch can take the process past its memory (#68)."""

import functools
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
