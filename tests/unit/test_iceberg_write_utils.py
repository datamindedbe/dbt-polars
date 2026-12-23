import itertools
from datetime import datetime
from types import SimpleNamespace

import polars as pl
import pytest

from dbt.adapters.polars.catalogs.iceberg_write_utils import (
    _append_in_single_snapshot,
    _delete_current_data_files,
    _iter_arrow_batches,
    _replace_in_single_snapshot,
    _sync_partition_spec,
    _sync_schema,
    delete_rows_by_keys,
    key_prune_filter,
    overwrite_keys_and_append,
    overwrite_window_and_append,
)

# ---------------------------------------------------------------------------
# Fixture: a real pyiceberg table backed by SQLite + local filesystem.
# Tests that use this fixture are skipped when pyiceberg is not installed.
# ---------------------------------------------------------------------------


@pytest.fixture
def iceberg_table(tmp_path):
    pyiceberg = pytest.importorskip("pyiceberg")  # noqa: F841
    import pyarrow as pa
    from pyiceberg.catalog import load_catalog

    catalog = load_catalog(
        "test",
        **{
            "type": "sql",
            "uri": f"sqlite:///{tmp_path}/test.db",
            "warehouse": f"file://{tmp_path}/warehouse",
        },
    )
    catalog.create_namespace(("ns",))
    schema = pa.schema([pa.field("id", pa.int64()), pa.field("val", pa.string())])
    return catalog.create_table("ns.t", schema=schema)


@pytest.fixture
def scd_table(tmp_path):
    """Table with a dbt_scd_id column, pre-loaded with three rows."""
    pytest.importorskip("pyiceberg")
    import pyarrow as pa
    from pyiceberg.catalog import load_catalog

    catalog = load_catalog(
        "test",
        **{
            "type": "sql",
            "uri": f"sqlite:///{tmp_path}/scd.db",
            "warehouse": f"file://{tmp_path}/warehouse",
        },
    )
    catalog.create_namespace(("ns",))
    schema = pa.schema(
        [pa.field("dbt_scd_id", pa.string()), pa.field("val", pa.string())]
    )
    tbl = catalog.create_table("ns.scd", schema=schema)
    tbl.append(
        pa.table({"dbt_scd_id": ["id-1", "id-2", "id-3"], "val": ["a", "b", "c"]})
    )
    return tbl


# ---------------------------------------------------------------------------
# _iter_arrow_batches — pure Polars, no pyiceberg required
# ---------------------------------------------------------------------------


def test_dataframe_yields_single_batch():
    df = pl.DataFrame({"x": [1, 2, 3]})
    batches = list(_iter_arrow_batches(df, {}))
    assert len(batches) == 1
    assert batches[0].num_rows == 3


def test_empty_dataframe_yields_one_empty_batch():
    df = pl.DataFrame({"x": pl.Series([], dtype=pl.Int64)})
    batches = list(_iter_arrow_batches(df, {}))
    assert len(batches) == 1
    assert batches[0].num_rows == 0


def test_lazyframe_default_mode_streams_in_batches():
    # With a small batch_size, a LazyFrame is yielded as multiple Arrow batches
    # instead of one large block — keeps peak memory bounded for large datasets.
    lf = pl.LazyFrame({"x": list(range(10))})
    config = {"write_options": {"batch_size": 3}}
    batches = list(_iter_arrow_batches(lf, config))
    assert len(batches) > 1
    assert sum(b.num_rows for b in batches) == 10


def test_lazyframe_eager_mode_yields_one_batch():
    # write_mode="eager" collects everything first, so there is always
    # exactly one batch regardless of data size or batch_size setting.
    lf = pl.LazyFrame({"x": list(range(10))})
    config = {"write_mode": "eager", "write_options": {"batch_size": 3}}
    batches = list(_iter_arrow_batches(lf, config))
    assert len(batches) == 1
    assert batches[0].num_rows == 10


# ---------------------------------------------------------------------------
# _append_in_single_snapshot
# ---------------------------------------------------------------------------


def test_append_writes_rows_to_empty_table(iceberg_table):
    data = pl.DataFrame({"id": [1, 2], "val": ["a", "b"]})
    with iceberg_table.transaction() as txn:
        _append_in_single_snapshot(txn, iceberg_table.io, data, {})

    result = iceberg_table.scan().to_arrow()
    assert result.num_rows == 2


def test_append_does_not_remove_existing_rows(iceberg_table):
    # Each call appends; the table accumulates rows from all calls.
    first = pl.DataFrame({"id": [1], "val": ["a"]})
    second = pl.DataFrame({"id": [2], "val": ["b"]})

    with iceberg_table.transaction() as txn:
        _append_in_single_snapshot(txn, iceberg_table.io, first, {})
    with iceberg_table.transaction() as txn:
        _append_in_single_snapshot(txn, iceberg_table.io, second, {})

    result = iceberg_table.scan().to_arrow()
    assert result.num_rows == 2


# ---------------------------------------------------------------------------
# _replace_in_single_snapshot
# ---------------------------------------------------------------------------


def test_replace_overwrites_existing_rows(iceberg_table):
    # After a replace the table contains only the new rows, not old + new.
    original = pl.DataFrame({"id": [1, 2, 3], "val": ["a", "b", "c"]})
    with iceberg_table.transaction() as txn:
        _append_in_single_snapshot(txn, iceberg_table.io, original, {})

    replacement = pl.DataFrame({"id": [99], "val": ["z"]})
    with iceberg_table.transaction() as txn:
        _replace_in_single_snapshot(txn, iceberg_table.io, replacement, {})

    result = pl.from_arrow(iceberg_table.scan().to_arrow())
    assert result["id"].to_list() == [99]


def test_replace_only_deletes_data_files():
    """pyiceberg can't write delete files, so the manifests are stubs."""
    manifest = pytest.importorskip("pyiceberg.manifest")

    def stub_manifest(content, file):
        entries = [SimpleNamespace(data_file=file)]
        return SimpleNamespace(
            content=content, fetch_manifest_entry=lambda io, discard_deleted: entries
        )

    snapshot = SimpleNamespace(
        manifests=lambda io: [
            stub_manifest(manifest.ManifestContent.DATA, "data.parquet"),
            stub_manifest(manifest.ManifestContent.DELETES, "deletes.parquet"),
        ]
    )
    transaction = SimpleNamespace(
        table_metadata=SimpleNamespace(current_snapshot=lambda: snapshot)
    )
    deleted: list[str] = []
    writer = SimpleNamespace(delete_data_file=deleted.append)

    _delete_current_data_files(writer, transaction, io=None)

    assert deleted == ["data.parquet"]


def test_replace_on_empty_table_writes_rows(iceberg_table):
    data = pl.DataFrame({"id": [7], "val": ["x"]})
    with iceberg_table.transaction() as txn:
        _replace_in_single_snapshot(txn, iceberg_table.io, data, {})

    result = iceberg_table.scan().to_arrow()
    assert result.num_rows == 1


# ---------------------------------------------------------------------------
# overwrite_keys_and_append
# ---------------------------------------------------------------------------


def scd_ids(*ids: str) -> pl.DataFrame:
    return pl.DataFrame({"dbt_scd_id": pl.Series(ids, dtype=pl.String)})


def test_matched_rows_are_removed_and_new_rows_inserted(scd_table):
    # Closing row "id-2": remove its old version, write a new version alongside
    # any brand-new rows.  "id-1" and "id-3" are untouched.
    new_rows = pl.DataFrame(
        {"dbt_scd_id": ["id-2", "id-4"], "val": ["b_closed", "d_new"]}
    )
    with scd_table.transaction() as txn:
        overwrite_keys_and_append(
            scd_table, txn, scd_table.io, ["dbt_scd_id"], scd_ids("id-2"), new_rows
        )

    result = pl.from_arrow(scd_table.scan().to_arrow()).sort("dbt_scd_id")
    assert result["dbt_scd_id"].to_list() == ["id-1", "id-2", "id-3", "id-4"]
    assert result.filter(pl.col("dbt_scd_id") == "id-2")["val"].to_list() == [
        "b_closed"
    ]


def test_unmatched_rows_are_preserved(scd_table):
    # Rows not in scd_ids must survive unchanged.
    new_rows = pl.DataFrame({"dbt_scd_id": ["id-1_closed"], "val": ["a_closed"]})
    with scd_table.transaction() as txn:
        overwrite_keys_and_append(
            scd_table, txn, scd_table.io, ["dbt_scd_id"], scd_ids("id-1"), new_rows
        )

    result = pl.from_arrow(scd_table.scan().to_arrow())
    surviving_ids = set(result["dbt_scd_id"].to_list())
    assert "id-2" in surviving_ids
    assert "id-3" in surviving_ids
    assert "id-1" not in surviving_ids


def test_empty_scd_ids_only_appends(scd_table):
    # With no rows to overwrite the function only appends — existing rows are kept.
    new_rows = pl.DataFrame({"dbt_scd_id": ["id-99"], "val": ["new"]})
    with scd_table.transaction() as txn:
        overwrite_keys_and_append(
            scd_table, txn, scd_table.io, ["dbt_scd_id"], scd_ids(), new_rows
        )

    result = scd_table.scan().to_arrow()
    assert result.num_rows == 4  # 3 original + 1 new


@pytest.fixture
def composite_table(tmp_path):
    """Table keyed on (k1, k2), with k1 stored as int32, pre-loaded in one file."""
    pytest.importorskip("pyiceberg")
    import pyarrow as pa
    from pyiceberg.catalog import load_catalog

    catalog = load_catalog(
        "test",
        **{
            "type": "sql",
            "uri": f"sqlite:///{tmp_path}/composite.db",
            "warehouse": f"file://{tmp_path}/warehouse",
        },
    )
    catalog.create_namespace(("ns",))
    schema = pa.schema(
        [
            pa.field("k1", pa.int32()),
            pa.field("k2", pa.string()),
            pa.field("val", pa.string()),
        ]
    )
    tbl = catalog.create_table("ns.composite", schema=schema)
    tbl.append(
        pa.table(
            {
                "k1": pa.array([1, 1, 2, 2, None], pa.int32()),
                "k2": ["a", "b", "a", "b", "a"],
                "val": ["1a", "1b", "2a", "2b", "null_a"],
            },
            schema=schema,
        )
    )
    return tbl


def remaining_vals(tbl) -> list[str]:
    return sorted(pl.from_arrow(tbl.scan().to_arrow())["val"].to_list())


def test_composite_key_deletes_exact_tuples_not_cartesian_product(composite_table):
    keys = pl.DataFrame({"k1": [1, 2], "k2": ["a", "b"]})
    with composite_table.transaction() as txn:
        overwrite_keys_and_append(
            composite_table, txn, composite_table.io, ["k1", "k2"], keys, keys.clear()
        )

    assert remaining_vals(composite_table) == ["1b", "2a", "null_a"]


@pytest.mark.parametrize("return_all_columns", [False, True])
def test_deleted_rows_hold_only_the_keys_unless_asked(
    composite_table, return_all_columns
):
    # Deleted rows stay in memory until every file is rewritten
    keys = pl.DataFrame({"k1": [1, 2], "k2": ["a", "b"]})
    with composite_table.transaction() as txn:
        with txn.update_snapshot().overwrite() as snapshot_writer:
            deleted = delete_rows_by_keys(
                composite_table,
                txn,
                snapshot_writer,
                composite_table.io,
                ["k2", "k1"],
                keys,
                itertools.count(0),
                return_all_columns=return_all_columns,
            )

    if return_all_columns:
        assert deleted.sort("k1").rows() == [(1, "a", "1a"), (2, "b", "2b")]
    else:
        assert deleted.columns == ["k2", "k1"]
        assert deleted.sort("k1").rows() == [("a", 1), ("b", 2)]
    assert remaining_vals(composite_table) == ["1b", "2a", "null_a"]


def test_null_key_never_matches(composite_table):
    keys = pl.DataFrame({"k1": pl.Series([None], dtype=pl.Int64), "k2": ["a"]})
    with composite_table.transaction() as txn:
        overwrite_keys_and_append(
            composite_table, txn, composite_table.io, ["k1", "k2"], keys, keys.clear()
        )

    assert remaining_vals(composite_table) == ["1a", "1b", "2a", "2b", "null_a"]


def test_delete_and_append_commit_one_snapshot(composite_table):
    snapshots_before = len(composite_table.snapshots())
    keys = pl.DataFrame({"k1": [1], "k2": ["a"]})
    new_rows = pl.DataFrame(
        {"k1": pl.Series([1], dtype=pl.Int32), "k2": ["a"], "val": ["1a_new"]}
    )
    with composite_table.transaction() as txn:
        overwrite_keys_and_append(
            composite_table, txn, composite_table.io, ["k1", "k2"], keys, new_rows
        )

    assert len(composite_table.snapshots()) == snapshots_before + 1
    assert remaining_vals(composite_table) == ["1a_new", "1b", "2a", "2b", "null_a"]


def test_files_without_matching_keys_are_not_rewritten(composite_table):
    import pyarrow as pa

    composite_table.append(
        pa.table(
            {
                "k1": pa.array([3], pa.int32()),
                "k2": ["a"],
                "val": ["3a"],
            },
            schema=composite_table.schema().as_arrow(),
        )
    )
    files_before = {task.file.file_path for task in composite_table.scan().plan_files()}

    # (1, "z") passes the In() pruning of the first file but matches no row in it.
    keys = pl.DataFrame({"k1": [1, 3], "k2": ["z", "a"]})
    with composite_table.transaction() as txn:
        overwrite_keys_and_append(
            composite_table, txn, composite_table.io, ["k1", "k2"], keys, keys.clear()
        )

    files_after = {task.file.file_path for task in composite_table.scan().plan_files()}
    assert len(files_before - files_after) == 1
    assert remaining_vals(composite_table) == ["1a", "1b", "2a", "2b", "null_a"]


def test_large_composite_key_batch_completes(composite_table):
    import time

    keys = pl.DataFrame({"k1": list(range(20_000)), "k2": ["a"] * 20_000})
    start = time.perf_counter()
    with composite_table.transaction() as txn:
        overwrite_keys_and_append(
            composite_table, txn, composite_table.io, ["k1", "k2"], keys, keys.clear()
        )

    assert time.perf_counter() - start < 10
    assert remaining_vals(composite_table) == ["1b", "2b", "null_a"]


# ---------------------------------------------------------------------------
# Rewriting a data file
# ---------------------------------------------------------------------------


def delete_ids(tbl, ids) -> None:
    keys = pl.DataFrame({"id": ids}, schema={"id": pl.Int64})
    no_rows = pl.DataFrame(tbl.schema().as_arrow().empty_table())
    with tbl.transaction() as txn:
        overwrite_keys_and_append(tbl, txn, tbl.io, ["id"], keys, no_rows)


def test_rewritten_file_keeps_the_other_rows_in_order(iceberg_table):
    # More rows than pyiceberg reads in one batch
    ids = range(300_000)
    iceberg_table.append(
        pl.DataFrame({"id": ids, "val": [str(i) for i in ids]}).to_arrow()
    )
    delete_ids(iceberg_table, ids[::7])

    kept = [i for i in ids if i % 7]
    result = pl.DataFrame(iceberg_table.scan().to_arrow())
    assert result["id"].to_list() == kept
    assert result["val"].to_list() == [str(i) for i in kept]
    [task] = iceberg_table.scan().plan_files()
    assert task.file.record_count == len(kept)


def test_file_is_not_read_as_a_whole(iceberg_table, monkeypatch):
    from pyiceberg.io.pyarrow import ArrowScan

    to_table, columns_read = ArrowScan.to_table, []

    def spy(scan, tasks):
        columns_read.append(scan._projected_schema.column_names)
        return to_table(scan, tasks)

    iceberg_table.append(pl.DataFrame({"id": [1, 2], "val": ["a", "b"]}).to_arrow())
    with monkeypatch.context() as patch:
        patch.setattr(ArrowScan, "to_table", spy)
        delete_ids(iceberg_table, [1])

    assert columns_read == [["id"]]


def test_failed_read_leaves_the_table_unchanged(iceberg_table, monkeypatch):
    from pyiceberg.io.pyarrow import ArrowScan

    read_batches = ArrowScan._record_batches_from_scan_tasks_and_deletes

    def fail_after_one_batch(scan, *args):
        batches = read_batches(scan, *args)
        yield next(batches)
        if "val" in scan._projected_schema.column_names:
            raise OSError("connection lost")
        yield from batches

    ids = range(300_000)
    iceberg_table.append(pl.DataFrame({"id": ids, "val": ["a"] * 300_000}).to_arrow())
    with monkeypatch.context() as patch:
        patch.setattr(
            ArrowScan,
            "_record_batches_from_scan_tasks_and_deletes",
            fail_after_one_batch,
        )
        with pytest.raises(Exception, match="connection lost"):
            delete_ids(iceberg_table, [1])

    assert iceberg_table.refresh().scan().count() == 300_000


def test_file_without_rows_left_is_not_rewritten(iceberg_table):
    iceberg_table.append(pl.DataFrame({"id": [1, 2], "val": ["a", "b"]}).to_arrow())
    delete_ids(iceberg_table, [1, 2])

    assert list(iceberg_table.scan().plan_files()) == []


@pytest.mark.parametrize(
    "partition_by",
    [
        ["val"],
        [{"column": "id", "transform": "bucket[2]"}],
        [{"column": "val", "transform": "truncate[1]"}],
    ],
)
def test_rewritten_file_stays_in_its_partition(iceberg_table, partition_by):
    pytest.importorskip("pyiceberg_core")
    with iceberg_table.transaction() as txn:
        _sync_partition_spec(txn, partition_by)
    # 1 and 5 share a bucket
    rows = pl.DataFrame({"id": [1, 5, 2], "val": ["a/b c%", "a/b c%", None]})
    iceberg_table.append(rows.to_arrow())

    def partitions() -> set[tuple[str, str]]:
        files = [task.file for task in iceberg_table.scan().plan_files()]
        return {(str(f.partition), f.file_path.rsplit("/", 1)[0]) for f in files}

    before = partitions()
    delete_ids(iceberg_table, [1])

    assert partitions() == before
    result = iceberg_table.scan(row_filter="val = 'a/b c%'").to_arrow()
    assert result["id"].to_pylist() == [5]


def test_rewrite_follows_a_changed_partition_spec(iceberg_table):
    rows = {"id": [1, 2, 3], "val": ["a", "b", "c"]}
    iceberg_table.append(pl.DataFrame(rows).to_arrow())
    with iceberg_table.transaction() as txn:
        _sync_partition_spec(txn, ["val"])
    delete_ids(iceberg_table, [1])

    files = [task.file for task in iceberg_table.scan().plan_files()]
    assert sorted(file.partition[0] for file in files) == ["b", "c"]
    assert remaining_vals(iceberg_table) == ["b", "c"]


def test_rewrite_applies_schema_changes(iceberg_table):
    from pyiceberg.types import LongType

    iceberg_table.append(pl.DataFrame({"id": [1, 2], "val": ["a", "b"]}).to_arrow())
    with iceberg_table.update_schema() as update:
        update.rename_column("val", "renamed")
        update.add_column("added", LongType())
    delete_ids(iceberg_table, [1])

    result = iceberg_table.scan().to_arrow().to_pylist()
    assert result == [{"id": 2, "renamed": "b", "added": None}]


def test_rewrite_reads_dictionary_columns(iceberg_table, tmp_path):
    rows = pl.DataFrame({"id": [1, 2, 3], "val": ["a", "b", "a"]})
    path = str(tmp_path / "dictionary.parquet")
    rows.cast({"val": pl.Categorical}).write_parquet(path)
    iceberg_table.add_files([path])
    delete_ids(iceberg_table, [1])

    assert remaining_vals(iceberg_table) == ["a", "b"]


def test_rewrite_follows_the_table_properties(iceberg_table, tmp_path):
    import pyarrow.parquet as pq

    with iceberg_table.transaction() as txn:
        txn.set_properties(
            {
                "write.parquet.compression-codec": "gzip",
                "write.parquet.row-group-limit": "1000",
                "write.data.path": f"file://{tmp_path}/elsewhere",
            }
        )
    ids = range(5000)
    iceberg_table.append(pl.DataFrame({"id": ids, "val": ["a"] * 5000}).to_arrow())
    delete_ids(iceberg_table, [0])

    [task] = iceberg_table.scan().plan_files()
    assert task.file.file_path.startswith(f"file://{tmp_path}/elsewhere/")
    footer = pq.read_metadata(task.file.file_path.removeprefix("file://"))
    assert footer.num_row_groups > 1
    assert footer.row_group(0).column(0).compression == "GZIP"
    # Later merges skip files with these
    assert task.file.lower_bounds[1] == (1).to_bytes(8, "little")
    assert task.file.upper_bounds[1] == (4999).to_bytes(8, "little")


# ---------------------------------------------------------------------------
# overwrite_window_and_append
# ---------------------------------------------------------------------------


@pytest.fixture
def events_table(tmp_path):
    """Table with a timestamp event_time, one data file per day plus a NULL one."""
    pytest.importorskip("pyiceberg")
    import pyarrow as pa
    from pyiceberg.catalog import load_catalog

    catalog = load_catalog(
        "test",
        **{
            "type": "sql",
            "uri": f"sqlite:///{tmp_path}/events.db",
            "warehouse": f"file://{tmp_path}/warehouse",
        },
    )
    catalog.create_namespace(("ns",))
    schema = pa.schema(
        [pa.field("event_time", pa.timestamp("us")), pa.field("val", pa.string())]
    )
    tbl = catalog.create_table("ns.events", schema=schema)
    for event_time, val in [
        (datetime(2020, 1, 1, 10), "day1"),
        (datetime(2020, 1, 2, 10), "day2"),
        (datetime(2020, 1, 3, 10), "day3"),
        (None, "null"),
    ]:
        tbl.append(pa.table({"event_time": [event_time], "val": [val]}, schema=schema))
    return tbl


def replace_day_two(tbl, new_vals: list[str]) -> None:
    new_rows = pl.DataFrame(
        {
            "event_time": [datetime(2020, 1, 2, 12)] * len(new_vals),
            "val": new_vals,
        },
        schema={"event_time": pl.Datetime("us"), "val": pl.String},
    )
    with tbl.transaction() as txn:
        overwrite_window_and_append(
            tbl,
            txn,
            tbl.io,
            "event_time",
            datetime(2020, 1, 2),
            datetime(2020, 1, 3),
            new_rows,
            {},
        )


def test_window_rows_are_replaced(events_table):
    replace_day_two(events_table, ["day2_new"])
    assert remaining_vals(events_table) == ["day1", "day2_new", "day3", "null"]


def test_empty_batch_deletes_the_window(events_table):
    replace_day_two(events_table, [])
    assert remaining_vals(events_table) == ["day1", "day3", "null"]


def test_window_replace_commits_one_snapshot(events_table):
    snapshots_before = len(events_table.snapshots())
    replace_day_two(events_table, ["day2_new"])
    assert len(events_table.snapshots()) == snapshots_before + 1


def test_files_outside_the_window_are_not_rewritten(events_table):
    files_before = {task.file.file_path for task in events_table.scan().plan_files()}
    replace_day_two(events_table, ["day2_new"])
    files_after = {task.file.file_path for task in events_table.scan().plan_files()}
    assert len(files_before - files_after) == 1


# ---------------------------------------------------------------------------
# key_prune_filter
# ---------------------------------------------------------------------------


def test_prune_filter_is_one_in_per_key_over_distinct_values():
    pytest.importorskip("pyiceberg")
    from pyiceberg.expressions import And, In

    keys = pl.DataFrame({"k1": [1, 2, 2, 3], "k2": ["a", "a", "b", None]})
    result = key_prune_filter(["k1", "k2"], keys)

    assert isinstance(result, And)
    assert isinstance(result.left, In) and isinstance(result.right, In)
    assert {lit.value for lit in result.left.literals} == {1, 2, 3}
    assert {lit.value for lit in result.right.literals} == {"a", "b"}


def test_prune_filter_all_null_key_matches_nothing():
    pytest.importorskip("pyiceberg")
    from pyiceberg.expressions import AlwaysFalse

    keys = pl.DataFrame({"k1": pl.Series([None, None], dtype=pl.Int64)})
    assert key_prune_filter(["k1"], keys) == AlwaysFalse()


def test_prune_filter_skips_float_keys():
    pytest.importorskip("pyiceberg")
    from pyiceberg.expressions import AlwaysTrue

    keys = pl.DataFrame({"k1": [1.0, float("nan")]})
    assert key_prune_filter(["k1"], keys) == AlwaysTrue()


def test_prune_filter_uses_range_above_in_predicate_limit():
    pytest.importorskip("pyiceberg")
    from pyiceberg.expressions import And, GreaterThanOrEqual, LessThanOrEqual

    keys = pl.DataFrame({"k1": list(range(10, 1010))})
    result = key_prune_filter(["k1"], keys)

    assert result == And(GreaterThanOrEqual("k1", 10), LessThanOrEqual("k1", 1009))


def test_prune_filter_skips_enum_keys_above_in_predicate_limit():
    # Enum min/max follow category order, not the lexical order Iceberg uses.
    pytest.importorskip("pyiceberg")
    from pyiceberg.expressions import AlwaysTrue

    categories = [f"v{i:04d}" for i in range(1000)][::-1]
    keys = pl.DataFrame({"k1": pl.Series(categories, dtype=pl.Enum(categories))})
    assert key_prune_filter(["k1"], keys) == AlwaysTrue()


@pytest.mark.parametrize(
    "ids, expected_files",
    [
        # Few values: In() prunes the file in the gap between them.
        ([5, 2500], {0, 2}),
        # Above IN_PREDICATE_LIMIT: the range still prunes on file min/max stats.
        (list(range(1000, 1500)), {1}),
    ],
)
def test_prune_filter_skips_files_outside_the_batch_keys(
    iceberg_table, ids, expected_files
):
    def data_file_paths() -> set[str]:
        return {task.file.file_path for task in iceberg_table.scan().plan_files()}

    file_index_by_path = {}
    for file_index in range(3):
        file_ids = list(range(file_index * 1000, (file_index + 1) * 1000))
        data = pl.DataFrame({"id": file_ids, "val": [str(file_index)] * 1000})
        paths_before = data_file_paths()
        with iceberg_table.transaction() as txn:
            _append_in_single_snapshot(txn, iceberg_table.io, data, {})
        for path in data_file_paths() - paths_before:
            file_index_by_path[path] = file_index

    keys = pl.DataFrame({"id": ids})
    tasks = iceberg_table.scan(row_filter=key_prune_filter(["id"], keys)).plan_files()

    assert {file_index_by_path[task.file.file_path] for task in tasks} == expected_files


# ---------------------------------------------------------------------------
# _sync_schema
# ---------------------------------------------------------------------------


def test_new_column_is_added(iceberg_table):
    import pyarrow as pa

    new_schema = pa.schema(
        [
            pa.field("id", pa.int64()),
            pa.field("val", pa.string()),
            pa.field("extra", pa.int32()),
        ]
    )
    with iceberg_table.transaction() as txn:
        _sync_schema(txn, iceberg_table.schema(), new_schema)

    field_names = [f.name for f in iceberg_table.schema().fields]
    assert "extra" in field_names


def test_removed_column_is_dropped(iceberg_table):
    import pyarrow as pa

    schema_without_val = pa.schema([pa.field("id", pa.int64())])
    with iceberg_table.transaction() as txn:
        _sync_schema(txn, iceberg_table.schema(), schema_without_val)

    field_names = [f.name for f in iceberg_table.schema().fields]
    assert "val" not in field_names
    assert "id" in field_names


def test_changed_column_type_is_readded(iceberg_table):
    import pyarrow as pa
    from pyiceberg.types import StringType

    old_schema = iceberg_table.schema()
    new_schema = pa.schema([pa.field("id", pa.string()), pa.field("val", pa.string())])
    with iceberg_table.transaction() as txn:
        _sync_schema(txn, old_schema, new_schema)

    schema = iceberg_table.schema()
    assert schema.find_field("id").field_type == StringType()
    assert schema.find_field("id").field_id != old_schema.find_field("id").field_id
    assert schema.find_field("val").field_id == old_schema.find_field("val").field_id


def test_promoted_column_type_keeps_field_id(iceberg_table):
    import pyarrow as pa
    from pyiceberg.types import LongType

    narrow = pa.schema([pa.field("id", pa.int64()), pa.field("n", pa.int32())])
    with iceberg_table.transaction() as txn:
        _sync_schema(txn, iceberg_table.schema(), narrow)
    old_schema = iceberg_table.schema()

    wide = pa.schema([pa.field("id", pa.int64()), pa.field("n", pa.int64())])
    with iceberg_table.transaction() as txn:
        _sync_schema(txn, old_schema, wide)

    schema = iceberg_table.schema()
    assert schema.find_field("n").field_type == LongType()
    assert schema.find_field("n").field_id == old_schema.find_field("n").field_id

    with iceberg_table.transaction() as txn:
        _sync_schema(txn, schema, narrow)

    assert iceberg_table.schema().find_field("n").field_type == LongType()
    assert (
        iceberg_table.schema().find_field("n").field_id
        == schema.find_field("n").field_id
    )


def test_changed_decimal_scale_is_readded(iceberg_table):
    import pyarrow as pa
    from pyiceberg.types import DecimalType

    narrow = pa.schema([pa.field("id", pa.int64()), pa.field("d", pa.decimal128(2, 1))])
    with iceberg_table.transaction() as txn:
        _sync_schema(txn, iceberg_table.schema(), narrow)
    old_schema = iceberg_table.schema()

    wide = pa.schema([pa.field("id", pa.int64()), pa.field("d", pa.decimal128(10, 2))])
    with iceberg_table.transaction() as txn:
        _sync_schema(txn, old_schema, wide)

    schema = iceberg_table.schema()
    assert schema.find_field("d").field_type == DecimalType(10, 2)
    assert schema.find_field("d").field_id != old_schema.find_field("d").field_id


def test_pyiceberg_decimal_scale_bug_still_present():
    pytest.importorskip("pyiceberg")
    from pyiceberg.exceptions import ResolveError
    from pyiceberg.schema import promote
    from pyiceberg.types import DecimalType

    try:
        promote(DecimalType(2, 1), DecimalType(10, 2))
    except ResolveError:
        pytest.fail(
            "pyiceberg now rejects decimal scale changes (apache/iceberg-python#3613). "
            "Remove the DecimalType check from is_type_promotion in "
            "dbt/adapters/polars/catalogs/iceberg_write_utils.py, and this test."
        )


# ---------------------------------------------------------------------------
# _sync_partition_spec
# ---------------------------------------------------------------------------


def test_new_partition_field_is_added(iceberg_table):
    with iceberg_table.transaction() as txn:
        _sync_partition_spec(txn, ["id"])

    spec_names = {f.name for f in iceberg_table.spec().fields}
    assert "id" in spec_names


def test_stale_partition_field_is_removed(iceberg_table):
    # First add a partition, then sync to a spec without it.
    with iceberg_table.transaction() as txn:
        _sync_partition_spec(txn, ["id"])
    with iceberg_table.transaction() as txn:
        _sync_partition_spec(txn, [])

    spec_names = {f.name for f in iceberg_table.spec().fields}
    assert "id" not in spec_names


def test_no_op_when_spec_already_matches(iceberg_table):
    # When the spec is already correct, commit the transaction and verify
    # no new snapshot is added (snapshot count stays the same).
    with iceberg_table.transaction() as txn:
        _sync_partition_spec(txn, ["id"])

    snapshot_count_before = len(iceberg_table.history())

    with iceberg_table.transaction() as txn:
        _sync_partition_spec(txn, ["id"])  # no-op

    assert len(iceberg_table.history()) == snapshot_count_before
