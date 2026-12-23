from __future__ import annotations

import itertools
import re
from collections.abc import Callable, Collection, Iterable, Iterator, Sequence
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Any

from dbt_common.exceptions import DbtRuntimeError

import polars as pl
from dbt.adapters.polars.utils import first_day_from, in_time_range

if TYPE_CHECKING:
    import pyarrow as pa
    from pyiceberg.io import FileIO
    from pyiceberg.manifest import DataFile
    from pyiceberg.partitioning import PartitionField
    from pyiceberg.schema import Schema
    from pyiceberg.table import FileScanTask, Table, Transaction
    from pyiceberg.table.metadata import TableMetadata
    from pyiceberg.table.snapshots import Snapshot
    from pyiceberg.table.update.snapshot import _SnapshotProducer
    from pyiceberg.transforms import Transform

_DEFAULT_BATCH_SIZE = 50_000_000


def _iter_arrow_batches(
    data: pl.DataFrame | pl.LazyFrame, model_config: dict
) -> Iterator[pa.Table]:
    if isinstance(data, pl.LazyFrame):
        if model_config.get("write_mode", "lazy") == "lazy":
            batch_size = model_config.get("write_options", {}).get(
                "batch_size", _DEFAULT_BATCH_SIZE
            )
            for batch in data.collect_batches(
                chunk_size=batch_size, engine="streaming", maintain_order=False
            ):
                yield batch.to_arrow()
        else:
            yield data.collect().to_arrow()
    else:
        yield data.to_arrow()


def _delete_current_data_files(
    snapshot_writer: _SnapshotProducer[Any], transaction: Transaction, io: FileIO
) -> None:
    from pyiceberg.manifest import ManifestContent

    snapshot = transaction.table_metadata.current_snapshot()
    if snapshot is None:
        return
    for manifest in snapshot.manifests(io):
        # Delete files written by other engines (merge-on-read) can't be removed with
        # pyiceberg. They don't apply to data files added after them.
        if manifest.content != ManifestContent.DATA:
            continue
        for entry in manifest.fetch_manifest_entry(io, discard_deleted=True):
            snapshot_writer.delete_data_file(entry.data_file)


def _write_data_files(
    snapshot_writer: _SnapshotProducer[Any],
    transaction: Transaction,
    io: FileIO,
    data: pl.DataFrame | pl.LazyFrame,
    model_config: dict,
    counter: itertools.count | None = None,
) -> None:
    from pyiceberg.io.pyarrow import _dataframe_to_data_files

    counter = counter or itertools.count(0)
    for batch in _iter_arrow_batches(data, model_config):
        if batch.shape[0] == 0:
            continue
        for data_file in _dataframe_to_data_files(
            table_metadata=transaction.table_metadata,
            write_uuid=snapshot_writer.commit_uuid,
            df=batch,
            io=io,
            counter=counter,
        ):
            snapshot_writer.append_data_file(data_file)


def _append_in_single_snapshot(
    transaction: Transaction,
    io: FileIO,
    data: pl.DataFrame | pl.LazyFrame,
    model_config: dict,
) -> None:
    """One snapshot for the whole write: transaction.append per batch would stage one
    snapshot per batch, and some catalogs (Databricks Unity) reject commits
    containing multiple snapshots."""
    with transaction.update_snapshot().fast_append() as snapshot_writer:
        _write_data_files(snapshot_writer, transaction, io, data, model_config)


def snapshot_files(
    io: FileIO, snapshots: Iterable[Snapshot], live_only: bool = False
) -> set[str]:
    """The manifest lists, manifests, and data and delete files of `snapshots`.

    With `live_only`, the files a manifest lists as deleted are left out: only the
    snapshots before the one that deleted them read them.
    """
    paths: set[str] = set()
    read_manifests: set[str] = set()
    for snapshot in snapshots:
        paths.add(snapshot.manifest_list)
        for manifest in snapshot.manifests(io):
            paths.add(manifest.manifest_path)
            if manifest.manifest_path in read_manifests:
                continue
            read_manifests.add(manifest.manifest_path)
            for entry in manifest.fetch_manifest_entry(io, discard_deleted=live_only):
                paths.add(entry.data_file.file_path)
    return paths


def _replace_in_single_snapshot(
    transaction: Transaction,
    io: FileIO,
    data: pl.DataFrame | pl.LazyFrame,
    model_config: dict,
) -> None:
    """Like _append_in_single_snapshot, but the same snapshot also deletes all
    current data files, so the table contents are replaced atomically."""
    with transaction.update_snapshot().overwrite() as snapshot_writer:
        _delete_current_data_files(snapshot_writer, transaction, io)
        _write_data_files(snapshot_writer, transaction, io, data, model_config)


# Dtypes whose Polars ordering matches Iceberg's, so min/max bound every value.
# Not Enum (ordered by category) or Categorical (ordering varies by version).
RANGE_PRUNABLE_DTYPES = (
    pl.Int8,
    pl.Int16,
    pl.Int32,
    pl.Int64,
    pl.Decimal,
    pl.Date,
    pl.Datetime,
    pl.Time,
    pl.String,
    pl.Binary,
)


def key_prune_filter(keys: list[str], key_rows: pl.DataFrame):
    """File-pruning predicate: a superset of the rows matching `key_rows`, never
    used to decide which rows are deleted. Float keys are left out because Iceberg
    pruning never matches NaN while the join does; nested keys have no literal.
    Above IN_PREDICATE_LIMIT values pyiceberg ignores In() for pruning, so a
    min/max range is used instead."""
    from pyiceberg.expressions import (
        AlwaysFalse,
        AlwaysTrue,
        And,
        GreaterThanOrEqual,
        In,
        LessThanOrEqual,
    )
    from pyiceberg.expressions.visitors import IN_PREDICATE_LIMIT

    filters = []
    for key in keys:
        column = key_rows[key].drop_nulls()
        if column.is_empty():
            return AlwaysFalse()
        if column.dtype.is_float() or column.dtype.is_nested():
            continue
        values = column.unique()
        if len(values) <= IN_PREDICATE_LIMIT:
            # filter exact values
            filters.append(In(key, values.to_list()))  # type: ignore[misc,call-arg,arg-type]
        elif isinstance(column.dtype, RANGE_PRUNABLE_DTYPES):
            # filter range
            filters += [
                GreaterThanOrEqual(key, values.min()),  # type: ignore[arg-type]
                LessThanOrEqual(key, values.max()),  # type: ignore[arg-type]
            ]
    if not filters:
        return AlwaysTrue()
    return filters[0] if len(filters) == 1 else And(*filters)


def rewrite_data_file(
    metadata: TableMetadata,
    io: FileIO,
    old_file: DataFile,
    rows: Iterator[pl.DataFrame],
    write_uuid: Any,
    counter: itertools.count,
) -> Iterator[DataFile]:
    """Write `rows`, the rows of `old_file` to keep, as they are read, so that neither
    file is in memory as a whole. The new file is not committed."""
    import pyarrow.parquet as pq
    from pyiceberg.io.pyarrow import (
        _dataframe_to_data_files,
        compute_statistics_plan,
        data_file_statistics_from_parquet_metadata,
        parquet_path_to_id_mapping,
        schema_to_pyarrow,
    )
    from pyiceberg.manifest import DataFile, DataFileContent, FileFormat
    from pyiceberg.partitioning import PartitionKey
    from pyiceberg.table import TableProperties
    from pyiceberg.table.locations import load_location_provider

    from polars.io.plugins import register_io_source

    if old_file.spec_id != metadata.default_spec_id:
        # The rows can belong to several partitions of the current spec
        yield from _dataframe_to_data_files(
            table_metadata=metadata,
            write_uuid=write_uuid,
            df=pl.concat(rows).to_arrow(),
            io=io,
            counter=counter,
        )
        return

    schema = metadata.schema()
    arrow_schema = schema_to_pyarrow(schema)
    partition_key = None
    if not metadata.spec().is_unpartitioned():
        partition_key = PartitionKey([], metadata.spec(), schema)
        # PartitionKey computes this from column values, the old file has the result
        vars(partition_key)["partition"] = old_file.partition
    path = load_location_provider(
        metadata.location, metadata.properties
    ).new_data_location(f"00000-{next(counter)}-{write_uuid}.parquet", partition_key)

    properties = metadata.properties
    codec: Any = properties.get(
        TableProperties.PARQUET_COMPRESSION,
        TableProperties.PARQUET_COMPRESSION_DEFAULT,
    ).lower()
    level = properties.get(TableProperties.PARQUET_COMPRESSION_LEVEL)
    row_group_size = properties.get(TableProperties.PARQUET_ROW_GROUP_LIMIT)
    source = register_io_source(
        lambda *_: rows, schema=pl.DataFrame(arrow_schema.empty_table()).schema
    )
    stream: Any = io.new_output(path).create(overwrite=True)
    with stream as output:
        source.sink_parquet(
            output,
            compression=codec,
            compression_level=int(level) if level else None,
            row_group_size=int(row_group_size) if row_group_size else None,
            arrow_schema=arrow_schema,
            engine="streaming",
        )

    new_file = io.new_input(path)
    with new_file.open() as file:
        footer = pq.read_metadata(file)
    yield DataFile.from_args(
        content=DataFileContent.DATA,
        file_path=path,
        file_format=FileFormat.PARQUET,
        partition=old_file.partition,
        file_size_in_bytes=len(new_file),
        sort_order_id=None,
        spec_id=metadata.default_spec_id,
        equality_ids=None,
        key_metadata=None,
        **data_file_statistics_from_parquet_metadata(
            parquet_metadata=footer,
            stats_columns=compute_statistics_plan(schema, properties),
            parquet_column_mapping=parquet_path_to_id_mapping(schema),
        ).to_serialized_dict(),
    )


def delete_rows_where(
    tbl: Table,
    transaction: Transaction,
    snapshot_writer: _SnapshotProducer[Any],
    io: FileIO,
    prune_filter: Any,
    columns: list[str],
    is_deleted: Callable[[pl.DataFrame], pl.Series],
    counter: itertools.count,
    return_all_columns: bool = False,
) -> pl.DataFrame:
    """Copy-on-write delete staged on `snapshot_writer`. For every data file that
    `prune_filter` keeps, `is_deleted` gets the file's `columns` and marks the rows
    to delete; a file with such rows is rewritten without them. Returns the deleted
    rows: only their `columns`, unless `return_all_columns`, as they stay in memory
    until every file is rewritten."""
    from pyiceberg.expressions import AlwaysTrue
    from pyiceberg.io.pyarrow import (
        ArrowScan,
        _read_all_delete_files,
        schema_to_pyarrow,
    )

    metadata = transaction.table_metadata
    schema = metadata.schema()

    def arrow_scan(projected_schema: Schema) -> ArrowScan:
        return ArrowScan(
            table_metadata=metadata,
            io=io,
            projected_schema=projected_schema,
            row_filter=AlwaysTrue(),
        )

    returned = schema.column_names if return_all_columns else columns
    empty = pl.DataFrame(schema_to_pyarrow(schema).empty_table())
    deleted_rows = [empty.select(returned)]

    def kept_rows(task: FileScanTask, deleted: pl.Series) -> Iterator[pl.DataFrame]:
        """The rows of the file that stay. The others are added to `deleted_rows`."""
        start = 0
        # Not to_record_batches, which reads the whole file before the first batch
        for batch in arrow_scan(schema)._record_batches_from_scan_tasks_and_deletes(
            [task], _read_all_delete_files(io, [task])
        ):
            # A file can hold strings as a dictionary, which Polars reads as Categorical
            rows = pl.DataFrame(batch).cast(empty.schema)
            is_batch_deleted = deleted.slice(start, rows.height)
            start += rows.height
            deleted_rows.append(rows.select(returned).filter(is_batch_deleted))
            yield rows.filter(~is_batch_deleted)

    for task in tbl.scan(row_filter=prune_filter).plan_files():
        deleted = is_deleted(
            pl.DataFrame(arrow_scan(schema.select(*columns)).to_table([task]))
        )
        if not deleted.any():
            continue
        snapshot_writer.delete_data_file(task.file)
        rows = kept_rows(task, deleted)
        if deleted.all():
            for _ in rows:  # only to collect the deleted rows
                pass
            continue
        for data_file in rewrite_data_file(
            metadata, io, task.file, rows, snapshot_writer.commit_uuid, counter
        ):
            snapshot_writer.append_data_file(data_file)
    return pl.concat(deleted_rows)


def delete_rows_by_keys(
    tbl: Table,
    transaction: Transaction,
    snapshot_writer: _SnapshotProducer[Any],
    io: FileIO,
    keys: list[str],
    key_rows: pl.DataFrame,
    counter: itertools.count,
    return_all_columns: bool = False,
) -> pl.DataFrame:
    """Copy-on-write delete of the rows whose `keys` match a row of `key_rows`,
    staged on `snapshot_writer`. Matching is a Polars join, so a NULL key never
    matches. Returns the deleted rows, see `delete_rows_where`."""
    probe = key_rows.select(keys).unique()

    def is_deleted(file_keys: pl.DataFrame) -> pl.Series:
        matched = (
            file_keys.with_row_index("dbt_polars_row")
            .join(
                probe.cast({key: file_keys.schema[key] for key in keys}),
                on=keys,
                how="semi",
            )
            .get_column("dbt_polars_row")
        )
        return pl.int_range(file_keys.height, eager=True).is_in(matched)

    return delete_rows_where(
        tbl,
        transaction,
        snapshot_writer,
        io,
        key_prune_filter(keys, probe),
        keys,
        is_deleted,
        counter,
        return_all_columns,
    )


def raise_on_ambiguous_merge(
    matched_rows: pl.DataFrame, new_rows: pl.DataFrame, keys: list[str]
) -> None:
    """Raise when several new rows match the same existing row, as a Delta merge
    does: which of them is the updated row is undefined."""
    matched_keys = matched_rows.select(keys)
    new_keys = new_rows.select(keys).cast({k: matched_keys.schema[k] for k in keys})
    ambiguous = new_keys.filter(new_keys.is_duplicated()).join(
        matched_keys, on=keys, how="semi"
    )
    if not ambiguous.is_empty():
        raise DbtRuntimeError(
            f"Merge on {', '.join(keys)} found several new rows for the same "
            f"existing row, e.g. for {ambiguous.row(0, named=True)}. "
            "Make the unique_key unique in the model."
        )


def window_prune_filter(field_type: Any, event_time: str, start, end):
    """File-pruning predicate for `[start, end)` on a date or timestamp field; a
    superset of the rows in the window."""
    from pyiceberg.expressions import AlwaysTrue, And, GreaterThanOrEqual, LessThan
    from pyiceberg.types import DateType, TimestampType, TimestamptzType

    if isinstance(field_type, DateType):
        low, high = (first_day_from(moment).isoformat() for moment in (start, end))
    elif isinstance(field_type, TimestampType):
        low, high = start.isoformat(), end.isoformat()
    elif isinstance(field_type, TimestamptzType):
        low, high = (
            moment.replace(tzinfo=timezone.utc).isoformat() for moment in (start, end)
        )
    else:
        return AlwaysTrue()
    return And(GreaterThanOrEqual(event_time, low), LessThan(event_time, high))


def overwrite_window_and_append(
    tbl: Table,
    transaction: Transaction,
    io: FileIO,
    event_time: str,
    start: datetime,
    end: datetime,
    data: pl.DataFrame | pl.LazyFrame,
    model_config: dict,
) -> None:
    """Replaces the rows whose `event_time` lies in `[start, end)` with `data`, in
    a single snapshot like overwrite_keys_and_append."""
    counter = itertools.count(0)
    field_type = transaction.table_metadata.schema().find_field(event_time).field_type

    def is_deleted(file_rows: pl.DataFrame) -> pl.Series:
        dtype = file_rows.schema[event_time]
        return file_rows.select(
            in_time_range(event_time, dtype, start, end).fill_null(False)
        ).to_series()

    with transaction.update_snapshot().overwrite() as snapshot_writer:
        delete_rows_where(
            tbl,
            transaction,
            snapshot_writer,
            io,
            window_prune_filter(field_type, event_time, start, end),
            [event_time],
            is_deleted,
            counter,
        )
        _write_data_files(
            snapshot_writer, transaction, io, data, model_config, counter=counter
        )


def overwrite_keys_and_append(
    tbl: Table,
    transaction: Transaction,
    io: FileIO,
    keys: list[str],
    key_rows: pl.DataFrame,
    new_rows: pl.DataFrame,
    unique_keys: bool = False,
) -> None:
    """Single-snapshot alternative to Transaction.delete() + append().

    Transaction.delete() + append() stages 2-3 Iceberg snapshots; Databricks
    Unity Catalog rejects commits with more than one snapshot. This function
    combines both operations into one update_snapshot().overwrite() context.

    With `unique_keys`, more than one row of `key_rows` for an existing row raises.
    """
    counter = itertools.count(0)
    with transaction.update_snapshot().overwrite() as snapshot_writer:
        deleted_rows = delete_rows_by_keys(
            tbl, transaction, snapshot_writer, io, keys, key_rows, counter
        )
        if unique_keys:
            raise_on_ambiguous_merge(deleted_rows, key_rows, keys)
        _write_data_files(
            snapshot_writer, transaction, io, new_rows, {}, counter=counter
        )


def is_type_promotion(file_type, read_type) -> bool:
    from pyiceberg.exceptions import ResolveError
    from pyiceberg.schema import promote
    from pyiceberg.types import DecimalType

    # pyiceberg 0.12.0 promote() ignores the decimal scale, fixed in
    # apache/iceberg-python#3613. See test_pyiceberg_decimal_scale_bug_still_present.
    if isinstance(file_type, DecimalType) and isinstance(read_type, DecimalType):
        return (
            file_type.scale == read_type.scale
            and file_type.precision <= read_type.precision
        )
    try:
        promote(file_type, read_type)
        return True
    except ResolveError:
        return False


def _sync_schema(
    transaction: Transaction, current_schema: Schema, arrow_schema: pa.Schema
) -> None:
    import pyarrow as pa
    from pyiceberg.io.pyarrow import pyarrow_to_schema

    current_names = {field.name for field in current_schema.fields}
    shared_columns = pyarrow_to_schema(
        pa.schema([field for field in arrow_schema if field.name in current_names]),
        name_mapping=current_schema.name_mapping,
        downcast_ns_timestamp_to_us=True,
        format_version=transaction.table_metadata.format_version,
    )
    # Iceberg only allows type promotions such as int to long, and union_by_name
    # keeps a wider existing type. Columns with any other type change are dropped
    # and re-added, which gives them a new field id.
    retyped_columns = []
    for field in shared_columns.fields:
        current_type = current_schema.find_field(field.name).field_type
        if current_type == field.field_type:
            continue
        if not (
            is_type_promotion(current_type, field.field_type)
            or is_type_promotion(field.field_type, current_type)
        ):
            retyped_columns.append(field)
    retyped_names = {field.name for field in retyped_columns}
    removed_names = [name for name in current_names if name not in arrow_schema.names]

    # allow_incompatible_changes is required for column deletion
    with transaction.update_schema(allow_incompatible_changes=True) as update:
        for name in [*removed_names, *retyped_names]:
            update.delete_column(name)
        for field in retyped_columns:
            update.add_column(field.name, field.field_type, field.doc, field.required)
        unchanged_types = [f for f in arrow_schema if f.name not in retyped_names]
        update.union_by_name(pa.schema(unchanged_types))


TRANSFORM_LIKE_ENTRY = re.compile(r"\w+\(.*\)")


def partition_field_of(
    entry: str | dict, columns: Collection[str]
) -> tuple[str, Transform]:
    """The source column and transform of a `partition_by` entry: a column name,
    or a dict like {"column": "ordered_at", "transform": "day"}."""
    from pyiceberg.exceptions import ValidationError
    from pyiceberg.transforms import (
        IdentityTransform,
        UnknownTransform,
        VoidTransform,
        parse_transform,
    )

    if isinstance(entry, str):
        if entry not in columns and TRANSFORM_LIKE_ENTRY.fullmatch(entry):
            raise DbtRuntimeError(
                f"partition_by entry '{entry}' is not a column. Write a partition "
                "transform as a dict, e.g. "
                '{"column": "ordered_at", "transform": "day"}.'
            )
        column, transform = entry, IdentityTransform()
    elif isinstance(entry, dict) and set(entry) == {"column", "transform"}:
        column, spelling = entry["column"], entry["transform"]
        try:
            transform = parse_transform(spelling) if isinstance(spelling, str) else None
        except ValidationError:
            transform = None
        if (
            transform is None
            or isinstance(transform, (UnknownTransform, VoidTransform))
            or str(transform) != spelling
        ):
            raise DbtRuntimeError(
                f"partition_by transform '{spelling}' is not supported. See "
                "https://iceberg.apache.org/spec/#partition-transforms."
            )
        if isinstance(transform, IdentityTransform):
            raise DbtRuntimeError(
                f"partition_by: write the identity partition on '{column}' as the "
                "column name instead of a dict."
            )
    else:
        raise DbtRuntimeError(
            f"partition_by entry {entry!r} must be a column name or a dict with "
            "the keys 'column' and 'transform'."
        )
    if column not in columns:
        raise DbtRuntimeError(f"partition_by column(s) not found in model: {column}")
    return column, transform


def current_partition_fields(
    metadata: TableMetadata,
) -> dict[tuple[str, str], PartitionField]:
    schema = metadata.schema()
    return {
        (schema.find_column_name(field.source_id) or "", str(field.transform)): field
        for field in metadata.spec().fields
        if str(field.transform) != "void"
    }


def partition_by_of(metadata: TableMetadata) -> list[str | dict]:
    """The partition spec of a table, written as `partition_by` entries."""
    return [
        column
        if transform == "identity"
        else {"column": column, "transform": transform}
        for column, transform in current_partition_fields(metadata)
    ]


def _sync_partition_spec(
    transaction: Transaction, partition_by: Sequence[str | dict]
) -> None:
    metadata = transaction.table_metadata
    columns = metadata.schema().column_names
    current = current_partition_fields(metadata)
    requested = [partition_field_of(entry, columns) for entry in partition_by]
    requested_keys = [(column, str(transform)) for column, transform in requested]
    fields_to_remove = [
        field for key, field in current.items() if key not in requested_keys
    ]
    fields_to_add = [
        (column, transform)
        for column, transform in requested
        if (column, str(transform)) not in current
    ]
    if not fields_to_remove and not fields_to_add:
        return
    with transaction.update_spec() as update:
        for field in fields_to_remove:
            update.remove_field(field.name)
        for column, transform in fields_to_add:
            if str(transform) == "identity":
                update.add_identity(column)
            else:
                update.add_field(column, transform)
