from datetime import datetime, timezone
from pathlib import Path
from typing import Any, cast

from dbt_common.exceptions import DbtRuntimeError
from deltalake import DeltaTable
from deltalake.exceptions import DeltaError

import polars as pl
from dbt.adapters.polars.catalogs.baseCatalog import get_write_options
from dbt.adapters.polars.utils import first_day_from

MAX_KEY_FILTER_VALUES = 100


class DeltaFormat:
    @staticmethod
    def _write(
        path: str,
        data: pl.DataFrame | pl.LazyFrame,
        mode: str,
        model_config: dict,
        adapter_delta_opts: dict,
        storage_options: dict[str, str] | None = None,
    ) -> None:
        if (
            isinstance(data, pl.LazyFrame)
            and model_config.get("write_mode", "lazy") == "lazy"
        ):
            kwargs = get_write_options(
                pl.LazyFrame.sink_delta,
                model_config,
                ignore={"mode", "target", "storage_options"},
                merge={"delta_write_options": adapter_delta_opts},
            )
            data.sink_delta(path, mode=mode, storage_options=storage_options, **kwargs)  # type: ignore[call-overload]
        else:
            df = data.collect() if isinstance(data, pl.LazyFrame) else data
            kwargs = get_write_options(
                pl.DataFrame.write_delta,
                model_config,
                ignore={"mode", "target", "storage_options"},
                merge={"delta_write_options": adapter_delta_opts},
            )
            df.write_delta(path, mode=mode, storage_options=storage_options, **kwargs)  # type: ignore[call-overload]

    @staticmethod
    def validate_partition_by(partition_by: str | dict | list | None) -> None:
        entries = partition_by if isinstance(partition_by, list) else [partition_by]
        transforms = [entry for entry in entries if isinstance(entry, dict)]
        if transforms:
            raise DbtRuntimeError(
                f"partition_by entries {transforms!r} are partition transforms, "
                "which only Iceberg tables support. Partition a Delta table "
                "by column names."
            )

    @staticmethod
    def write(
        path: str | Path,
        data: pl.DataFrame | pl.LazyFrame,
        mode: str,
        model_config: dict,
        partition_by: list[str] | None = None,
        storage_options: dict[str, str] | None = None,
    ) -> None:
        adapter_delta_opts: dict = {
            "schema_mode": "overwrite" if mode == "overwrite" else "merge"
        }
        if partition_by:
            DeltaFormat.validate_partition_by(partition_by)
            adapter_delta_opts["partition_by"] = partition_by
        DeltaFormat._write(
            str(path),
            data,
            mode,
            model_config,
            adapter_delta_opts,
            storage_options=storage_options,
        )

    @staticmethod
    def read(
        path: str | Path,
        storage_options: dict[str, str] | None = None,
    ) -> pl.LazyFrame:
        return pl.scan_delta(str(path), storage_options=storage_options)

    @staticmethod
    def append(
        path: str | Path,
        data: pl.DataFrame | pl.LazyFrame,
        allow_schema_evolution: bool,
        model_config: dict,
        storage_options: dict[str, str] | None = None,
    ) -> None:
        adapter_delta_opts = {"schema_mode": "merge"} if allow_schema_evolution else {}
        DeltaFormat._write(
            str(path),
            data,
            "append",
            model_config,
            adapter_delta_opts,
            storage_options=storage_options,
        )

    @staticmethod
    def replace_window(
        path: str | Path,
        data: pl.DataFrame | pl.LazyFrame,
        event_time: str,
        start: datetime,
        end: datetime,
        allow_schema_evolution: bool,
        model_config: dict,
        storage_options: dict[str, str] | None = None,
    ) -> None:
        """Overwrites only the rows whose event_time lies in `[start, end)`, in one
        commit. Delta rejects a row of `data` outside that range."""
        dtype = data.collect_schema()[event_time]
        if dtype == pl.Date:
            low, high = (first_day_from(moment).isoformat() for moment in (start, end))
        elif isinstance(dtype, pl.Datetime) and dtype.time_zone is None:
            low, high = str(start), str(end)
        else:
            low, high = (
                moment.replace(tzinfo=timezone.utc).isoformat()
                for moment in (start, end)
            )
        column = '"' + event_time.replace('"', '""') + '"'
        adapter_delta_opts: dict = {
            "predicate": f"{column} >= '{low}' AND {column} < '{high}'"
        }
        if allow_schema_evolution:
            adapter_delta_opts["schema_mode"] = "merge"
        DeltaFormat._write(
            str(path),
            data,
            "overwrite",
            model_config,
            adapter_delta_opts,
            storage_options=storage_options,
        )

    @staticmethod
    def _merge_options(model_config: dict | None) -> dict:
        """The model's `write_options` that delta-rs' merge takes, e.g. `max_spill_size`
        (without it delta-rs' merge has no memory limit and does not spill) and
        `streamed_exec`, which defaults to False. The adapter's own arguments are not
        overridden."""
        options = get_write_options(
            DeltaTable.merge,
            model_config or {},
            ignore={
                "source",
                "predicate",
                "source_alias",
                "target_alias",
                "merge_schema",
            },
        )
        return {"streamed_exec": False, **options}

    @staticmethod
    def key_filters(df: pl.DataFrame, keys: list[str]) -> list[str]:
        """`DBT_INTERNAL_DEST.<key> IN (...)` for each integer, string or date key
        column of the new rows with at most MAX_KEY_FILTER_VALUES distinct values.
        delta-rs skips the target files whose statistics exclude all of them; from
        the new rows alone it only derives the min/max of each key, which covers every
        file when the keys have a gap."""
        filters = []
        for key in keys:
            column = df.get_column(key).drop_nulls()
            if not (column.dtype.is_integer() or column.dtype in (pl.String, pl.Date)):
                continue
            approx_unique = cast(int, column.approx_n_unique())
            if column.is_empty() or approx_unique > 2 * MAX_KEY_FILTER_VALUES:
                continue
            values = column.unique().sort()
            if len(values) > MAX_KEY_FILTER_VALUES:
                continue
            if column.dtype == pl.String:
                literals = ["'" + value.replace("'", "''") + "'" for value in values]
            elif column.dtype == pl.Date:
                literals = [f"'{value.isoformat()}'" for value in values]
            else:
                literals = [str(value) for value in values]
            filters.append(f"DBT_INTERNAL_DEST.{key} IN ({', '.join(literals)})")
        return filters

    @staticmethod
    def merge_predicate(
        keys: list[str],
        incremental_predicates: list[str] | None,
        df: pl.DataFrame | None = None,
    ) -> str:
        """The merge's join on the keys, with the key filters of the new rows `df`
        when they are at hand."""
        parts = [f"DBT_INTERNAL_SOURCE.{k} = DBT_INTERNAL_DEST.{k}" for k in keys]
        if df is not None:
            parts += DeltaFormat.key_filters(df, keys)
        return " AND ".join(parts + (incremental_predicates or []))

    @staticmethod
    def merge(
        path: str | Path,
        data: pl.DataFrame | pl.LazyFrame,
        keys: list[str],
        except_cols: list[str] | None,
        incremental_predicates: list[str] | None,
        allow_schema_evolution: bool,
        storage_options: dict[str, str] | None = None,
        model_config: dict | None = None,
    ) -> None:
        dt = DeltaTable(str(path), storage_options=storage_options)
        merge_options: dict[str, Any] = {
            "source_alias": "DBT_INTERNAL_SOURCE",
            "target_alias": "DBT_INTERNAL_DEST",
            "merge_schema": allow_schema_evolution,
            **DeltaFormat._merge_options(model_config),
        }

        # With streamed_exec=False delta-rs collects the new rows anyway, so
        # collecting them here costs no memory and gives the key filters.
        if (
            merge_options["streamed_exec"]
            and isinstance(data, pl.LazyFrame)
            and (model_config or {}).get("write_mode", "lazy") == "lazy"
        ):
            merger = data.sink_delta(
                dt,
                mode="merge",
                engine="streaming",
                delta_merge_options={
                    "predicate": DeltaFormat.merge_predicate(
                        keys, incremental_predicates
                    ),
                    **merge_options,
                },
            )
        else:
            df = data.collect() if isinstance(data, pl.LazyFrame) else data
            # An Arrow table, which delta-rs reuses with streamed_exec=False; a
            # DataFrame passed as is would be copied.
            merger = dt.merge(
                df.to_arrow(),
                DeltaFormat.merge_predicate(keys, incremental_predicates, df),
                **merge_options,
            )

        merger.when_matched_update_all(
            except_cols=except_cols
        ).when_not_matched_insert_all().execute()

    @staticmethod
    def delete_matched(
        path: str | Path,
        df: pl.DataFrame,
        keys: list[str],
        incremental_predicates: list[str] | None,
        storage_options: dict[str, str] | None = None,
        model_config: dict | None = None,
    ) -> None:
        predicate = DeltaFormat.merge_predicate(keys, incremental_predicates, df)
        dt = DeltaTable(str(path), storage_options=storage_options)
        (
            dt.merge(
                df.to_arrow(),
                predicate,
                source_alias="DBT_INTERNAL_SOURCE",
                target_alias="DBT_INTERNAL_DEST",
                **DeltaFormat._merge_options(model_config),
            )
            .when_matched_delete()
            .execute()
        )

    @staticmethod
    def truncate(
        path: str | Path,
        storage_options: dict[str, str] | None = None,
    ) -> None:
        DeltaTable(str(path), storage_options=storage_options).delete()

    @staticmethod
    def compact(
        path: str | Path,
        storage_options: dict[str, str] | None = None,
    ) -> tuple[int, int]:
        """Returns the numbers of removed and added files."""
        metrics = DeltaTable(
            str(path), storage_options=storage_options
        ).optimize.compact()
        return metrics["numFilesRemoved"], metrics["numFilesAdded"]

    @staticmethod
    def vacuum(
        path: str | Path,
        retention_hours: int,
        force: bool,
        dry_run: bool = False,
        storage_options: dict[str, str] | None = None,
    ) -> list[str]:
        """Returns the files vacuum removes (or, with `dry_run`, would remove),
        relative to the table root."""
        table = DeltaTable(str(path), storage_options=storage_options)
        try:
            return table.vacuum(
                retention_hours=retention_hours,
                dry_run=dry_run,
                enforce_retention_duration=not force,
            )
        except DeltaError as exc:
            if "Invalid retention period" not in str(exc):
                raise
            raise DbtRuntimeError(
                f"vacuum: retention_hours={retention_hours} is below the table's "
                "retention (delta.deletedFileRetentionDuration). Pass force=true "
                f"to vacuum below it. {exc}"
            ) from exc

    @staticmethod
    def apply_snapshot(
        path: str | Path,
        rows_to_close: pl.DataFrame,
        rows_to_insert: pl.DataFrame,
        scd_id_col: str,
        storage_options: dict[str, str] | None = None,
    ) -> None:
        staging = pl.concat([rows_to_close, rows_to_insert])
        dt = DeltaTable(str(path), storage_options=storage_options)
        (
            dt.merge(
                staging.to_arrow(),
                f"target.{scd_id_col} = source.{scd_id_col}",
                source_alias="source",
                target_alias="target",
            )
            .when_matched_update_all()
            .when_not_matched_insert_all()
            .execute()
        )

    @staticmethod
    def get_partition_columns(
        path: str | Path,
        storage_options: dict[str, str] | None = None,
    ) -> list[str]:
        return (
            DeltaTable(str(path), storage_options=storage_options)
            .metadata()
            .partition_columns
        )

    @staticmethod
    def set_relation_comment(
        path: str | Path,
        comment: str,
        storage_options: dict[str, str] | None = None,
    ) -> None:
        DeltaTable(
            str(path), storage_options=storage_options
        ).alter.set_table_description(comment)

    @staticmethod
    def get_relation_comment(
        path: str | Path,
        storage_options: dict[str, str] | None = None,
    ) -> str | None:
        return (
            DeltaTable(str(path), storage_options=storage_options)
            .metadata()
            .description
        )

    @staticmethod
    def set_column_comments(
        path: str | Path,
        comments: dict[str, str],
        storage_options: dict[str, str] | None = None,
    ) -> None:
        dt = DeltaTable(str(path), storage_options=storage_options)
        for column, comment in comments.items():
            dt.alter.set_column_metadata(column, {"comment": comment})

    @staticmethod
    def get_column_comments(
        path: str | Path,
        storage_options: dict[str, str] | None = None,
    ) -> dict[str, str]:
        dt = DeltaTable(str(path), storage_options=storage_options)
        return {
            field.name: field.metadata["comment"]
            for field in dt.schema().fields
            if field.metadata.get("comment")
        }
