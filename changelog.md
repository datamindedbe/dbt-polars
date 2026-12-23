# Changelog

## Unreleased

## v0.7.0

### Implements

- [Iceberg Catalog] `partition_by` takes partition transforms, such as `{"column": "ordered_at", "transform": "day"}` or `{"column": "id", "transform": "bucket[16]"}`. Incremental models can now also write to tables that another engine partitioned with transforms. Adds `pyiceberg-core` to the `iceberg` extra.
- Unrecognized model config keys give an `AdapterEventWarning` instead of an error (#106).
- `compact` and `vacuum` macros for table maintenance on Delta and Iceberg tables, usable in hooks and with `dbt run-operation` (#82). Compacting Iceberg tables needs Polars 2.2. Vacuum isn't supported on Databricks and Snowflake Iceberg tables, which those platforms maintain themselves.
- Hooks, `run-operation --sql` and `statement` calls without `fetch_result` run `INSERT INTO` statements. They append rows to a model, seed, snapshot or source, from a `SELECT` or `VALUES`. Other statements still fail (#82).

## v0.6.2

### Implements

- [Iceberg Catalog] `atomic_create` in the profile commits a new table together with its first rows, so a failed first run leaves no empty table behind (#89).
- [Snowflake Catalog] New tables are committed together with their first rows, so a failed first run leaves no empty table behind (#89).

### Fixes

- [Iceberg Catalog] Reads pass the catalog's `s3.endpoint`, so tables on S3-compatible storage such as MinIO can be read (#84).
- [Iceberg Catalog] Replacing a table with merge-on-read delete files, e.g. written by Trino or Spark, no longer fails with `Missing required files to delete` (#86).
- [Iceberg Catalog] Merge fails when several new rows match the same existing row, as Delta merge does. Before, all of them were written and the `unique_key` was no longer unique (#87).
- [Iceberg Catalog] Tables are reloaded from the catalog when their vended storage credentials are about to expire, so runs can last longer than the credentials (#85).
- [Iceberg Catalog] Delete+insert deletes and inserts in one commit, so readers never see the table without the replaced rows and a failure can no longer lose them (#88).
- `datediff`, `dateadd` and `date_trunc` parse dates with an explicit format, so filters above them are pushed down to the scan again and models using them run faster on Polars 2. Strings in a format other than ISO `YYYY-MM-DD` are no longer accepted (#93).

### Documentation

- Add a reproducible benchmark against dbt-duckdb in `benchmarks/duckdb`: a chained, jaffle-shop-style dbt project with an incremental model on the official TPC-H data, and a [comparison page](docs/guides/duckdb-comparison.md) with its results.
- The performance guide explains how to filter incremental models on a value looked up with `run_query` instead of a subquery, and how a merge condition on an unchanging column, such as a date, limits the rows delta-rs' merge reads.

## v0.6.1

### Implements

- `write_options` are passed to merge and delete+insert strategies on Delta tables (#68).
- Delta merge and delete+insert skip target files by the values of key columns with at most 100 distinct values (#76).
- `dbt show` on Python models and on models that ref Python ephemeral models (#77).

### Fixes

- Delta merge and delete+insert pass `streamed_exec=False`, so delta-rs reuses the collected source instead of building its own copy: about half the peak memory when most keys are new (#68).
- Fix `position` changed behavior in Polars 2.2 and later.
- In delta merge, when `streamed_exec=True` new rows are passed to delta-rs as a stream (#68).

## v0.6.0

### Implements

- Model contracts on SQL and Python models, with enforced not_null and check constraints.
- The microbatch incremental strategy on SQL and Python models, for Delta and Iceberg tables.

### Fixes

- Limit dbt-core version to <2

## v0.5.2

### Implements

- Add a write_operation hook to StorageCatalog so custom catalogs can run code before and after every write.

### Fixes

- Only update docs page on release.

## v0.5.1

### Implements

- Renames repo to dbt-polars
- Unit tests defined in YAML, on SQL and Python models.
- The Copier template for custom catalogs moved into the dbt-polars repository: `uvx copier copy gh:datamindedbe/dbt-polars <dir>`.
- Full rewrite of the documentation for consistency and clarity.
- `dbt.position()` macro adapted to Polars SQL.
- dbt_expectations regex tests, through a `dispatch` setting in `dbt_project.yml`.

### Fixes

- Incremental merge models on Delta tables no longer drop new columns with `on_schema_change` set to `append_new_columns` or `sync_all_columns`.
- Unsupported macros such as `hash()` now fail at execution time instead of at compilation time.
- dbt-polars did not recognize CTEs when they started with a comment.
- Change Polars dtype names to use double quotes instead of single quotes to generate valid SQL.
- Type checks (`is_float`, `is_string`, ...) did not recognize Polars type like Float64.
- Iceberg table models failed on Databricks when a column changed type, e.g. from integer to string.

## v0.5.0

### Implements

- [Databricks Catalog]: Add support for iceberg tables in the Databricks catalog.
- [Fabric Catalog]: New catalog for Delta and Iceberg tables in a Microsoft Fabric Lakehouse.
- [Snowflake Catalog]: New catalog for Snowflake-managed Iceberg tables through Snowflake Horizon Catalog.
- `compute_threads` in the profile limits how many of the `threads` models run Polars at the same time; models waiting for an Iceberg commit let others compute.
- Enable lazy evaluation of incremental models with `sync_all_columns` for delta and iceberg tables.

### Fixes

- [Iceberg Catalog] Improve efficiency of merge and delete+insert models using composite keys ([#45](https://github.com/datamindedbe/dbt-polars/issues/45)).
- [Iceberg Catalog] Merge and delete+insert no longer fail when a `unique_key` column contains NULL values.
- [Databricks Catalog] Dropping a Delta table on Azure now deletes its storage folder. Requires installing `dbt-polars-catalog-databricks[azure]`.

## v0.4.0

### Implements

- A source can be read from a path relative to its catalog with `external.location`: a file with any extension (`data.CSV`) or a glob (`orders/*.CSV`) ([#29](https://github.com/datamindedbe/dbt-polars/issues/29))

### Fixes

- Fail with error on SQL statements executed through hooks ([#36](https://github.com/datamindedbe/dbt-polars/issues/36))
- Resolve polar types in read options (`schema`, `override_schema`) ([#33](https://github.com/datamindedbe/dbt-polars/issues/33))
- Fail with error on unknown `read_options` keys ([#34](https://github.com/datamindedbe/dbt-polars/issues/34))
- Lazy append on incremental materialization ([#31](https://github.com/datamindedbe/dbt-polars/issues/31))
- Full refresh of an incremental model are now atomic
- Fail with error on unknown model config keys

## v0.3.1

### Implements

- `current_timestamp` macro evaluates to naive timestamp when dbt run started.
- `dateadd`, `datediff`, `date_spine` and `get_intervals_between` macro.
- `date_trunc` macro supports `week` and `quarter`.
- `last_day` macro for `week`, `month`, `quarter` and `year`.
- Move documentation to GitHub pages

### Fixes

- Omit sensitive fields in the profile from `dbt debug`
- [Databricks Catalog]: Request READ instead of READ_WRITE credentials for read-only access
- [Databricks Catalog]: Update the description of all columns in a table with a single query
- Queried fail when a CTE has the same name as a model it selects from
- User .str.date to cast strings to date as this is the only supported way to do this conversion in Polars 2.0
- Throw an error when a user uses a hook or contract which is not yet supported

## v0.3.0

### Implements

- Catalogs are now published as separate packages
- Move tests into a package module (`dbt.adapters.polars.testing`) for reusability in catalogs maintained outside this repo
- [Databricks Catalog]: Add field  `table_format` in the profile. Only allowed value is `delta`.

### Other improvements

- Stop using `pull_request_target` in CI

### Documentation

- [Readme] Add list of key dbt-polars features

## v0.2.0

### Implements

- Databricks catalog on top of the Unity Catalog Rest API.

## v0.1.1

### Documentation

- Add getting started guide

### Fixes

- dbt init prompts for setting up a profile

## v0.1.0

### Implements

- Support common dbt SQL macros

### Fixes

- Package .sql and .yaml files

## v0.0.2

### Breaking

- schema parameter required on catalog, at the root level or per catalog.
- New profile shape for single- vs multi-catalog setups, see [docs](docs/catalog-overview.md#profile-structure).

###  fixed

- Error when schema was unspecified on both the model and profile level.
- Iceberg Catalog: Error when using relative, local paths for warehouse or uri.
