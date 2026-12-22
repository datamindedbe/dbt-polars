# Table maintenance

Incremental runs add small data files to a table, and replaced files stay in storage for older versions of the table. dbt-polars has two macros for Delta and Iceberg tables. `compact` merges small data files into larger ones. `vacuum` removes files that no recent version of the table uses.

## Compact small files

Add `compact` as a post-hook to an incremental model:

```sql
{{ config(
    materialized='incremental',
    post_hook="{{ compact(this) }}"
) }}

select * from {{ ref('raw_orders') }}
```

After every run, dbt-polars rewrites the small data files of the table into fewer, larger ones. The data stays the same, and the old files stay in storage until you vacuum the table.

How files are picked depends on the table format:

- Delta tables are compacted with delta-rs. It merges small files into files of the table's target size (`delta.targetFileSize`).
- Iceberg tables are compacted with the [Iceberg binpack rules](https://iceberg.apache.org/docs/latest/maintenance/#compact-data-files). A partition is rewritten once it has at least 5 small files, so most runs don't change anything. Compacting Iceberg tables needs Polars 2.2 or later.

## Remove old files

Run `vacuum` for a model with `dbt run-operation`:

```shell
dbt run-operation vacuum --args '{relation: orders}'
```

This removes the files of the `orders` model that no version of the last 7 days uses. Readers can still go back to any version within those 7 days. The model is found by name, in the current target.

To keep a different period, pass it in hours:

```shell
dbt run-operation vacuum --args '{relation: orders, retention_hours: 720}'
```

Vacuum also works as a post-hook, with `this` instead of the model name.

### Vacuum below the retention period of the table

Every table has its own retention period. On Delta tables it's `delta.deletedFileRetentionDuration`, 7 days by default. On Iceberg tables it's `history.expire.max-snapshot-age-ms`, 5 days by default. A shorter `retention_hours` is refused, unless you add `force`:

```shell
dbt run-operation vacuum --args '{relation: orders, retention_hours: 0, force: true}'
```

Use this with care. A query that still reads an older version fails once its files are gone, and time travel to that version is no longer possible.

## Maintain all models

To compact every model after each run, add the post-hook in `dbt_project.yml`:

```yaml
models:
  my_project:
    +post-hook: "{{ compact(this) }}"
```

Compacting after every run keeps reads fast. Vacuum is usually scheduled separately, for example once a week.

## Support per catalog

| Catalog | compact | vacuum |
| --- | --- | --- |
| Local, S3, Azure (Delta tables) | ✅ | ✅ |
| Iceberg catalog | ✅ | ✅ |
| Databricks, Delta tables | ✅ | ✅ |
| Databricks, Iceberg tables | ✅ | ❌️ |
| Fabric | ✅ | ✅ |
| Snowflake | ✅ | ❌️ |

Databricks and Snowflake remove the old files of their Iceberg tables themselves, and refuse the change from other engines. Files in csv, parquet or ndjson format can't be compacted or vacuumed.
