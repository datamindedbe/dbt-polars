# Comparison with dbt-duckdb

[dbt-duckdb](https://github.com/duckdb/dbt-duckdb) is a popular way to run dbt without a data warehouse. Like dbt-polars, it runs your models in the same process as dbt, on your laptop or on a single node. This page compares both adapters on the same project and data, and lists the differences in features that should drive your choice.

## Benchmark

The benchmark builds a layered dbt project on TPC-H-shaped data with both adapters. Both run the exact same SQL models and data tests on the same Parquet files. The project and runner are in [benchmarks/duckdb](https://github.com/datamindedbe/dbt-polars/tree/main/benchmarks/duckdb), so you can run them on your own machine.

### Workload

The source data is the eight tables of [TPC-H](https://www.tpc.org/tpch/) as Parquet files, written by [tpchgen-cli](https://github.com/clflushopt/tpchgen-rs), with decimal money columns. Scale factor 1 has 150k customers, 200k parts, 10k suppliers, 1.5M orders and 6M line items.

The project is a chained pipeline in the style of the jaffle shop, with 22 models:

- **Staging**: eight ephemeral models that rename and cast the source columns.
- **Intermediate**: two ephemeral models that join line items with orders and part suppliers, and derive revenue, margin and delivery metrics.
- **Core marts**: `fct_line_items`, an incremental model with the merge strategy that follows the advice of the [performance guide](performance.md#filter-incremental-models-on-a-value-not-a-subquery), and the `fct_orders`, `dim_customers`, `dim_suppliers` and `dim_parts` tables.
- **Reporting**: seven tables built on the marts, such as monthly revenue per region, customer cohorts and supplier rankings. The last one combines three other reports into yearly KPIs.

The models use joins, aggregations, `count(distinct)`, window functions and the `date_trunc` and `datediff` macros. 19 data tests, including a revenue reconciliation across the layers, run as part of `dbt build`.

Each run has two phases, each a `dbt build` in a new process:

1. **Initial build**: build everything from empty outputs, with the orders up to 1998-06-30.
2. **Incremental build**: build again with all orders. `fct_line_items` only merges the line items of the newer orders, about 1.4% of the rows, and the models downstream are rebuilt.

### Results

Each time is the median of three runs. It includes dbt start-up and parsing, which take about 4 seconds for both adapters. Peak memory is the maximum resident memory of the dbt process over both phases. Output is the size of the tables after the incremental build.

| Scale | Line items | Input | Adapter | Initial build | Incremental build | Peak memory | Output |
|---|---|---|---|---|---|---|---|
| 0.1 | 600k | 31 MB | dbt-polars | 6.1 s | 5.8 s | 0.7 GB | 43 MB |
| | | | dbt-duckdb | 6.7 s | 6.2 s | 0.5 GB | 41 MB |
| 1 | 6M | 345 MB | dbt-polars | 14.1 s | 10.3 s | 1.7 GB | 456 MB |
| | | | dbt-duckdb | 12.2 s | 9.3 s | 1.1 GB | 343 MB |
| 2 | 12M | 706 MB | dbt-polars | 22.8 s | 15.5 s | 2.8 GB | 931 MB |
| | | | dbt-duckdb | 19.0 s | 13.0 s | 2.0 GB | 691 MB |
| 4 | 24M | 1447 MB | dbt-polars | 41.5 s | 27.0 s | 3.4 GB | 1875 MB |
| | | | dbt-duckdb | 33.1 s | 22.1 s | 3.7 GB | 1392 MB |

Both adapters produced the same 12 tables at every scale: all rows at scale 0.1, and the row counts and column sums at larger scales. The benchmark ran on a machine with 2 cores of an Intel Xeon Platinum 8573C and 7.5 GB of memory, with Python 3.12, dbt-core 1.12.8, dbt-polars 0.6.1 with Polars 2.2.0, and dbt-duckdb 1.11.1 with DuckDB 2.0.1. Both adapters ran with their default settings and `threads: 1`.

### Takeaways

- **dbt-duckdb is faster on this workload once the data grows.** At scale 0.1, dbt-polars was slightly faster. From scale 1, its initial build took 15 to 25% longer, and its incremental build 10 to 22% longer.
- **Incremental builds save time with both adapters**, as long as the incremental model filters on a value rather than a subquery, see below.
- **Memory use is close.** dbt-polars used 1.4 to 1.6 times as much memory up to scale 2, and less than dbt-duckdb at scale 4.
- **dbt-polars' output is about a third larger.** dbt-polars writes Delta tables, which keep the files of earlier versions until you vacuum them. dbt-duckdb writes tables to a DuckDB database file.

### What the benchmark changed in dbt-polars

The first runs of this benchmark found three slow spots in dbt-polars, that apply to any project:

- **Date macros**: `datediff`, `date_trunc` and `dateadd` parsed dates with a string to date cast, which Polars runs with an inferred format. That was slow, and kept Polars from pushing filters down past these expressions. They now parse with an explicit format. This sped up the models that use them up to two times.
- **Incremental filters**: the usual `where order_date > (select max(order_date) from {{ this }})` filters only after the whole query has run. At scale 4, that took 6 GB of memory to select 330k new rows, and the incremental build ran out of memory. Looking up the date with `run_query` first lets Polars push the filter down to the sources: 0.9 seconds and 0.6 GB.
- **Delta merge**: the keys of new orders are spread over the whole table, so delta-rs' merge read and joined all 24M existing rows, and ran out of memory. A merge condition on the order date, through `incremental_predicates`, limits it to the rows of recent dates: 0.4 seconds and 0.5 GB.

The [performance guide](performance.md) explains the last two. dbt-duckdb didn't need either: DuckDB pushes the result of the subquery down to the scans, and its merge works on the database's own storage.

This is one workload on one machine. It doesn't cover Python models, remote storage or data that doesn't fit in memory. Run the benchmark with your own scale and hardware, or better, run your own project on both adapters.

## Choosing an adapter

Performance is rarely what decides between both adapters. The differences in features matter more.

| | dbt-polars | dbt-duckdb |
|---|---|---|
| Engine | Polars | DuckDB |
| Where tables are stored | Delta or Iceberg tables in a [catalog](connecting-to-a-catalog.md): local disk, Azure, S3, Databricks Unity Catalog, Microsoft Fabric, Snowflake Horizon or any Iceberg catalog | A DuckDB database file, MotherDuck, or files written by its external materialization |
| Python models | First class Polars LazyFrames, optimized together with the rest of the query. Python models can be ephemeral and can have contracts, unit tests and Python data tests | Supported, and can return a DuckDB relation, a Polars or pandas DataFrame or an Arrow table |
| SQL dialect | Polars SQL, a narrower dialect. See [dbt compatibility](../dbt-compatibility.md) for the unsupported macros and package functions | DuckDB SQL, a broad dialect |
| Views | Not supported, as there is no database to hold them | Supported |
| Maturity | Beta | Widely used, with a large community |

Choose **dbt-polars** when:

- Your transformations are mostly in Python, or your team already knows Polars.
- You want to write open table formats to a lakehouse, such as Databricks, Fabric or Snowflake, without paying for their compute.
- You need ephemeral Python models, or Python data tests.

Choose **dbt-duckdb** when:

- Your project is mostly SQL and uses functions or dbt packages that Polars SQL doesn't support.
- You need views, or want to query the results in a DuckDB database or in MotherDuck.

## Read more

* [Performance](performance.md): how to write efficient dbt-polars models.
* [dbt compatibility](../dbt-compatibility.md): the dbt features, macros and packages that dbt-polars supports.
