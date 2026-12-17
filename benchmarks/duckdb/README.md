# dbt-polars vs dbt-duckdb benchmark

A reproducible comparison of dbt-polars and [dbt-duckdb](https://github.com/duckdb/dbt-duckdb) on the same dbt project and the same data. The results and a discussion of the tradeoffs are in the documentation: [Comparison with dbt-duckdb](https://datamindedbe.github.io/dbt-polars/guides/duckdb-comparison).

## What it runs

The input is the official [TPC-H](https://www.tpc.org/tpch/) data, the eight tables as Parquet files, written by [tpchgen-cli](https://github.com/clflushopt/tpchgen-rs) 4.0.0 through `uvx`. Scale factor 1 has 150k customers, 200k parts, 10k suppliers, 1.5M orders and about 6M line items.

[`project/`](project) is a layered dbt project, in the style of the jaffle shop, with one profile per adapter. Both adapters run the exact same SQL:

| Layer | Models | Materialization | What they do |
|---|---|---|---|
| Staging | `stg_regions`, `stg_nations`, `stg_suppliers`, `stg_customers`, `stg_parts`, `stg_part_suppliers`, `stg_orders`, `stg_line_items` | ephemeral | Rename and cast the columns of the eight source tables. `stg_orders` only keeps the orders up to the `load_until` variable |
| Intermediate | `int_nations`, `int_line_items` | ephemeral | Add regions to nations. Join line items with orders and part suppliers, and derive revenue, margin and delivery metrics |
| Core marts | `fct_line_items` | incremental (merge) | One row per line item. Later runs only add the orders after the last loaded order date |
| | `fct_orders`, `dim_customers`, `dim_suppliers`, `dim_parts` | table | Facts and dimensions, with lifetime metrics, value tiers and window function ranks |
| Reporting | `rpt_monthly_revenue_by_region`, `rpt_shipping_performance`, `rpt_customer_cohorts`, `rpt_customer_segments`, `rpt_supplier_rankings`, `rpt_brand_performance` | table | Reports built on the marts |
| | `rpt_yearly_kpis` | table | Yearly KPIs that combine three of the reports |

The longest chain has seven models, five of them tables: `stg_line_items` → `int_line_items` → `fct_line_items` → `fct_orders` → `dim_customers` → `rpt_customer_cohorts` → `rpt_yearly_kpis`. 19 data tests (unique, not_null, accepted_values, relationships and two singular tests, including a revenue reconciliation across the layers) run as part of `dbt build`.

[`run.py`](run.py) writes the data for each scale, and then runs the project several times per adapter. Each run starts from empty outputs and has two phases, each a `dbt build` in a new process:

1. **Initial build**: builds everything with the orders up to 1998-06-30, through the `load_until` variable.
2. **Incremental build**: builds again with all orders. `fct_line_items` only merges the new line items, and the models downstream are rebuilt.

It reports:

- **Time**: the median wall time of each phase, including dbt start-up and parsing.
- **Peak memory**: the maximum resident memory (max RSS) of the dbt process, over all runs and phases.
- **Output**: the size of the tables on disk after the incremental build. dbt-polars writes Delta tables to the local catalog, which keep the files of earlier versions. dbt-duckdb writes to a DuckDB database file.

Afterwards, it checks that both adapters produced the same 12 tables. At scales up to 0.5, it compares all rows. At larger scales, it compares the row count and the sum of every numeric column, so that the check fits in memory.

## Running it

From the root of the repository, with [uv](https://docs.astral.sh/uv/). The script declares its dependencies in a [PEP 723](https://peps.python.org/pep-0723/) header, with the dbt-polars of your checkout, and locks them in `run.py.lock`. uv runs it with Python 3.13, the latest version dbt-polars supports:

```bash
uv run benchmarks/duckdb/run.py --scale 1 2 4
```

Options:

| Option | Default | Description |
|---|---|---|
| `--scale` | `1` | One or more scale factors |
| `--runs` | `3` | Measured runs per adapter and scale |
| `--adapters` | `polars duckdb` | Adapters to run |
| `--threads` | `1` | dbt `threads` for both adapters |
| `--data` | `benchmarks/duckdb/data` | Folder for the input data and the outputs |
| `--json` | | Also write the results to a JSON file |
| `--skip-verify` | | Don't compare the tables of both adapters |

Both adapters run with their default settings. Polars and DuckDB both use all CPU cores within a single model.

You can also run the project by hand, after generating the data:

```bash
uvx tpchgen-cli@4.0.0 parquet --scale-factor 1 --parts 1 --output-dir benchmarks/duckdb/data/raw
cd benchmarks/duckdb/project
export BENCH_DATA=$PWD/../data
mkdir -p $BENCH_DATA/duckdb
uv run --with dbt-duckdb dbt build --profiles-dir . --target polars --vars '{load_until: "1998-06-30"}'
uv run --with dbt-duckdb dbt build --profiles-dir . --target polars
```

Use `--target duckdb` to run the same project on dbt-duckdb.

## Caveats

- Results depend on the hardware, the versions and the shape of the workload. Run the benchmark on your own machine and data before drawing conclusions.
- The workload only uses SQL that both adapters support. It doesn't cover Python models or reading from remote storage.
- Window function ranks only order on exact values, so that both engines give the same results. Decimal results are compared after a cast to double.
- Peak memory is the max RSS of the dbt process, which includes the Python interpreter and dbt itself (about 200 to 300 MB).
