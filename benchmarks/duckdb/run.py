# /// script
# requires-python = "==3.13.*"
# dependencies = [
#     "dbt-core",
#     "dbt-duckdb",
#     "dbt-polars",
#     "dbt-polars-catalog-local",
#     "duckdb",
#     "polars",
# ]
#
# [tool.uv]
# # dbt's namespace packages need a compat editable install, as in the root pyproject.toml
# config-settings = { editable_mode = "compat" }
#
# [tool.uv.sources]
# dbt-polars = { path = "../..", editable = true }
# dbt-polars-catalog-local = { path = "../../catalogs/dbt-polars-catalog-local", editable = true }
# ///
"""Benchmark dbt-polars against dbt-duckdb on the same dbt project and data.

The input is TPC-H data, generated as Parquet files with tpchgen-cli.
Each run has two phases, each a `dbt build` in a fresh process:

1. initial: build all models and tests from empty outputs, with orders up to
   LOAD_UNTIL.
2. incremental: build again with all orders. The incremental fact table only
   adds the new line items; the other models are rebuilt from it.

The script reports the median wall time of each phase, the peak memory (max
RSS) of the dbt process and the size of the outputs. It then checks that both
adapters produced the same tables.

Run from the repository root:

    uv run benchmarks/duckdb/run.py --scale 1

The dependencies, including the dbt-polars of this repository, are declared in the
script's PEP 723 header and locked in run.py.lock.
"""

import argparse
import importlib.metadata
import json
import math
import os
import platform
import shutil
import statistics
import subprocess
import sys
from pathlib import Path

import polars as pl
from polars.testing import assert_frame_equal

HERE = Path(__file__).parent
TPCHGEN = "tpchgen-cli@4.0.0"
# Above this scale, the tables are compared by row count and column sums, as all
# rows of both adapters don't fit in memory.
FULL_COMPARE_MAX_SCALE = 0.5
PROJECT = HERE / "project"
NUMERIC_DUCKDB_TYPES = {
    "TINYINT", "SMALLINT", "INTEGER", "BIGINT", "HUGEINT",
    "UTINYINT", "USMALLINT", "UINTEGER", "UBIGINT", "UHUGEINT",
    "FLOAT", "DOUBLE", "DECIMAL",
}  # fmt: skip
TABLES = [
    "fct_line_items",
    "fct_orders",
    "dim_customers",
    "dim_suppliers",
    "dim_parts",
    "rpt_monthly_revenue_by_region",
    "rpt_shipping_performance",
    "rpt_customer_cohorts",
    "rpt_customer_segments",
    "rpt_supplier_rankings",
    "rpt_brand_performance",
    "rpt_yearly_kpis",
]
# The initial build loads the orders up to this date; the incremental build the rest
LOAD_UNTIL = "1998-06-30"
PHASES = {
    "initial": ["--vars", json.dumps({"load_until": LOAD_UNTIL})],
    "incremental": [],
}

# Runs a command and reports its wall time and the peak RSS of the process.
# A separate process per run, so ru_maxrss only covers that run.
MEASURE = """
import json, resource, subprocess, sys, time
start = time.perf_counter()
returncode = subprocess.run(sys.argv[1:], stdout=subprocess.DEVNULL).returncode
seconds = time.perf_counter() - start
max_rss_kb = resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss
print(json.dumps(dict(seconds=seconds, max_rss_kb=max_rss_kb, returncode=returncode)))
"""


def generate_data(scale: float, output: Path) -> None:
    """Write the TPC-H tables to output/<table>/<table>.1.parquet."""
    shutil.rmtree(output, ignore_errors=True)
    subprocess.run(
        ["uvx", TPCHGEN, "parquet", "--scale-factor", f"{scale:g}"]
        + ["--parts", "1", "--output-dir", str(output)],
        check=True,
    )


def dbt_command(adapter: str, *args: str) -> list[str]:
    dbt = Path(sys.executable).parent / "dbt"
    return [
        str(dbt),
        *args,
        "--project-dir", str(PROJECT),
        "--profiles-dir", str(PROJECT),
        "--target", adapter,
        "--target-path", str(PROJECT / f"target_{adapter}"),
        "--log-path", str(PROJECT / f"logs_{adapter}"),
    ]  # fmt: skip


def output_path(data: Path, adapter: str) -> Path:
    return data / "main" if adapter == "polars" else data / "duckdb"


def clean_outputs(data: Path, adapter: str) -> None:
    path = output_path(data, adapter)
    shutil.rmtree(path, ignore_errors=True)
    if adapter == "duckdb":
        path.mkdir(parents=True)


def size_mb(path: Path) -> float:
    return sum(f.stat().st_size for f in path.rglob("*") if f.is_file()) / 1024**2


def measure(adapter: str, *args: str) -> dict:
    result = subprocess.run(
        [sys.executable, "-c", MEASURE, *dbt_command(adapter, "build", *args)],
        capture_output=True,
        text=True,
        check=True,
    )
    return json.loads(result.stdout)


def read_table(data: Path, adapter: str, table: str) -> pl.DataFrame:
    if adapter == "polars":
        return pl.read_delta(str(data / "main" / table))
    import duckdb

    path = str(data / "duckdb" / "benchmark.duckdb")
    with duckdb.connect(path, read_only=True) as conn:
        return conn.sql(f"select * from main.{table}").pl()


def normalize(df: pl.DataFrame) -> pl.DataFrame:
    """Cast to common types, so that only the values are compared."""
    casts = {}
    for name, dtype in df.schema.items():
        if dtype.is_numeric() and not dtype == pl.Boolean:
            casts[name] = pl.Float64
        elif isinstance(dtype, pl.Datetime):
            casts[name] = pl.Datetime("us")
    df = df.with_columns(
        pl.col(name).dt.replace_time_zone(None)
        for name, dtype in df.schema.items()
        if isinstance(dtype, pl.Datetime) and dtype.time_zone is not None
    )
    return df.cast(casts).sort(df.columns)


def verify_rows(data: Path) -> None:
    """Check that both adapters wrote the same rows. Holds the tables in memory."""
    for table in TABLES:
        polars_table = read_table(data, "polars", table)
        duckdb_table = read_table(data, "duckdb", table).select(polars_table.columns)
        assert_frame_equal(
            normalize(polars_table),
            normalize(duckdb_table),
            check_dtypes=False,
            rel_tol=1e-9,
            abs_tol=1e-6,
        )
        print(f"  {table}: same rows")


def fingerprint(data: Path, adapter: str, table: str) -> dict[str, float]:
    """The row count and the sum of each numeric column, computed out of core."""
    if adapter == "polars":
        lf = pl.scan_delta(str(data / "main" / table))
        numeric = [c for c, t in lf.collect_schema().items() if t.is_numeric()]
        sums = [pl.col(c).cast(pl.Float64).sum() for c in numeric]
        df = lf.select(pl.len().alias("rows"), *sums).collect(engine="streaming")
        return df.row(0, named=True)
    import duckdb

    path = str(data / "duckdb" / "benchmark.duckdb")
    with duckdb.connect(path, read_only=True) as conn:
        relation = conn.table(f"main.{table}")
        numeric = [
            c
            for c, t in zip(relation.columns, relation.dtypes)
            if str(t).split("(")[0] in NUMERIC_DUCKDB_TYPES
        ]
        sums = ", ".join(f'sum(cast("{c}" as double)) as "{c}"' for c in numeric)
        row = conn.sql(f"select count(*) as rows, {sums} from main.{table}")
        return dict(zip(row.columns, row.fetchall()[0]))


def verify_fingerprints(data: Path) -> None:
    for table in TABLES:
        expected = fingerprint(data, "polars", table)
        actual = fingerprint(data, "duckdb", table)
        if expected.keys() != actual.keys() or not all(
            math.isclose(expected[k], actual[k], rel_tol=1e-9) for k in expected
        ):
            sys.exit(f"{table} differs: {expected} != {actual}")
        print(f"  {table}: same row count and column sums")


def environment() -> dict:
    cpu = platform.processor()
    cpuinfo = Path("/proc/cpuinfo")
    if cpuinfo.exists():
        for line in cpuinfo.read_text().splitlines():
            if line.startswith("model name"):
                cpu = line.split(":", 1)[1].strip()
                break
    memory_gb = os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES") / 1024**3
    packages = ["dbt-core", "dbt-polars", "polars", "dbt-duckdb", "duckdb"]
    return {
        "tpchgen-cli": TPCHGEN.split("@")[1],
        "cpu": cpu,
        "cores": os.cpu_count(),
        "memory_gb": round(memory_gb, 1),
        "os": platform.platform(),
        "python": platform.python_version(),
        **{p: importlib.metadata.version(p) for p in packages},
    }


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--scale", type=float, nargs="+", default=[1.0])
    parser.add_argument("--runs", type=int, default=3)
    parser.add_argument("--adapters", nargs="+", default=["polars", "duckdb"])
    parser.add_argument("--threads", type=int, default=1, help="dbt threads")
    parser.add_argument("--data", type=Path, default=HERE / "data")
    parser.add_argument("--json", type=Path, help="Write the results to this file")
    parser.add_argument("--skip-verify", action="store_true")
    args = parser.parse_args()

    sys.stdout.reconfigure(line_buffering=True)  # type: ignore[union-attr]
    os.environ["BENCH_DATA"] = str(args.data.resolve())
    os.environ["BENCH_THREADS"] = str(args.threads)
    env = environment()
    print(json.dumps(env, indent=2))

    results = []
    for scale in sorted(args.scale):
        generate_data(scale, args.data / "raw")
        input_mb = size_mb(args.data / "raw")
        failed = False
        for adapter in args.adapters:
            # Warm-up: parse the project, so each measured run reuses partial parsing
            clean_outputs(args.data, adapter)
            subprocess.run(
                dbt_command(adapter, "parse"), check=True, stdout=subprocess.DEVNULL
            )
            runs = []
            for i in range(args.runs):
                clean_outputs(args.data, adapter)
                run = {}
                for phase, phase_args in PHASES.items():
                    run[phase] = measure(adapter, *phase_args)
                    if run[phase]["returncode"] != 0:
                        # -9: killed, usually by the out-of-memory killer
                        print(
                            f"scale {scale:g} {adapter} run {i + 1} {phase}: failed "
                            f"with code {run[phase]['returncode']} after "
                            f"{run[phase]['seconds']:.1f} s, see "
                            f"{PROJECT / f'logs_{adapter}' / 'dbt.log'}"
                        )
                        break
                    print(
                        f"scale {scale:g} {adapter} run {i + 1} {phase}: "
                        f"{run[phase]['seconds']:.1f} s, "
                        f"{run[phase]['max_rss_kb'] / 1024:.0f} MB peak RSS"
                    )
                runs.append(run)
                if any(r["returncode"] != 0 for r in run.values()):
                    break
            ok = all(
                len(r) == len(PHASES) and all(p["returncode"] == 0 for p in r.values())
                for r in runs
            )
            failed |= not ok
            phase_runs = {
                phase: [r[phase] for r in runs if phase in r] for phase in PHASES
            }
            results.append(
                {
                    "scale": scale,
                    "adapter": adapter,
                    "input_mb": round(input_mb, 1),
                    "ok": ok,
                    **{
                        f"{phase}_median_seconds": round(
                            statistics.median(p["seconds"] for p in phase_run), 2
                        )
                        if phase_run
                        else None
                        for phase, phase_run in phase_runs.items()
                    },
                    "peak_rss_mb": round(
                        max(p["max_rss_kb"] for r in runs for p in r.values()) / 1024
                    ),
                    "output_mb": round(size_mb(output_path(args.data, adapter)), 1),
                    "runs": runs,
                }
            )
        if args.skip_verify or failed or set(args.adapters) != {"polars", "duckdb"}:
            continue
        print(f"Comparing the tables of both adapters at scale {scale:g}:")
        if scale <= FULL_COMPARE_MAX_SCALE:
            verify_rows(args.data)
        else:
            verify_fingerprints(args.data)

    print()
    print(
        "| Scale | Adapter | Initial build (s) | Incremental build (s) "
        "| Peak memory (MB) | Output (MB) |"
    )
    print("|---|---|---|---|---|---|")
    for r in results:
        initial, incremental = (
            (
                f"{r['initial_median_seconds']:.1f}",
                f"{r['incremental_median_seconds']:.1f}",
            )
            if r["ok"]
            else ("failed", "failed")
        )
        print(
            f"| {r['scale']:g} | {r['adapter']} | {initial} | {incremental} "
            f"| {r['peak_rss_mb']} | {r['output_mb'] if r['ok'] else '-'} |"
        )
    if args.json:
        args.json.write_text(json.dumps({"environment": env, "results": results}))


if __name__ == "__main__":
    main()
