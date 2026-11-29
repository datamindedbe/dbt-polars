"""An incremental merge into a Delta table, run through dbt as a model folds
batches of files, and the memory a large new batch takes (#68)."""

import tempfile
import threading
import time
from pathlib import Path

import polars as pl
import pyarrow as pa
import pytest
from dbt.tests.util import get_connection, run_dbt
from deltalake import DeltaTable, write_deltalake

from dbt.adapters.polars.testing.mixin import PolarsTestMixin
from dbt.adapters.polars.testing.utils import resolve_relation

_MODEL = """\
import polars as pl

def model(dbt, _):
    dbt.config(materialized="incremental", unique_key=["file", "row"],
               incremental_strategy="merge")
    return pl.scan_parquet("{source}")
"""


def _batch(file: str, rows: int, value: str) -> pl.DataFrame:
    return pl.DataFrame(
        {
            "file": pl.repeat(file, rows, eager=True),
            "row": pl.arange(0, rows, eager=True),
            "value": pl.repeat(value, rows, eager=True),
        }
    )


def _table_uri(project, name: str) -> str:
    with get_connection(project.adapter):
        relation = resolve_relation(project.adapter, name)
        return project.adapter.get_storage_catalog(relation.database).get_uri(relation)


def _operations(uri: str) -> list[str]:
    return [c["operation"] for c in reversed(list(DeltaTable(uri).history()))]


@pytest.mark.require_configs("default")
@pytest.mark.skip_profiles("iceberg")
class TestIncrementalMergeDelta(PolarsTestMixin):
    @pytest.fixture(scope="class")
    def source(self, tmp_path_factory):
        return str(tmp_path_factory.mktemp("batches") / "batch.parquet")

    @pytest.fixture(scope="class")
    def models(self, source):
        return {"fact.py": _MODEL.format(source=source)}

    def test_batches_fold_and_a_corrected_batch_updates(self, project, source):
        _batch("f0", 100_000, "v0").write_parquet(source)
        run_dbt(["run"])
        uri = _table_uri(project, "fact")

        for f in ("f1", "f2", "f3"):
            _batch(f, 100_000, "v0").write_parquet(source)
            run_dbt(["run"])
        assert _operations(uri)[-3:] == ["MERGE", "MERGE", "MERGE"]

        # f2 again, corrected, plus a new file: a merge.
        pl.concat([_batch("f2", 100_000, "v1"), _batch("f4", 10, "v0")]).write_parquet(
            source
        )
        run_dbt(["run"])
        assert _operations(uri)[-1] == "MERGE"

        table = pl.read_delta(uri)
        assert table.height == 400_010
        assert table.select(pl.struct("file", "row").is_unique().all()).item()
        by_file = dict(
            table.group_by("file").agg(pl.col("value").unique().sort()).iter_rows()
        )
        assert by_file["f2"] == ["v1"] and by_file["f1"] == ["v0"]


# ---- memory -----------------------------------------------------------------------

# 20M new rows merged into a small table. With streamed_exec=False delta-rs reuses
# the collected source: CI measured 0.7-1.3 GB; the bound catches a second copy.
_BIG_ROWS = 20_000_000
_MEMORY_THRESHOLD_BYTES = int(1.75 * 1024**3)


def _rss() -> int:
    for line in Path("/proc/self/status").read_text().splitlines():
        if line.startswith("VmRSS:"):
            return int(line.split()[1]) * 1024
    raise OSError("VmRSS not found")


def _peak_delta(run) -> int:
    baseline = _rss()
    peak = [baseline]
    stop = threading.Event()

    def monitor():
        while not stop.is_set():
            peak[0] = max(peak[0], _rss())
            time.sleep(0.02)

    t = threading.Thread(target=monitor, daemon=True)
    t.start()
    try:
        run()
    finally:
        stop.set()
        t.join()
    return peak[0] - baseline


@pytest.mark.require_configs("default")
@pytest.mark.skip_profiles("iceberg")
class TestIncrementalMergeDeltaMemory(PolarsTestMixin):
    @pytest.fixture(scope="class")
    def source(self, tmp_path_factory):
        return str(tmp_path_factory.mktemp("big") / "batch.parquet")

    @pytest.fixture(scope="class")
    def models(self, source):
        return {"fact.py": _MODEL.format(source=source)}

    def test_a_large_new_batch_merges_in_bounded_memory(self, project, source):
        if not Path("/proc/self/status").exists():
            pytest.skip("Memory monitoring requires /proc/self/status (Linux only)")
        _batch("f0", 10, "v0").write_parquet(source)
        run_dbt(["run"])
        uri = _table_uri(project, "fact")
        _batch("f1", _BIG_ROWS, "v0").write_parquet(source)
        with tempfile.TemporaryDirectory() as warm:  # delta-rs' thread pool, up front
            write_deltalake(warm, pa.table({"x": [1]}), mode="overwrite")

        grown = _peak_delta(lambda: run_dbt(["run"]))

        assert _operations(uri)[-1] == "MERGE"
        assert pl.scan_delta(uri).select(pl.len()).collect().item() == _BIG_ROWS + 10
        assert grown < _MEMORY_THRESHOLD_BYTES, (
            f"peak memory grew {grown // 2**20} MB, over "
            f"{_MEMORY_THRESHOLD_BYTES // 2**20} MB"
        )
