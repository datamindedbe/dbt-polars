"""An incremental merge into a Delta table, run through dbt as a model folds
batches of files: new batches are appended, a corrected one merges (#68)."""

import polars as pl
import pytest
from dbt.tests.util import get_connection, run_dbt
from deltalake import DeltaTable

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
        assert _operations(uri)[-3:] == ["WRITE", "WRITE", "WRITE"]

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
