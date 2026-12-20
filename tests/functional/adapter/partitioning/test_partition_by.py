import pytest
from dbt.artifacts.schemas.results import RunStatus
from dbt.tests.util import run_dbt, write_file

from dbt.adapters.polars.testing.data_operations import (
    BasePartitionByIncremental,
    BasePartitionByIncrementalGuard,
    BasePartitionBySeed,
    BasePartitionByTable,
    BasePartitionByTableRepartition,
)
from dbt.adapters.polars.testing.data_operations.partitioning import (
    models__partitioned_table_sql,
)
from dbt.adapters.polars.testing.mixin import PolarsTestMixin
from dbt.adapters.polars.testing.utils import (
    polars_read_relation,
    polars_relation_partition_columns,
)

models__partition_missing_column_sql = """
{{ config(materialized='table', partition_by=['does_not_exist']) }}
select 1 as id
"""


@pytest.mark.require_configs("default")
class TestPartitionByTable(BasePartitionByTable):
    pass


@pytest.mark.require_configs("default")
class TestPartitionByTableRepartition(BasePartitionByTableRepartition):
    pass


@pytest.mark.require_configs("default")
class TestPartitionByIncremental(BasePartitionByIncremental):
    pass


@pytest.mark.require_configs("default")
class TestPartitionByIncrementalGuard(BasePartitionByIncrementalGuard):
    pass


class TestPartitionBySeed(BasePartitionBySeed):
    pass


@pytest.mark.require_configs("csv", "parquet", "ndjson")
class TestPartitionByFileFormatError(PolarsTestMixin):
    @pytest.fixture(scope="class")
    def models(self):
        return {"partitioned_table.sql": models__partitioned_table_sql}

    def test__partition_by_unsupported_for_file_format(self, project):
        results = run_dbt(["run"], expect_pass=False)
        assert results[0].status == RunStatus.Error
        assert "partition_by" in results[0].message
        assert "delta" in results[0].message


@pytest.mark.require_profiles("iceberg")
class TestPartitionByMissingColumn(PolarsTestMixin):
    @pytest.fixture(scope="class")
    def models(self):
        return {"partition_missing_column.sql": models__partition_missing_column_sql}

    def test__partition_by_missing_column_errors(self, project):
        results = run_dbt(["run"], expect_pass=False)
        assert results[0].status == RunStatus.Error
        assert "does_not_exist" in results[0].message


transform_partition_by = [
    "color",
    {"column": "ordered_at", "transform": "day"},
    {"column": "id", "transform": "bucket[4]"},
]

models__transform_partitions_sql = """
{{{{ config(materialized='{materialized}', partition_by={partition_by}) }}}}
select 1 as id, 'blue' as color, cast('2026-01-01 08:00:00' as timestamp) as ordered_at
union all
select 2 as id, 'red' as color, cast('2026-01-02 09:00:00' as timestamp) as ordered_at
"""


single_transform_partition_by = {"column": "ordered_at", "transform": "day"}


def transform_partitions_model(materialized: str, partition_by: list | dict) -> str:
    return models__transform_partitions_sql.format(
        materialized=materialized, partition_by=partition_by
    )


@pytest.mark.require_profiles("iceberg", "snowflake", "databricks", "fabric")
@pytest.mark.require_configs("default", "table_format_iceberg")
class TestPartitionByTransforms(PolarsTestMixin):
    @pytest.fixture(scope="class")
    def models(self):
        return {
            "transform_table.sql": transform_partitions_model(
                "table", transform_partition_by
            ),
            "transform_incremental.sql": transform_partitions_model(
                "incremental", transform_partition_by
            ),
            "single_transform.sql": transform_partitions_model(
                "incremental", single_transform_partition_by
            ),
        }

    def test__partition_by_transforms(self, request, project):
        options = request.config.option
        if options.profile in ("databricks", "fabric") and (
            options.config_preset != "table_format_iceberg"
        ):
            pytest.skip("partition transforms need Iceberg tables")
        run_dbt(["run"])
        run_dbt(["run"])
        for name in ["transform_table", "transform_incremental"]:
            assert (
                polars_relation_partition_columns(project.adapter, name)
                == transform_partition_by
            )
        assert polars_relation_partition_columns(
            project.adapter, "single_transform"
        ) == [single_transform_partition_by]
        rows = polars_read_relation(
            project.adapter, "transform_incremental", ["id", "color"], order_by="id"
        )
        assert rows == [(1, "blue"), (1, "blue"), (2, "red"), (2, "red")]

        month_partition_by = [{"column": "ordered_at", "transform": "month"}]
        write_file(
            transform_partitions_model("incremental", month_partition_by),
            project.project_root,
            "models",
            "transform_incremental.sql",
        )
        results = run_dbt(["run"], expect_pass=False)
        assert {r.node.name: r.status for r in results}[
            "transform_incremental"
        ] == RunStatus.Error

        run_dbt(["run", "--full-refresh", "--select", "transform_incremental"])
        assert (
            polars_relation_partition_columns(project.adapter, "transform_incremental")
            == month_partition_by
        )
