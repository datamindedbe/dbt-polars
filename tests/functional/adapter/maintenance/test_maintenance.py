import pytest
from dbt.tests.util import run_dbt, run_dbt_and_capture

from dbt.adapters.polars.testing.mixin import PolarsTestMixin
from dbt.adapters.polars.testing.utils import polars_read_relation
from dbt.adapters.polars.utils import polars_version

orders_sql = """
{{ config(materialized='incremental', post_hook="{{ compact(this) }}") }}
select {{ var('id', 0) }} as id
"""

parquet_orders_sql = """
{{ config(materialized='table', file_format='parquet') }}
select 1 as id
"""

# Catalogs that expire snapshots and remove files of their Iceberg tables themselves
SELF_MAINTAINED_ICEBERG = ("snowflake", "databricks")


def iceberg_profile(options) -> str | None:
    """The profile, when the tables of this run are Iceberg tables."""
    if options.profile in ("iceberg", "snowflake"):
        return options.profile
    if options.config_preset == "table_format_iceberg":
        return options.profile
    return None


def vacuum(args: str, expect_pass: bool = True) -> str:
    _, log_output = run_dbt_and_capture(
        ["run-operation", "vacuum", "--args", args], expect_pass=expect_pass
    )
    return log_output


@pytest.mark.require_configs("default", "table_format_iceberg")
class TestMaintenance(PolarsTestMixin):
    @pytest.fixture(scope="class")
    def models(self):
        return {"orders.sql": orders_sql}

    def test_compact_and_vacuum(self, request, project):
        iceberg = iceberg_profile(request.config.option)
        if iceberg and polars_version() < (2, 2):
            pytest.skip("compact on Iceberg tables needs polars>=2.2")

        # Iceberg's binpack rewrites a partition from 5 small files on
        for i in range(6):
            _, log_output = run_dbt_and_capture(["run", "--vars", f"{{id: {i}}}"])
            assert "compact" in log_output and "rewrote" in log_output
        ids = polars_read_relation(project.adapter, "orders", ["id"], order_by="id")
        assert ids == [(i,) for i in range(6)]

        log_output = vacuum("{relation: orders, retention_hours: 0}", False)
        if iceberg in SELF_MAINTAINED_ICEBERG:
            assert "vacuum is not supported" in log_output
            return
        assert "force=true" in log_output

        log_output = vacuum("{relation: orders, retention_hours: 0, force: true}")
        assert "readers of a version older than 0 hours" in log_output
        ids = polars_read_relation(project.adapter, "orders", ["id"], order_by="id")
        assert ids == [(i,) for i in range(6)]

    def test_unknown_model_name(self, project):
        log_output = vacuum("{relation: no_such_model}", False)
        assert "No model, seed or snapshot named 'no_such_model'" in log_output


@pytest.mark.require_profiles("local")
@pytest.mark.require_configs("default")
class TestMaintenanceNeedsATableFormat(PolarsTestMixin):
    @pytest.fixture(scope="class")
    def models(self):
        return {"parquet_orders.sql": parquet_orders_sql}

    def test_compact_of_a_parquet_model_fails(self, project):
        run_dbt(["run"])
        _, log_output = run_dbt_and_capture(
            ["run-operation", "compact", "--args", "{relation: parquet_orders}"],
            expect_pass=False,
        )
        assert "compact is only supported for delta" in log_output
