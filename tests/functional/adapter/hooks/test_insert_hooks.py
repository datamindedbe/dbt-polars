import pytest
from dbt.tests.util import run_dbt, run_dbt_and_capture

from dbt.adapters.polars.testing.mixin import PolarsTestMixin
from dbt.adapters.polars.testing.utils import polars_read_relation

processed_files_sql = """
{{ config(materialized='incremental', file_format=var('file_format', none)) }}
select
  cast(null as varchar) as model,
  cast(null as varchar) as csv_filename,
  cast(null as timestamptz) as processed_at
limit 0
"""

processed_files = "{{ ref('processed_files') }}"

orders_sql = (
    "-- depends_on: {{ ref('processed_files') }}\n"
    "{{ config(materialized='table', post_hook=["
    f'"INSERT INTO {processed_files} (model, csv_filename, processed_at) '
    "SELECT '{{ this.identifier }}', p, CAST(now() AS TIMESTAMPTZ) "
    "FROM (VALUES ('a.csv'), ('b.csv')) "
    'AS t(p)", '
    f'"INSERT INTO {processed_files} VALUES '
    "('all_columns', 'c.csv', CAST('2026-12-12 00:00:00+00' AS TIMESTAMPTZ))\", "
    f"\"INSERT INTO {processed_files} (model) VALUES ('subset')\", "
    f'"INSERT INTO {processed_files} (model, csv_filename) '
    "SELECT 'from_this', CAST(id AS VARCHAR) FROM {{ this }}\""
    "]) }}\n"
    "select 1 as id\n"
)

on_run_end_insert = (
    "INSERT INTO {{ target.schema }}.processed_files (model) VALUES ('on-run-end')"
)


def hook_model(hook: str) -> str:
    return (
        "-- depends_on: {{ ref('processed_files') }}\n"
        f'{{{{ config(materialized="table", post_hook="{hook}") }}}}\n'
        "select 1 as id\n"
    )


class InsertInHooks(PolarsTestMixin):
    @pytest.fixture(scope="class")
    def models(self):
        return {"processed_files.sql": processed_files_sql, "orders.sql": orders_sql}

    @pytest.fixture(scope="class")
    def project_config_update(self):
        return {"on-run-end": [on_run_end_insert]}

    def test_insert_in_hooks(self, project):
        run_dbt(["run"])

        rows = polars_read_relation(
            project.adapter,
            "processed_files",
            ["model", "csv_filename"],
            order_by=["model", "csv_filename"],
        )
        assert rows == [
            ("all_columns", "c.csv"),
            ("from_this", "1"),
            ("on-run-end", None),
            ("orders", "a.csv"),
            ("orders", "b.csv"),
            ("subset", None),
        ]
        with_time = polars_read_relation(
            project.adapter, "processed_files", ["model", "processed_at"]
        )
        assert sorted(model for model, at in with_time if at is not None) == [
            "all_columns",
            "orders",
            "orders",
        ]


@pytest.mark.require_configs("default", "table_format_iceberg")
class TestInsertInHooks(InsertInHooks):
    pass


@pytest.mark.require_profiles("local")
@pytest.mark.require_configs("default")
class TestInsertInHooksIntoParquet(InsertInHooks):
    @pytest.fixture(scope="class")
    def project_config_update(self):
        return {
            "on-run-end": [on_run_end_insert],
            "vars": {"file_format": "parquet"},
        }


@pytest.mark.require_profiles("local")
@pytest.mark.require_configs("default")
class TestInsertInHooksErrors(PolarsTestMixin):
    @pytest.fixture(scope="class")
    def models(self):
        return {
            "processed_files.sql": processed_files_sql,
            "not_built.sql": "select 1 as id",
            "select_hook.sql": hook_model("SELECT 1"),
            "column_count.sql": hook_model(
                f"INSERT INTO {processed_files} (model, csv_filename) VALUES ('x')"
            ),
            "outside_project.sql": hook_model(
                "INSERT INTO {{ target.schema }}.no_such_table VALUES (1)"
            ),
            "into_not_built.sql": hook_model(
                "INSERT INTO {{ ref('not_built') }} VALUES (1)"
            ),
        }

    @pytest.fixture(scope="class", autouse=True)
    def build_processed_files(self, project):
        run_dbt(["run", "--select", "processed_files"])

    @pytest.mark.parametrize(
        "model, message",
        [
            ("select_hook", "doesn't support SELECT statements in hooks"),
            ("column_count", "names 2 column(s), but its query returns 1"),
            ("outside_project", "is not a model, seed, snapshot or source"),
            ("into_not_built", "the table doesn't exist yet"),
        ],
    )
    def test_insert_error(self, project, model, message):
        _, log_output = run_dbt_and_capture(
            ["run", "--select", model], expect_pass=False
        )
        assert message in log_output
