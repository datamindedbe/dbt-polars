import polars as pl
import pytest
from dbt.cli.main import cli
from dbt.tests.util import run_dbt, run_dbt_and_capture

from dbt.adapters.polars.testing.mixin import PolarsTestMixin
from dbt.adapters.polars.testing.utils import polars_read_relation

pytestmark = [
    pytest.mark.require_profiles("iceberg"),
    pytest.mark.skipif(
        not hasattr(pl.SQLContext, "register_catalog"),
        reason="Iceberg SQL hooks require Polars >= 2.2",
    ),
]

run_operation_supports_sql = any(
    param.name == "sql" for param in cli.commands["run-operation"].params
)


class TestIcebergPostHookInsertAndCacheInvalidation(PolarsTestMixin):
    @pytest.fixture(scope="class")
    def models(self):
        return {
            "processed_files.sql": (
                "{{ config(\n"
                "    materialized='incremental',\n"
                "    incremental_strategy='append',\n"
                ") }}\n"
                "select 'init' as model, 'seed.csv' as csv_filename\n"
                "{% if is_incremental() %}where 1 = 0{% endif %}\n"
            ),
            "my_fact.sql": (
                "{{ config(\n"
                "    materialized='incremental',\n"
                "    incremental_strategy='merge',\n"
                "    unique_key='id',\n"
                "    post_hook=\"INSERT INTO {{ ref('processed_files') }} "
                "(model, csv_filename) VALUES ('my_fact', 'file_001')\",\n"
                ") }}\n"
                "select 1 as id\n"
            ),
            "downstream_audit.sql": (
                "-- depends_on: {{ ref('my_fact') }}\n"
                "{{ config(materialized='table') }}\n"
                "select model, csv_filename from {{ ref('processed_files') }}\n"
            ),
        }

    def test_post_hook_insert_is_visible_to_downstream_model(self, project):
        run_dbt(["run"])
        rows = polars_read_relation(
            project.adapter,
            "downstream_audit",
            ["model", "csv_filename"],
            order_by="model",
        )
        assert rows == [("init", "seed.csv"), ("my_fact", "file_001")]

        # Second incremental run appends another watermark row
        run_dbt(["run"])
        rows = polars_read_relation(
            project.adapter,
            "processed_files",
            ["model", "csv_filename"],
            order_by="model",
        )
        assert sorted(rows) == [
            ("init", "seed.csv"),
            ("my_fact", "file_001"),
            ("my_fact", "file_001"),
        ]


class TestIcebergDmlHooks(PolarsTestMixin):
    @pytest.fixture(scope="class")
    def models(self):
        return {
            "items.sql": (
                "{{ config(materialized='table') }}\n"
                "select 1 as id, 'a' as label\n"
                "union all select 2 as id, 'b' as label\n"
                "union all select 3 as id, 'c' as label\n"
            ),
            "dml_runner.sql": (
                "{{ config(\n"
                "    materialized='table',\n"
                "    pre_hook=[\n"
                '        "-- comment-only hook",\n'
                "        \"UPDATE {{ ref('items') }} "
                "SET label = 'updated' WHERE id = 1\",\n"
                "    ],\n"
                "    post_hook=\"DELETE FROM {{ ref('items') }} WHERE id = 2; "
                "MERGE INTO {{ ref('items') }} AS t "
                "USING ("
                "SELECT 3 AS id, 'merged' AS label "
                "UNION ALL SELECT 4 AS id, 'inserted' AS label"
                ") AS s "
                "ON t.id = s.id "
                "WHEN MATCHED THEN UPDATE SET label = s.label "
                'WHEN NOT MATCHED THEN INSERT (id, label) VALUES (s.id, s.label);"\n'
                ") }}\n"
                "select id from {{ ref('items') }}\n"
            ),
        }

    def test_update_delete_merge_and_comment_hooks(self, project):
        run_dbt(["run"])
        rows = polars_read_relation(
            project.adapter, "items", ["id", "label"], order_by="id"
        )
        assert rows == [(1, "updated"), (3, "merged"), (4, "inserted")]


class TestIcebergOnRunHooksAndStatements(PolarsTestMixin):
    @pytest.fixture(scope="class")
    def models(self):
        return {
            "run_audit.sql": (
                "{{ config(\n"
                "    materialized='incremental',\n"
                "    incremental_strategy='append',\n"
                ") }}\n"
                "select 'init' as phase\n"
                "{% if is_incremental() %}where 1 = 0{% endif %}\n"
            ),
        }

    @pytest.fixture(scope="class")
    def macros(self):
        return {
            "insert_phase.sql": (
                "{% macro insert_phase() %}\n"
                "  {% call statement('insert_phase') %}\n"
                "    INSERT INTO {{ ref('run_audit') }} (phase) VALUES ('statement')\n"
                "  {% endcall %}\n"
                "{% endmacro %}\n"
            ),
        }

    @pytest.fixture(scope="class")
    def project_config_update(self):
        return {
            "on-run-start": ["SELECT 1"],
            "on-run-end": [
                "{% if execute and flags.WHICH == 'run' %}"
                "INSERT INTO {{ target.schema }}.run_audit (phase) "
                "VALUES ('on_run_end')"
                "{% endif %}"
            ],
        }

    def test_on_run_hooks_and_statement(self, project):
        run_dbt(["run"])
        rows = polars_read_relation(
            project.adapter, "run_audit", ["phase"], order_by="phase"
        )
        assert rows == [("init",), ("on_run_end",)]

        run_dbt(["run-operation", "insert_phase"])
        rows = polars_read_relation(
            project.adapter, "run_audit", ["phase"], order_by="phase"
        )
        assert rows == [("init",), ("on_run_end",), ("statement",)]

        if run_operation_supports_sql:
            inline_sql = (
                f"INSERT INTO {project.test_schema}.run_audit (phase) VALUES ('inline')"
            )
            run_dbt(["run-operation", "--sql", inline_sql])
            rows = polars_read_relation(
                project.adapter, "run_audit", ["phase"], order_by="phase"
            )
            assert rows == [("init",), ("inline",), ("on_run_end",), ("statement",)]


class TestIcebergUnsupportedSqlHookFails(PolarsTestMixin):
    @pytest.fixture(scope="class")
    def models(self):
        return {"my_model.sql": "{{ config(materialized='table') }}\nselect 1 as id"}

    @pytest.fixture(scope="class")
    def project_config_update(self):
        return {"on-run-start": ["vacuum"]}

    def test_unsupported_sql_fails(self, project):
        run_dbt(["run"], expect_pass=False)


class TestIcebergRunQueryCallProcedure(PolarsTestMixin):
    @pytest.fixture(scope="class")
    def models(self):
        return {
            "events.sql": (
                "{{ config(\n"
                "    materialized='incremental',\n"
                "    incremental_strategy='append',\n"
                ") }}\n"
                "select 1 as id\n"
            ),
        }

    @pytest.fixture(scope="class")
    def macros(self):
        return {
            "compact_events.sql": (
                "{% macro compact_events() %}\n"
                '  {% set stmt = "CALL primary.system.rewrite_data_files(table => \'" '
                '~ target.schema ~ ".events\')" %}\n'
                "  {% set res = run_query(stmt) %}\n"
                '  {% do log("compacted rows: " ~ (res.rows | length), info=True) %}\n'
                "{% endmacro %}\n"
            ),
        }

    def test_run_query_executes_iceberg_call_procedure(self, project):
        # Two runs create multiple data files to compact
        run_dbt(["run"])
        run_dbt(["run"])
        _, log_output = run_dbt_and_capture(["run-operation", "compact_events"])
        assert "compacted rows: 1" in log_output

        rows = polars_read_relation(project.adapter, "events", ["id"])
        assert rows == [(1,), (1,)]
