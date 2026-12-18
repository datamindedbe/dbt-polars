import pytest
from dbt.tests.util import run_dbt, run_dbt_and_capture

from dbt.adapters.polars.testing.mixin import PolarsTestMixin

merge_clauses_sql = """
{{ config(materialized='incremental', incremental_strategy='merge', unique_key='k',
          merge_clauses={'when_matched': [{'action': 'do_nothing'}]}) }}
select 1 as k
"""

unknown_key_python = """
def model(dbt, session):
    dbt.config(materialized="table", foo="bar")
    return dbt.ref("upstream")
"""

known_keys_sql = """
{{ config(materialized='table', write_mode='lazy', meta={'owner': 'data-team'}) }}
select 1 as k
"""


class TestUnknownSqlModelConfigFails(PolarsTestMixin):
    @pytest.fixture(scope="class")
    def models(self):
        return {"my_model.sql": merge_clauses_sql}

    def test_unknown_sql_model_config_fails(self, project):
        _, log_output = run_dbt_and_capture(["run"], expect_pass=False)
        assert "unsupported config key(s): merge_clauses" in log_output


class TestUnknownPythonModelConfigFails(PolarsTestMixin):
    @pytest.fixture(scope="class")
    def models(self):
        return {
            "upstream.sql": "select 1 as k",
            "my_model.py": unknown_key_python,
        }

    def test_unknown_python_model_config_fails(self, project):
        _, log_output = run_dbt_and_capture(["run"], expect_pass=False)
        assert "unsupported config key(s): foo" in log_output


class TestKnownModelConfigPasses(PolarsTestMixin):
    @pytest.fixture(scope="class")
    def models(self):
        return {"my_model.sql": known_keys_sql}

    def test_known_model_config_passes(self, project):
        run_dbt(["run"])


class TestIgnoredModelConfigs(PolarsTestMixin):
    """A project that also runs on dbt-trino sets keys dbt-polars doesn't know."""

    @pytest.fixture(scope="class")
    def dbt_profile_target(self, dbt_profile_target):
        return {**dbt_profile_target, "ignored_model_configs": ["on_table_exists"]}

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "ignored.sql": "{{ config(on_table_exists='replace') }} select 1 as k",
            "unknown.sql": "{{ config(foo='bar') }} select 1 as k",
        }

    def test_only_listed_configs_are_ignored(self, project):
        run_dbt(["run", "--select", "ignored"])
        _, log_output = run_dbt_and_capture(
            ["run", "--select", "unknown"], expect_pass=False
        )
        assert "unsupported config key(s): foo" in log_output
