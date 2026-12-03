import pytest
from dbt.tests.util import run_dbt

from dbt.adapters.polars.testing.mixin import PolarsTestMixin
from tests.functional.adapter.dbt_show.fixtures import (
    models__ephemeral_model,
    models__python_ephemeral_model,
    models__python_model,
    models__sample_model,
    models__second_ephemeral_model,
    models__sql_header,
    models__sql_on_python_ephemeral,
    seeds__sample_seed,
)


# -- Below we define base classes for tests you import based on if your
# -- adapter supports dbt show or not --
class TestShowLimit(PolarsTestMixin):
    @pytest.fixture(scope="class")
    def models(self):
        return {
            "sample_model.sql": models__sample_model,
            "ephemeral_model.sql": models__ephemeral_model,
        }

    @pytest.fixture(scope="class")
    def seeds(self):
        return {"sample_seed.csv": seeds__sample_seed}

    @pytest.mark.parametrize(
        "args,expected",
        [
            ([], 5),  # default limit
            (["--limit", 3], 3),  # fetch 3 rows
            (["--limit", -1], 7),  # fetch all rows
        ],
    )
    def test_limit(self, project, args, expected):
        run_dbt(["build"])
        dbt_args = ["show", "--inline", models__second_ephemeral_model, *args]
        results = run_dbt(dbt_args)
        assert len(results.results[0].agate_table) == expected
        # ensure limit was injected in compiled_code when limit
        # specified in command args
        limit = results.args.get("limit")
        if limit > 0:
            assert f"limit {limit}" in results.results[0].node.compiled_code


class TestShowSqlHeader(PolarsTestMixin):
    @pytest.fixture(scope="class")
    def models(self):
        return {
            "sql_header.sql": models__sql_header,
        }

    def test_sql_header(self, project):
        run_dbt(["show", "--select", "sql_header", "--vars", "timezone: Asia/Kolkata"])


class TestShowPython(PolarsTestMixin):
    @pytest.fixture(scope="class")
    def models(self):
        return {
            "python_model.py": models__python_model,
            "python_ephemeral_model.py": models__python_ephemeral_model,
            "sql_on_python_ephemeral.sql": models__sql_on_python_ephemeral,
        }

    @pytest.fixture(scope="class")
    def seeds(self):
        return {"sample_seed.csv": seeds__sample_seed}

    @pytest.mark.parametrize(
        "args,expected",
        [([], 4), (["--limit", 2], 2), (["--limit", -1], 4)],
    )
    def test_python_model(self, project, args, expected):
        run_dbt(["seed"])
        results = run_dbt(["show", "--select", "python_model", *args])
        table = results.results[0].agate_table
        assert len(table) == expected
        assert all(row["sample_bool"] for row in table)

    def test_sql_on_python_ephemeral(self, project):
        run_dbt(["seed"])
        results = run_dbt(["show", "--select", "sql_on_python_ephemeral"])
        values = [row["sample_num_plus_one"] for row in results.results[0].agate_table]
        assert values == [11, 21, 31, 41, 51]

    def test_inline_on_python_ephemeral(self, project):
        run_dbt(["seed"])
        results = run_dbt(
            [
                "show",
                "--inline",
                "select * from {{ ref('python_ephemeral_model') }}",
                "--limit",
                -1,
            ]
        )
        assert len(results.results[0].agate_table) == 7
