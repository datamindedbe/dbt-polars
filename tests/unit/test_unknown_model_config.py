from types import SimpleNamespace

import pytest

from dbt.adapters.polars import impl
from dbt.adapters.polars.impl import PolarsAdapter


@pytest.fixture
def warnings(monkeypatch) -> list[str]:
    messages: list[str] = []
    monkeypatch.setattr(
        impl, "warn_or_error", lambda event: messages.append(event.message())
    )
    return messages


def warn_on_unknown_model_config(catalog_keys: frozenset[str], config: dict) -> None:
    catalog = SimpleNamespace(model_config_keys=catalog_keys)
    adapter = SimpleNamespace(get_storage_catalog=lambda name: catalog)
    PolarsAdapter.polars_warn_on_unknown_model_config(
        adapter,  # type: ignore[arg-type]
        SimpleNamespace(catalog="primary"),  # type: ignore[arg-type]
        {"name": "my_model", "config": config},
    )


def test_dbt_core_and_polars_keys_pass(warnings):
    warn_on_unknown_model_config(
        frozenset(), {"materialized": "table", "post-hook": [], "partition_by": "k"}
    )
    assert warnings == []


def test_unknown_key_warns(warnings):
    warn_on_unknown_model_config(frozenset(), {"merge_clauses": {}})
    assert len(warnings) == 1
    assert "merge_clauses" in warnings[0]


def test_catalog_model_config_keys_pass(warnings):
    warn_on_unknown_model_config(frozenset({"my_key"}), {"my_key": 1})
    assert warnings == []


def test_catalog_model_config_keys_do_not_allow_other_keys(warnings):
    warn_on_unknown_model_config(frozenset({"my_key"}), {"my_key": 1, "other_key": 2})
    assert len(warnings) == 1
    assert "other_key" in warnings[0]
    assert "my_key" not in warnings[0]
