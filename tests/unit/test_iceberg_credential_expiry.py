import time
from types import SimpleNamespace

import pytest

from dbt.adapters.polars.catalogs.icebergCatalog import (
    IcebergCatalog,
    IcebergCatalogConfig,
)

IDENTIFIER = ("schema", "table")


@pytest.mark.parametrize(
    "key",
    [
        "s3.session-token-expires-at-ms",
        "adls.sas-token-expires-at-ms.account.dfs.core.windows.net",
        "gcs.oauth2.token-expires-at",
    ],
)
@pytest.mark.parametrize("seconds_left, loads", [(3600, 1), (60, 2), (-60, 2)])
def test_table_is_reloaded_when_its_credentials_expire(key, seconds_left, loads):
    properties = {key: str(int((time.time() + seconds_left) * 1000))}
    assert count_loads(properties) == loads


def test_table_without_vended_credentials_stays_cached():
    assert count_loads({"s3.access-key-id": "key"}) == 1


def count_loads(properties: dict[str, str]) -> int:
    """Catalog requests for using the same table twice."""
    loaded = []

    def load_table(identifier):
        loaded.append(identifier)
        return SimpleNamespace(io=SimpleNamespace(properties=properties))

    catalog = IcebergCatalog(
        IcebergCatalogConfig(name="test", type="iceberg", schema="s"), ""
    )
    catalog._catalog_instance = SimpleNamespace(load_table=load_table)
    catalog._load_table(IDENTIFIER)
    catalog._load_table(IDENTIFIER)
    return len(loaded)
