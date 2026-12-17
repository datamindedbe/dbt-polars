from types import SimpleNamespace

import pytest

from dbt.adapters.polars.catalogs.icebergCatalog import _storage_options


def options(**properties: str) -> dict[str, str] | None:
    table = SimpleNamespace(io=SimpleNamespace(properties=properties))
    return _storage_options(table)  # type: ignore[arg-type]


@pytest.mark.parametrize(
    "endpoint, extra",
    [
        ("https://s3.example.com", {}),
        ("http://minio:9000", {"aws_allow_http": "true"}),
    ],
)
def test_s3_endpoint_is_used_for_reads(endpoint, extra):
    assert options(**{"s3.endpoint": endpoint}) == {
        "aws_endpoint_url": endpoint,
        **extra,
    }


def test_no_endpoint_keeps_the_default():
    assert options(**{"s3.region": "eu-west-1"}) == {"aws_region": "eu-west-1"}
