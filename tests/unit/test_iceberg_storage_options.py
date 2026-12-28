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


@pytest.mark.parametrize(
    "name, value, expected",
    [
        ("s3.force-virtual-addressing", True, "aws_virtual_hosted_style_request"),
        ("s3.force-virtual-addressing", "true", "aws_virtual_hosted_style_request"),
        ("adls.account-key", "true", "account_key"),
        ("gcs.oauth2.token", "true", "bearer_token"),
    ],
)
def test_properties_polars_only_applies_to_reads_are_mapped(name, value, expected):
    assert options(**{name: value}) == {expected: "true"}


def test_no_endpoint_keeps_the_default():
    assert options(**{"s3.region": "eu-west-1"}) == {"aws_region": "eu-west-1"}
