import polars as pl
import pytest
from dbt_common.exceptions import DbtRuntimeError

from dbt.adapters.polars.catalogs import (
    PolarsRelation,
    create_catalog,
    resolve_catalog_plugin,
)
from dbt.adapters.polars.testing import CatalogTests

pytest.importorskip("pyiceberg")


class TestAtomicCreate(CatalogTests):
    @pytest.fixture
    def catalog(self, tmp_path):
        config = resolve_catalog_plugin("iceberg").config_class(
            name="catalog_test",
            type="iceberg",
            schema="unused",
            pyiceberg_type="sql",
            uri=f"sqlite:///{tmp_path}/catalog.db",
            warehouse=f"file://{tmp_path}/warehouse",
            atomic_create=True,
        )
        return create_catalog(config, "")

    def test_failed_first_write_leaves_no_table(self, catalog):
        def fail(_: pl.DataFrame) -> pl.DataFrame:
            raise ValueError("model failed")

        relation = PolarsRelation.create(schema="docs", identifier="customers")
        data = pl.LazyFrame({"id": [1]}).map_batches(fail, schema={"id": pl.Int64})

        with pytest.raises(Exception, match="model failed"):
            catalog.write_relation(relation, data, [])

        assert not catalog.table_exists(relation)

    def test_partitioned_table_is_created_with_its_rows(self, catalog):
        relation = PolarsRelation.create(schema="docs", identifier="customers")
        data = pl.DataFrame({"id": [1, 2], "country": ["be", "fr"]})

        catalog.write_relation(relation, data.lazy(), ["country"])

        assert catalog.get_partition_columns(relation) == ["country"]
        assert catalog.get_relation(relation).sort("id").collect().equals(data)
        snapshots = catalog._load_table(catalog._id(relation)).metadata.snapshots
        assert len(snapshots) == 1


def iceberg_catalog(**kwargs):
    config = resolve_catalog_plugin("iceberg").config_class(
        name="catalog_test", type="iceberg", schema="unused", **kwargs
    )
    return create_catalog(config, "")


@pytest.mark.parametrize(
    "value, expected", [(None, False), (True, True), (False, False)]
)
def test_atomic_create_is_off_unless_enabled(value, expected):
    kwargs = {} if value is None else {"atomic_create": value}
    assert iceberg_catalog(**kwargs).atomic_create is expected


@pytest.mark.parametrize("value", ["false", "true", 1])
def test_atomic_create_must_be_a_bool(value):
    with pytest.raises(DbtRuntimeError, match="atomic_create must be true or false"):
        iceberg_catalog(atomic_create=value)
