from datetime import datetime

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


class TestIcebergCatalog(CatalogTests):
    @pytest.fixture
    def catalog(self, tmp_path):
        config = resolve_catalog_plugin("iceberg").config_class(
            name="catalog_test",
            type="iceberg",
            schema="unused",
            pyiceberg_type="sql",
            uri=f"sqlite:///{tmp_path}/catalog.db",
            warehouse=f"file://{tmp_path}/warehouse",
        )
        return create_catalog(config, "")

    def written_relation(self, catalog) -> PolarsRelation:
        relation = PolarsRelation.create(schema="docs", identifier="customers")
        catalog.write_relation(relation, pl.DataFrame({"id": [1], "name": ["a"]}), [])
        return relation

    def commits(self, catalog, relation) -> int:
        return len(
            catalog._catalog.load_table(catalog._id(relation)).metadata.metadata_log
        )

    def test_unchanged_comment_is_not_committed_again(self, catalog):
        relation = self.written_relation(catalog)
        catalog.set_relation_comment(relation, "Customers.")
        commits = self.commits(catalog, relation)

        catalog.set_relation_comment(relation, "Customers.")

        assert self.commits(catalog, relation) == commits

    def test_only_changed_column_comments_are_committed(self, catalog):
        relation = self.written_relation(catalog)
        catalog.set_column_comments(relation, {"id": "Identifier.", "name": "Name."})
        commits = self.commits(catalog, relation)

        catalog.set_column_comments(relation, {"id": "Identifier.", "name": "Name."})
        assert self.commits(catalog, relation) == commits

        catalog.set_column_comments(
            relation, {"id": "Identifier.", "name": "Full name."}
        )
        catalog._invalidate_table_cache(catalog._id(relation))
        assert self.commits(catalog, relation) == commits + 1
        assert catalog.get_column_comments(relation) == {
            "id": "Identifier.",
            "name": "Full name.",
        }

    def test_partition_transforms(self, catalog):
        relation = PolarsRelation.create(schema="docs", identifier="orders")
        data = pl.DataFrame(
            {
                "id": [1, 2],
                "name": ["aab", "abc"],
                "at": [datetime(2026, 1, 1, 8), datetime(2026, 2, 1, 9)],
            }
        )
        partition_by = ["day(at)", "bucket(id,4)", "truncate( name, 1 )"]
        normalized = ["day(at)", "bucket(id, 4)", "truncate(name, 1)"]

        catalog.write_relation(relation, data, partition_by)
        assert catalog.get_partition_columns(relation) == normalized
        assert catalog.normalize_partition_by(relation, partition_by) == normalized
        specs = len(catalog._load_table(catalog._id(relation)).specs())

        catalog.write_relation(relation, data.head(1), partition_by)
        table = catalog._load_table(catalog._id(relation))
        assert len(table.specs()) == specs
        assert catalog.get_relation(relation).collect().equals(data.head(1))

        catalog.merge_relation(relation, data, ["id"])
        assert catalog.get_relation(relation).sort("id").collect().equals(data)

        catalog.write_relation(relation, data, ["month(at)"])
        assert catalog.get_partition_columns(relation) == ["month(at)"]

    def test_partition_transform_of_unknown_column_raises(self, catalog):
        relation = PolarsRelation.create(schema="docs", identifier="orders")
        with pytest.raises(DbtRuntimeError, match="not found in model: at"):
            catalog.write_relation(relation, pl.DataFrame({"id": [1]}), ["day(at)"])

    @pytest.mark.parametrize(
        "write",
        [
            lambda catalog, rel: catalog.write_relation(rel, pl.DataFrame(), []),
            lambda catalog, rel: catalog.validate_incremental_relation(rel, {}),
            lambda catalog, rel: catalog.apply_snapshot_delta(
                rel, pl.DataFrame(), pl.DataFrame()
            ),
        ],
    )
    def test_writes_reject_file_format(self, catalog, write):
        relation = PolarsRelation.create(
            schema="docs", identifier="customers", file_format="parquet"
        )
        with pytest.raises(DbtRuntimeError, match="not supported for the iceberg"):
            write(catalog, relation)
