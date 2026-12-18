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

    @pytest.mark.parametrize("except_cols", [None, ["name"]])
    def test_merge_rejects_several_new_rows_for_one_existing_row(
        self, catalog, except_cols
    ):
        relation = self.written_relation(catalog)
        duplicates = pl.DataFrame({"id": [1, 1], "name": ["b", "c"]})

        with pytest.raises(DbtRuntimeError, match="several new rows"):
            catalog.merge_relation(relation, duplicates, ["id"], except_cols)

        assert catalog.get_relation(relation).collect().rows() == [(1, "a")]

    def test_writes_to_a_table_another_engine_partitioned_by_a_transform(self, catalog):
        from pyiceberg.transforms import BucketTransform

        relation = self.written_relation(catalog)
        table = catalog._catalog.load_table(catalog._id(relation))
        with table.update_spec() as update:
            update.add_field("id", BucketTransform(4))
        catalog._invalidate_table_cache(catalog._id(relation))

        catalog.append_relation(relation, pl.DataFrame({"id": [2], "name": ["b"]}))
        catalog.merge_relation(
            relation, pl.DataFrame({"id": [1], "name": ["c"]}), ["id"]
        )

        rows = catalog.get_relation(relation).sort("id").collect().rows()
        assert rows == [(1, "c"), (2, "b")]

    def test_merge_inserts_several_new_rows_without_an_existing_row(self, catalog):
        relation = self.written_relation(catalog)
        new_rows = pl.DataFrame(
            {"id": [2, 2, None, None], "name": ["b", "c", "d", "e"]}
        )

        catalog.merge_relation(relation, new_rows, ["id"])

        names = catalog.get_relation(relation).select("name").collect()
        assert sorted(names["name"]) == ["a", "b", "c", "d", "e"]

    def test_unchanged_comment_is_not_committed_again(self, catalog):
        relation = self.written_relation(catalog)
        catalog.set_relation_comment(relation, "Customers.")
        commits = self.commits(catalog, relation)

        catalog.set_relation_comment(relation, "Customers.")

        assert self.commits(catalog, relation) == commits

    def test_delete_insert_commits_once(self, catalog):
        relation = self.written_relation(catalog)
        commits = self.commits(catalog, relation)
        new_rows = pl.DataFrame(
            {"id": [1, 1, 2], "name": ["b", "c", "d"], "age": [1] * 3}
        )

        catalog.delete_insert_relation(
            relation, new_rows, ["id"], allow_schema_evolution=True
        )

        assert self.commits(catalog, relation) == commits + 1
        table = catalog.get_relation(relation).sort("name").collect()
        assert table.equals(new_rows)

    def test_delete_insert_of_no_rows_keeps_the_table(self, catalog):
        relation = self.written_relation(catalog)

        catalog.delete_insert_relation(
            relation, pl.DataFrame(schema={"id": pl.Int64, "name": pl.String}), ["id"]
        )

        assert catalog.get_relation(relation).collect().rows() == [(1, "a")]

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
