import re
from datetime import datetime, time

import polars as pl
import pytest
from dbt_common.exceptions import DbtRuntimeError

from dbt.adapters.polars.catalogs import (
    PolarsRelation,
    create_catalog,
    resolve_catalog_plugin,
)
from dbt.adapters.polars.testing import CatalogTests
from dbt.adapters.polars.utils import polars_version

pytest.importorskip("pyiceberg")

from dbt.adapters.polars.catalogs.iceberg_write_utils import (  # noqa: E402
    snapshot_files,
)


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

    orders = pl.DataFrame(
        {
            "id": [1, 2, 3],
            "name": ["aab", "abc", "bcd"],
            "region": ["eu", "us", "eu"],
            "ordered_at": [
                datetime(2026, 1, 1, 8),
                datetime(2026, 1, 2, 9),
                datetime(2026, 2, 1, 10),
            ],
        }
    )
    transforms = [
        "region",
        {"column": "ordered_at", "transform": "day"},
        {"column": "id", "transform": "bucket[4]"},
        {"column": "name", "transform": "truncate[2]"},
    ]

    def specs(self, catalog, relation) -> int:
        return len(catalog._load_table(catalog._id(relation)).specs())

    def test_partition_transforms_read_back_as_configured(self, catalog):
        relation = PolarsRelation.create(schema="docs", identifier="orders")

        catalog.write_relation(relation, self.orders, self.transforms)
        assert catalog.get_partition_columns(relation) == self.transforms
        specs = self.specs(catalog, relation)

        catalog.write_relation(relation, self.orders.head(1), self.transforms)
        assert self.specs(catalog, relation) == specs
        assert catalog.get_relation(relation).collect().equals(self.orders.head(1))

    def test_partitions_of_other_engines_read_back_as_config(self, catalog):
        from pyiceberg.transforms import BucketTransform, HourTransform

        relation = PolarsRelation.create(schema="docs", identifier="orders")
        catalog.write_relation(relation, self.orders, [])
        table = catalog._catalog.load_table(catalog._id(relation))
        with table.update_spec() as update:
            update.add_field("ordered_at", HourTransform(), "at_hour")
            update.add_field("id", BucketTransform(8), "id_buckets")
        catalog._invalidate_table_cache(catalog._id(relation))

        assert catalog.get_partition_columns(relation) == [
            {"column": "ordered_at", "transform": "hour"},
            {"column": "id", "transform": "bucket[8]"},
        ]

    @pytest.mark.parametrize(
        ("entry", "message"),
        [
            ({"column": "id", "transform": "bucket[ 4]"}, "not supported"),
            ({"column": "id", "transform": "days"}, "not supported"),
            ({"column": "id", "transform": "identity"}, "as the column name"),
            ({"column": "id"}, "keys 'column' and 'transform'"),
            ("day(ordered_at)", "Write a partition transform as a dict"),
        ],
    )
    def test_invalid_partition_by_raises(self, catalog, entry, message):
        relation = PolarsRelation.create(schema="docs", identifier="orders")

        with pytest.raises(DbtRuntimeError, match=re.escape(message)):
            catalog.write_relation(relation, self.orders, [entry])

        assert not catalog.table_exists(relation)

    shifts = pl.DataFrame(
        {
            "id": [1, 2],
            "day": [datetime(2026, 1, 1), datetime(2026, 1, 2)],
            "starts_at": [time(8, 30, 0, 5), None],
        }
    )

    @pytest.mark.parametrize("lazy", [True, False])
    def test_time_columns_are_written(self, catalog, lazy):
        relation = PolarsRelation.create(schema="docs", identifier="shifts")

        for _ in range(2):  # create the table, then replace it
            data = self.shifts.lazy() if lazy else self.shifts
            catalog.write_relation(relation, data, ["starts_at"])

        table = catalog.get_relation(relation).sort("id").collect()
        assert table.equals(self.shifts)

    def test_times_below_a_microsecond_are_cut_off(self, catalog):
        relation = PolarsRelation.create(schema="docs", identifier="shifts")
        nanoseconds = pl.DataFrame({"at": pl.Series([1999]).cast(pl.Time)})

        catalog.write_relation(relation, nanoseconds, [])

        assert catalog.get_relation(relation).collect()["at"].to_list() == [
            time(0, 0, 0, 1)
        ]

    @pytest.mark.parametrize("new_column", [False, True])
    @pytest.mark.parametrize(
        "write",
        [
            lambda c, rel, new: c.append_relation(rel, new, True),
            lambda c, rel, new: c.append_relation(rel, new.lazy(), True),
            lambda c, rel, new: c.merge_relation(
                rel, new, ["id"], allow_schema_evolution=True
            ),
            lambda c, rel, new: c.merge_relation(
                rel, new, ["id"], ["day"], allow_schema_evolution=True
            ),
            lambda c, rel, new: c.delete_insert_relation(
                rel, new, ["id"], allow_schema_evolution=True
            ),
            lambda c, rel, new: c.replace_window_relation(
                rel,
                new.lazy(),
                "day",
                datetime(2026, 1, 2),
                datetime(2026, 1, 3),
                allow_schema_evolution=True,
            ),
        ],
        ids=[
            "append",
            "lazy_append",
            "merge",
            "partial",
            "delete_insert",
            "microbatch",
        ],
    )
    def test_incremental_writes_take_time_columns(self, catalog, write, new_column):
        relation = PolarsRelation.create(schema="docs", identifier="shifts")
        existing, new = self.shifts.head(1), self.shifts.tail(1)
        new = new.with_columns(starts_at=pl.lit(time(9)))
        if new_column:
            existing = existing.drop("starts_at")
        catalog.write_relation(relation, existing, [])

        write(catalog, relation, new)

        table = catalog.get_relation(relation).sort("id").collect()
        expected = pl.concat([existing, new], how="diagonal")
        assert table.equals(expected.select(table.columns))

    def test_rewritten_rows_keep_their_times(self, catalog):
        relation = PolarsRelation.create(schema="docs", identifier="shifts")
        catalog.write_relation(relation, self.shifts, [])
        changed = self.shifts.tail(1).with_columns(starts_at=pl.lit(time(9)))

        catalog.merge_relation(relation, changed, ["id"])
        catalog.apply_snapshot_delta(
            relation, changed, changed.with_columns(pl.col("id") + 1), scd_id_col="id"
        )

        times = catalog.get_relation(relation).sort("id").collect()["starts_at"]
        assert times.to_list() == [time(8, 30, 0, 5), time(9), time(9)]

    def overwritten(self, catalog) -> PolarsRelation:
        """Snapshots: write [0], append [1], append [2], overwrite [10]."""
        relation = PolarsRelation.create(schema="docs", identifier="history")
        catalog.write_relation(relation, pl.DataFrame({"id": [0]}), [])
        for i in (1, 2):
            catalog.append_relation(relation, pl.DataFrame({"id": [i]}))
        catalog.write_relation(relation, pl.DataFrame({"id": [10]}), [])
        return relation

    def iceberg_table(self, catalog, relation):
        return catalog._catalog.load_table(catalog._id(relation))

    def existing(self, tbl, paths) -> set[str]:
        return {path for path in paths if tbl.io.new_input(path).exists()}

    def test_vacuum_below_the_table_retention_needs_force(self, catalog):
        relation = self.overwritten(catalog)

        with pytest.raises(DbtRuntimeError, match="force=true"):
            catalog.vacuum_relation(relation, 0, False)

        assert len(self.iceberg_table(catalog, relation).metadata.snapshots) == 4

    def test_vacuum_removes_the_files_only_expired_snapshots_use(self, catalog):
        relation = self.overwritten(catalog)
        before = self.iceberg_table(catalog, relation)
        all_files = snapshot_files(before.io, before.metadata.snapshots)

        summary = catalog.vacuum_relation(relation, 0, True)

        after = self.iceberg_table(catalog, relation)
        kept = snapshot_files(after.io, after.metadata.snapshots, live_only=True)
        assert summary == "expired 3 snapshot(s), removed 9 file(s)"
        assert len(after.metadata.snapshots) == 1
        assert self.existing(after, all_files) == kept
        assert catalog.get_relation(relation).collect()["id"].to_list() == [10]

    def test_vacuum_keeps_the_files_of_tagged_snapshots(self, catalog):
        relation = self.overwritten(catalog)
        tbl = self.iceberg_table(catalog, relation)
        tagged = tbl.metadata.snapshots[1].snapshot_id
        tbl.manage_snapshots().create_tag(tagged, "kept").commit()

        catalog.vacuum_relation(relation, 0, True)

        tbl = self.iceberg_table(catalog, relation)
        assert [s.snapshot_id for s in tbl.metadata.snapshots] == [
            tagged,
            tbl.metadata.current_snapshot_id,
        ]
        old_rows = tbl.scan(snapshot_id=tagged).to_arrow()["id"].to_pylist()
        assert sorted(old_rows) == [0, 1]

    def test_vacuum_refuses_a_table_with_gc_disabled(self, catalog):
        relation = self.overwritten(catalog)
        tbl = self.iceberg_table(catalog, relation)
        with tbl.transaction() as transaction:
            transaction.set_properties({"gc.enabled": "false"})

        with pytest.raises(DbtRuntimeError, match="gc.enabled=false"):
            catalog.vacuum_relation(relation, 0, True)

    def test_compact_needs_polars_2_2(self, catalog, monkeypatch):
        relation = self.written_relation(catalog)
        monkeypatch.setattr(
            "dbt.adapters.polars.catalogs.icebergCatalog.polars_version",
            lambda: (2, 1),
        )

        with pytest.raises(DbtRuntimeError, match=r"needs polars>=2\.2"):
            catalog.compact_relation(relation)

    @pytest.mark.skipif(
        polars_version() < (2, 2), reason="rewrite_data_files needs polars>=2.2"
    )
    def test_compact_rewrites_the_files_into_one(self, catalog):
        # Iceberg's binpack rewrites a partition from 5 small files on
        relation = PolarsRelation.create(schema="docs", identifier="small_files")
        catalog.write_relation(relation, pl.DataFrame({"id": [0]}), [])
        for i in range(1, 6):
            catalog.append_relation(relation, pl.DataFrame({"id": [i]}))

        summary = catalog.compact_relation(relation)

        tbl = self.iceberg_table(catalog, relation)
        assert summary == "rewrote 6 file(s) into 1"
        assert len(tbl.inspect.data_files()) == 1
        assert tbl.current_snapshot().summary.operation.value == "replace"
        assert sorted(catalog.get_relation(relation).collect()["id"]) == list(range(6))
