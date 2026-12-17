from datetime import date, datetime

import polars as pl
import pytest
from dbt.tests.util import run_dbt

from dbt.adapters.polars.testing.mixin import PolarsTestMixin

# Instants close to local midnight and to DST changes, so that the local date differs
# from the UTC date in zones ahead of and behind UTC
LOCAL_TIMES = [
    datetime(2023, 1, 1, 0, 30),
    datetime(2023, 1, 1, 23, 30),
    datetime(2023, 3, 26, 0, 30),
    datetime(2023, 10, 29, 1, 30),
    datetime(2023, 6, 30, 23, 59),
    None,
]
ZONES = [
    "Europe/Brussels",
    "Asia/Tokyo",
    "Pacific/Auckland",
    "America/New_York",
    "America/Los_Angeles",
    "UTC",
]


def local_dates() -> list[date | None]:
    return [None if t is None else t.date() for t in LOCAL_TIMES]


def compile_inline(sql: str) -> str:
    result = run_dbt(["compile", "--inline", sql])
    return result.results[0].node.compiled_code


def frames() -> dict[str, pl.DataFrame]:
    naive = pl.Series("x", LOCAL_TIMES, dtype=pl.Datetime("us"))
    out = {
        "date": pl.DataFrame({"x": naive.dt.date()}),
        "naive timestamp": pl.DataFrame({"x": naive}),
        "millisecond timestamp": pl.DataFrame({"x": naive.cast(pl.Datetime("ms"))}),
    }
    for zone in ZONES:
        out[zone] = pl.DataFrame({"x": naive.dt.replace_time_zone(zone)})
    return out


class TestDateMacrosUseTheLocalDate(PolarsTestMixin):
    """The macros work on the local date of a date, timestamp or zoned timestamp."""

    @pytest.mark.parametrize("name", list(frames()))
    def test_date_trunc_day(self, project, name):
        compiled = compile_inline("select {{ date_trunc('day', 'x') }} as r from t")
        actual = pl.SQLContext(t=frames()[name]).execute(compiled).collect()["r"]
        assert [None if v is None else v.date() for v in actual] == local_dates()

    @pytest.mark.parametrize("name", list(frames()))
    def test_datediff_day_counts_local_days(self, project, name):
        # From the local date to the same local date a day later
        compiled = compile_inline(
            "select {{ datediff('x', dateadd('day', 1, 'x'), 'day') }} as r from t"
        )
        actual = pl.SQLContext(t=frames()[name]).execute(compiled).collect()["r"]
        assert actual.to_list() == [None if d is None else 1 for d in local_dates()]

    @pytest.mark.parametrize("name", list(frames()))
    def test_dateadd_month_keeps_the_local_day(self, project, name):
        compiled = compile_inline(
            "select {{ date_trunc('day', dateadd('month', 1, 'x')) }} as r from t"
        )
        actual = pl.SQLContext(t=frames()[name]).execute(compiled).collect()["r"]
        expected = [
            None
            if d is None
            else date(d.year + (d.month == 12), d.month % 12 + 1, d.day)
            for d in local_dates()
        ]
        assert [None if v is None else v.date() for v in actual] == expected


class TestDateMacrosNeedTypedInput(PolarsTestMixin):
    """A text column fails: cast it to a date first."""

    def text_frame(self) -> pl.DataFrame:
        return pl.DataFrame({"x": ["2023-01-01", "2023-06-30"]})

    @pytest.mark.parametrize(
        "expression",
        [
            "{{ date_trunc('month', 'x') }}",
            "{{ datediff('x', 'x', 'day') }}",
            "{{ dateadd('month', 1, 'x') }}",
        ],
    )
    def test_text_column_raises(self, project, expression):
        compiled = compile_inline(f"select {expression} as r from t")
        with pytest.raises(pl.exceptions.PolarsError):
            pl.SQLContext(t=self.text_frame()).execute(compiled).collect()

    def test_cast_text_column_works(self, project):
        compiled = compile_inline(
            'select {{ datediff("cast(x as date)", "cast(x as date)", \'day\') }} '
            "as r from t"
        )
        actual = pl.SQLContext(t=self.text_frame()).execute(compiled).collect()["r"]
        assert actual.to_list() == [0, 0]
