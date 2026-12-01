"""Unit tests for the Polars derived-metrics layer.

`build_co2_intensity` and `build_retail_rfm` are pure LazyFrame-in/LazyFrame-out
functions, so they're tested directly with hand-built frames — no warehouse. The
two pushdown tests put those frames in an in-memory DuckDB, because what they
check is what DuckDB is asked for.
"""

from __future__ import annotations

import datetime as dt

import duckdb
import polars as pl
import pytest

from transform.co2_intensity import build_co2_intensity
from transform.retail_rfm import SEGMENT_GRID, assign_quintiles, build_retail_rfm

SCHEMA = {
    "country_iso3": pl.Utf8,
    "year": pl.Int64,
    "income_group": pl.Utf8,
    "co2_mt": pl.Float64,
    "gdp_constant_usd": pl.Float64,
}


def _row(iso3: str, year: int, income_group: str, co2_mt: float, gdp: float | None) -> dict:
    return {
        "country_iso3": iso3,
        "year": year,
        "income_group": income_group,
        "co2_mt": co2_mt,
        "gdp_constant_usd": gdp,
    }


def _frame(rows: list[dict]) -> pl.LazyFrame:
    return pl.LazyFrame(rows, schema=SCHEMA)


def test_intensity_converts_megatonnes_to_kilograms():
    """co2_mt is million tonnes and the metric is kg per dollar, so the
    numerator carries a 1e9 factor. 1 Mt over $1bn is exactly 1 kg/$."""
    out = build_co2_intensity(_frame([_row("AAA", 2020, "High income", 1.0, 1e9)])).collect()
    assert out["co2_per_gdp_const_usd"][0] == pytest.approx(1.0)


def test_intensity_uses_constant_price_gdp():
    """The column read must be `gdp_constant_usd`.

    Dividing by current-US$ GDP is the bug this metric was fixed for: it made
    Japan's 21% emissions cut score 10% *worse* purely on a falling yen. A frame
    carrying a wildly different `gdp_usd` must not change the answer.
    """
    df = _frame([_row("JPN", 2024, "High income", 2.0, 4e9)]).with_columns(
        pl.lit(1e9).alias("gdp_usd")
    )
    assert build_co2_intensity(df).collect()["co2_per_gdp_const_usd"][0] == pytest.approx(0.5)


@pytest.mark.parametrize("gdp", [None, 0.0, -1.0])
def test_rows_without_usable_gdp_are_dropped(gdp):
    """Null, zero and negative denominators all drop out rather than producing
    an infinity that would then win the rank."""
    out = build_co2_intensity(
        _frame(
            [
                _row("AAA", 2020, "Low income", 1.0, gdp),
                _row("BBB", 2020, "Low income", 1.0, 1e9),
            ]
        )
    ).collect()
    assert out["country_iso3"].to_list() == ["BBB"]


def test_rank_is_dense_and_per_cohort():
    """Ranking restarts within each (income_group, year) and ties share a rank
    without leaving a gap — the property `co2_intensity_rank_is_dense` asserts
    on the real table."""
    out = build_co2_intensity(
        _frame(
            [
                # High income, 2020: two countries tied at the top, one above
                _row("AAA", 2020, "High income", 1.0, 1e9),
                _row("BBB", 2020, "High income", 1.0, 1e9),
                _row("CCC", 2020, "High income", 3.0, 1e9),
                # different cohorts, which must each start again from 1
                _row("DDD", 2020, "Low income", 9.0, 1e9),
                _row("EEE", 2021, "High income", 9.0, 1e9),
            ]
        )
    ).collect()
    ranks = dict(zip(out["country_iso3"], out["co2_intensity_rank"]))
    assert ranks["AAA"] == ranks["BBB"] == 1
    assert ranks["CCC"] == 2  # dense: the tie doesn't push this to 3
    assert ranks["DDD"] == 1  # new income group
    assert ranks["EEE"] == 1  # new year


def _duckdb_scan(frame: pl.LazyFrame, guard_sql: str) -> pl.LazyFrame:
    """`frame` served lazily from DuckDB, as `run()` serves the mart, plus one
    `guard` column whose SQL calls `error()` when DuckDB computes it."""
    con = duckdb.connect()
    con.register("source_rows", frame.collect())
    con.sql(f"create view source as select *, {guard_sql} as guard from source_rows")
    return con.sql("select * from source").pl(lazy=True)


def test_the_unusable_gdp_filter_runs_inside_duckdb():
    """DuckDB's Polars bridge falls back to filtering in Python, silently, when
    it cannot translate a predicate — same rows, every excluded row still
    fetched. The guard errors on exactly the rows the filter excludes, so it
    passes only if DuckDB applied the filter before computing the columns.
    Filtering on the derived ratio fails it."""
    scan = _duckdb_scan(
        _frame(
            [
                _row("AAA", 2020, "Low income", 1.0, 1e9),
                _row("BBB", 2020, "Low income", 1.0, 0.0),
                _row("CCC", 2020, "Low income", 1.0, None),
            ]
        ),
        "case when gdp_constant_usd > 0 and co2_mt is not null then 0"
        " else error('fetched a row the filter excludes') end",
    )
    assert build_co2_intensity(scan).collect()["country_iso3"].to_list() == ["AAA"]


# --------------------------------------------------------------------------- #
# RFM — `transform/retail_rfm.py`
# --------------------------------------------------------------------------- #

CUSTOMER_SCHEMA = {
    "customer_id": pl.Utf8,
    "country": pl.Utf8,
    "country_iso3": pl.Utf8,
    "cohort_month": pl.Utf8,
    "first_order_date": pl.Date,
    "last_order_date": pl.Date,
    "last_purchase_date": pl.Date,
    "n_orders": pl.Int64,
    "net_revenue_gbp": pl.Float64,
    "avg_order_value_gbp": pl.Float64,
    "n_distinct_products": pl.Int64,
    "return_rate_pct": pl.Float64,
    "is_left_censored_cohort": pl.Boolean,
}


def _customer(
    cid: str, last_order: str, n_orders: int, revenue: float, last_purchase: str | None = None
) -> dict:
    """A customer whose last purchase is their last invoice, unless `last_purchase` says otherwise."""
    return {
        "customer_id": cid,
        "country": "United Kingdom",
        "country_iso3": "GBR",
        "cohort_month": "2010-01",
        "first_order_date": dt.date(2010, 1, 1),
        "last_order_date": dt.date.fromisoformat(last_order),
        "last_purchase_date": dt.date.fromisoformat(last_purchase or last_order),
        "n_orders": n_orders,
        "net_revenue_gbp": revenue,
        "avg_order_value_gbp": revenue / n_orders,
        "n_distinct_products": n_orders * 3,
        "return_rate_pct": 0.0,
        "is_left_censored_cohort": False,
    }


def _customers(rows: list[dict]) -> pl.LazyFrame:
    return pl.LazyFrame(rows, schema=CUSTOMER_SCHEMA)


def _quintiles(values: pl.Series, *, higher_is_better: bool = True) -> pl.Series:
    """`assign_quintiles` is an expression; evaluate it over one column."""
    return values.to_frame().select(
        assign_quintiles(pl.col(values.name), higher_is_better=higher_is_better)
    )[values.name]


def test_quintiles_score_by_value_so_ties_never_split():
    """The property the whole module exists for, and the one `ntile` breaks.

    Twelve rows over three distinct values: `ntile(5)` would cut them into five
    buckets of two or three regardless of where the values change, so a run of
    equal values lands in more than one. `bin_quantiles` cuts on the break
    points, so a value maps to exactly one score.
    """
    values = pl.Series("frequency", [1] * 6 + [2] * 3 + [9] * 3)
    scores = _quintiles(values)
    by_value = dict(zip(values, scores))
    # one score per distinct value, and the run of six 1s is not split
    assert len({s for v, s in zip(values, scores) if v == 1}) == 1
    assert by_value[1] < by_value[2] < by_value[9]


def test_quintiles_reverse_for_recency():
    """Recency is days-since, so *small* is good and the score has to invert —
    otherwise the most engaged customers score 1 and every segment is mirrored."""
    values = pl.Series("recency_days", [0, 100, 200, 300, 400])
    ascending = _quintiles(values)
    descending = _quintiles(values, higher_is_better=False)
    assert ascending.to_list() == [1, 2, 3, 4, 5]
    assert descending.to_list() == [5, 4, 3, 2, 1]
    # and the inversion is exact, not an approximation of one
    assert (ascending + descending).unique().to_list() == [6]


def test_every_cell_of_the_grid_is_named_exactly_once():
    """25 cells, no gaps and no duplicates — the reason the segment map is a
    grid rather than the usual list of overlapping `R>=4 and F>=4` rules, whose
    answer depends on the order the branches happen to be written in."""
    assert len(SEGMENT_GRID) == 25
    assert set(SEGMENT_GRID) == {(r, f) for r in range(1, 6) for f in range(1, 6)}


def test_no_customer_comes_out_unsegmented():
    """A left join against the grid is only safe because the grid is complete;
    a missing cell would show up as a null segment rather than an error."""
    rows = [
        _customer(f"C{i:03d}", f"2011-{1 + i % 12:02d}-01", 1 + i % 40, 100.0 * (1 + i % 40))
        for i in range(120)
    ]
    out = build_retail_rfm(_customers(rows), dt.date(2011, 12, 9)).collect()
    assert out["segment"].null_count() == 0
    assert set(out["segment"].unique()) <= set(SEGMENT_GRID.values())


def test_recency_is_measured_against_the_extract_not_today():
    """`as_of_date` is a required parameter for exactly this reason: against
    `date.today()` a 2011 extract makes every customer thousands of days lapsed
    and recency stops discriminating at all."""
    rows = [
        _customer("A", "2011-12-09", 5, 500.0),
        _customer("B", "2011-06-09", 5, 500.0),
    ]
    out = build_retail_rfm(_customers(rows), dt.date(2011, 12, 9)).collect().sort("customer_id")
    assert out["recency_days"].to_list() == [0, 183]
    assert out["as_of_date"].to_list() == [dt.date(2011, 12, 9)] * 2


def test_recency_runs_to_the_last_purchase_not_the_last_return():
    """Recency means how recently a customer bought. `last_order_date` is the
    last invoice of any kind, and for 638 customers that is a return after
    their last order: measured to it, RETURNER scores as recent as BUYER while
    their last purchase was five months earlier. Both dates ship, so the table
    shows which one `recency_days` is measured to."""
    rows = [
        _customer("BUYER", "2011-12-01", 5, 500.0),
        _customer("RETURNER", "2011-12-01", 5, 500.0, last_purchase="2011-07-01"),
    ]
    out = build_retail_rfm(_customers(rows), dt.date(2011, 12, 9)).collect().sort("customer_id")
    assert out["customer_id"].to_list() == ["BUYER", "RETURNER"]
    assert out["recency_days"].to_list() == [8, 161]
    assert out["last_purchase_date"].to_list() == [dt.date(2011, 12, 1), dt.date(2011, 7, 1)]
    assert out["last_order_date"].to_list() == [dt.date(2011, 12, 1)] * 2


def test_monetary_is_net_so_a_heavy_returner_scores_low():
    """Gross revenue would rank a customer who sent almost everything back
    alongside one who kept it."""
    rows = [
        _customer("KEEPER", "2011-12-01", 10, 10_000.0),
        _customer("RETURNER", "2011-12-01", 10, -50.0),
    ]
    out = build_retail_rfm(_customers(rows), dt.date(2011, 12, 9)).collect()
    scores = dict(zip(out["customer_id"], out["monetary_score"]))
    assert scores["KEEPER"] > scores["RETURNER"]


def test_rfm_fetches_only_the_columns_it_keeps():
    """The final `select` is what lets Polars ask DuckDB for a subset of the
    dimension (13 of its 23 columns, `docs/FOR_REVIEWERS.md` §4). The guard is
    a column nothing uses, and it errors if DuckDB computes it."""
    scan = _duckdb_scan(
        _customers([_customer("A", "2011-12-09", 3, 300.0)]),
        "error('fetched a column nothing uses')",
    )
    out = build_retail_rfm(scan, dt.date(2011, 12, 9)).collect()
    assert "guard" not in out.columns


def test_ties_are_broken_by_customer_id():
    """Without a unique last key, tied customers came out in whatever order
    the engine finished in, and the streaming engine picked a different one."""
    rows = [_customer(cid, "2011-12-01", 5, 500.0) for cid in ("C", "A", "B")]
    for engine in ("in-memory", "streaming"):
        out = build_retail_rfm(_customers(rows), dt.date(2011, 12, 9)).collect(engine=engine)
        assert out["customer_id"].to_list() == ["A", "B", "C"]


def test_rfm_cell_is_text_and_total_is_arithmetic():
    """The cell is a label — "155" is not a number eleven times bigger than
    "55" — so the sortable version is a separate integer column."""
    out = build_retail_rfm(
        _customers([_customer("A", "2011-12-09", 3, 300.0)]), dt.date(2011, 12, 9)
    ).collect()
    assert out["rfm_cell"].dtype == pl.String
    row = out.row(0, named=True)
    assert (
        row["rfm_cell"] == f"{row['recency_score']}{row['frequency_score']}{row['monetary_score']}"
    )
    assert row["rfm_total"] == (
        row["recency_score"] + row["frequency_score"] + row["monetary_score"]
    )
