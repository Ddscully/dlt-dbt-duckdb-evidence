---
name: retail-models
description: The dbt retail group — fct_retail_order_line, the retail dimensions, cohorts, returns and analytics.retail_rfm, built on UCI Online Retail II. Use when editing any retail_* model, the RFM Polars transform, the revenue bridge in agent/bridge.py, the retail metrics or reports/pages/retail.md, and before trusting a revenue, return or retention number out of them.
---

# Retail transactions (the `retail_*` models, `analytics.retail_rfm`, `reports/pages/retail.md`)

[UCI Online Retail II](https://archive.ics.uci.edu/dataset/502/online+retail+ii)
— a UK gift wholesaler's complete transaction log, 1,044,848 lines over
2009-12-01 to 2011-12-09 (the workbook's 1,067,371 rows hold nine days twice). **The first grain below a country**, the first source
that is a bulk file drop rather than an API, and the first fact recording what a
person did rather than what an agency published. Six dbt models plus a Polars
one; the page is `retail.md`.

### The mess is the deliverable

- **The mess is the deliverable.** Nothing about this source has been cleaned by
  anyone, so the modelling *is* the value — and each decision has a wrong answer
  that produces a plausible number. The three that matter, all measured:
  - **A negative quantity is not a return.** 3,393 negative lines sit on *sale*
    invoices, every one priced at exactly zero with no customer: inventory
    write-offs (damage, stock counts, one row labelled `check`). Reading them as
    returns inflates the return count by a fifth and the returned value by
    nothing — an error that survives review because the money still balances.
    `is_stock_write_off` and a test hold it.
  - **There are three invoice prefixes, not two.** Beside the `C` cancellations
    sit six `A` bad-debt adjustments worth −£147,614, and they are the only
    negative *prices* in the file.
  - **A returned quantity is positive everywhere, and for a while it wasn't.**
    `fct_retail_returns` negates the source's sign on purpose (4 reads better
    than −4); `dim_retail_product.units_returned` once kept the raw
    negative, so the two models disagreed about which way a return points.
    Nothing failed — the column had a `data_type` and no description — but the
    one place a reader would put them together, `units_returned / units_sold`,
    came out negative, and a bar of returns per product drew below the axis. It
    is 1..80,995 now, with an `accepted_range` holding it. A sign convention that
    is only written down in one of the two models that use it isn't one.
  - **`item_type` is not decoration.** A bare revenue sum carries £448,963 of
    postage and −£285,923 of bank fees as if they were sales.
  - **`upper(trim(stock_code))` is load-bearing for a whole family of it.** All
    100 voucher lines arrive lowercase (`gift_0001_20`, never `GIFT_`), so the
    `voucher` branch is reachable *only* through the case fold — drop it and
    every one of them books as product. Lowercase `m` is 5 more lines against
    `M`'s 1,398, and the source sends one bare `GIFT` that really is a product,
    which is why the pattern carries the underscore. None of this is visible to a
    data test: `accepted_values` on `item_type` sees `product` and is satisfied.
    Mutated, all 19 of the model's data tests stay green while net revenue moves
    £1,702 — and sending `AMAZONFEE` to `product` moves it £221,521 with the same
    19 green. `dbt/models/staging/_unit_tests.yml` is what catches both now.
- **The workbook's two sheets overlap, and the load keeps each invoice from one
  of them.** "Year 2009-2010" and "Year 2010-2011" both hold 1–9 December 2010,
  because each sheet's year starts on 1 December: 22,523 lines (2.11% of the
  workbook's rows), £377,488 of value, 1,088 invoices and 622 customers landed
  twice until `retail_sql` started keeping an invoice from the later sheet only.
  Every uniqueness test passed throughout, because `line_number` numbers an
  invoice's lines across both sheets, so a second copy arrives with fresh keys.
  - **Not a `distinct`.** 11,812 landed lines repeat another line of their
    invoice exactly, and those are genuine repeated lines, which a `distinct`
    would delete along with the copies. The copies are dropped by *sheet*, never
    by content.
  - **Only an identical copy is dropped, and the guard fails closed.** The two
    copies match as multisets (769 lines sit in a different order within their
    invoice, and nothing else differs), so keeping one loses nothing.
    `retail_sheet_conflicts_sql` compares every shared invoice's copies, counting
    repeated lines, before each load, and the resource raises on any difference
    rather than choosing a sheet's version of a disagreement.
  - **A landing zone loaded before the rule keeps the second copies**: the merge
    key updates an invoice's lines 1..N and leaves N+1..2N where they are.
    `just ingest-retail-full` drops the table, reloads it and rebuilds the
    retail models, once. A partitioned Dagster run refuses the flag, since the
    drop would leave only its month. The workflows build from empty and never
    hold the old copies.
  - **The fixture once held both copies, in one sheet, so CI landed them after
    the fix, green.** The recorded workbook is one sheet, and `record_retail`
    copied each kept invoice from both real sheets into it: the 37 overlapping
    invoices sat there twice under one `sheet_name`, where a rule that tells
    copies apart by sheet cannot reach them. It now writes only the copy the
    load keeps. A rule keyed on where a row came from needs a fixture that keeps
    where it came from; the two-sheet tests in `tests/test_ingest.py` are the
    rule's only cover.
### Returns, customers and cohorts

- **Returns have no foreign key**, so `fct_retail_returns` infers the link with
  an `asof left join` to the same customer's most recent earlier purchase of the
  same product. 87.6% match cleanly, 2.0% match a *smaller* purchase, 8.5% have
  no prior purchase in the window, 1.8% have no customer id. **The 2.0% is the
  interesting number**, not the 87.6% — it is the rule being wrong rather than
  the data being absent. Reported per row instead of tuned into one headline; the
  median return comes back in 10 days, which is the evidence the rule isn't
  latching onto arbitrary sales.
- **`fct_retail_returns` was once not reproducible between
  builds.** An `asof join` picks arbitrarily among rows tied on its
  inequality key, and a customer buying the same product twice in one instant is
  common enough here that `matched` and `sum(original_quantity)` both moved
  between builds against byte-identical sources. `int_retail_return_matches`
  settles it in a `match_candidates` CTE — a `qualify row_number()` on
  `(invoice, line_number)`, the same settlement `dim_retail_customer` reached by
  ranking on `min(invoice_ts)` then `invoice`. Unrelated to the
  float-aggregation instability on `net_revenue_gbp` — that is `sum()` over
  doubles, this is row selection.
  - **How many groups are tied, how many returns land on one, and what
    choosing one line instead of summing them costs are measured in
    `int_retail_return_matches`'s description in `_intermediate.yml`, and only
    there.** That set of figures was written
    out in four places once, so a single re-measurement took four edits and the
    first one to be missed would have been indistinguishable from the rest.
    Quote it from the model.
  - **'matched, quantity exceeds purchase' is an upper bound, not a count**, and
    that is the one consequence worth carrying without opening the model: most
    of the tied rows in that bucket would be plain matches if the tied lines were
    added up — the customer bought that many across two lines of one order.
    Summing is a re-specification of the rule and was deliberately kept out of
    the determinism fix.
  - The tie-break is stable, not meaningful: `invoice` is a string so the order
    is lexicographic, and nothing claims the chosen line is the better match. It
    is documented in `_retail.yml` as well as in the model, because
    `original_line_number` ships as Parquet to consumers who never see either.
- **Six mutations to `fct_retail_returns`, none caught by its data tests** (`dbt/models/marts/_unit_tests.yml`
  holds the three that do). The `accepted_values` on `match_status` is the same
  trap as `item_type`: reordering the `case` so "no prior purchase" is tested
  before "no customer id" relabels 332 rows and stays green. `>=` for "quantity
  exceeds purchase" moves 5,491 rows; `<` for `quantity_is_consistent` moves
  the same 5,491, which is **34% of all matches**, because a complete return is ordinary.
  Dropping `item_type = 'product'` from the `returns` CTE adds 1,190 cancelled
  postage and fee lines. Dropping `quantity > 0` from `purchases` does nothing —
  every write-off is anonymous, so the customer filter already excludes them,
  and `return_matches_never_point_at_a_stock_write_off` is the fixture that
  reaches it anyway (a write-off carrying a customer id, which the source has
  never sent, becomes the matched "purchase" and reports a negative
  `original_quantity`).
- **`dim_retail_customer` covers a subset of the business and says so.** 22.5%
  of lines have no customer id — £2.57M, 13.5% of revenue. The two shares differ
  because an order nobody signed in for is a smaller order, and quoting the line
  share as the revenue share overstates the hole by nine points. Also: 5,881 of
  the 5,942 ids reach the dimension (61 never purchased), and `cohort_month` is
  the first *purchase*, not the first appearance.
- **The cohort triangle is ragged and left-censored, and both are columns.** A
  cohort born in November 2011 has no month-12 row — that is an absence, not a
  zero, so rows are generated only up to the last observable month.
  December 2009 is the extract's first month, so its "new" customers include
  everyone already buying; `is_left_censored_cohort` excludes them everywhere.
  Retention is against the cohort's own size, never against the previous month.
  - **Read a triangle by direction: down a column is ageing, along a diagonal is
    the calendar.** The heatmap's dark band is a diagonal — autumn. Pooled over
    every cohort age, a customer is active in 23.6% of September–November months
    against 15.3% for the rest of the year (Jan 11.2%, Nov 27.0%). The month-12
    "recovery" in the average curve is the same fact edge-on, since a cohort's
    twelfth month lands in the calendar month it was born in. A retention *curve*
    averages the diagonal into the column and reports the blend as ageing.
  - `retail_max_cohort_age_months` (36) is a var, not a literal, because it is
    the one number that can silently **truncate** the answer.
    `fct_retail_cohorts_are_not_truncated` asserts the first cohort reaches the
    last month.
### The Polars RFM layer

- **`analytics.retail_rfm` is where the Polars layer stops being a division.**
  The operation is "cut a column into quintiles", and SQL's primitive for it —
  `ntile(5)` — is *wrong*: it fills buckets of equal size, so it cuts through a
  run of equal values wherever the boundary lands. 1,626 customers have placed
  exactly one order, and across the four tied values that straddle a boundary
  **3,227 of 5,881 customers** could be scored differently from someone whose
  behaviour is identical. `bin_quantiles` cuts on break points, so equal values
  always score equally and the buckets come out uneven — which is a fact about the
  customer base, not an artefact. `rfm_scores_do_not_split_ties` is a blocking
  asset check, because a regression to `ntile` still yields five tidy buckets and
  a plausible segment mix.
  - **`bin_quantiles` replaced `qcut` when Polars 2.0 deprecated it**, and
    scores all 5,881 customers identically on R, F and M. Polars offers two
    replacements and only this one fits: `bin_ranks` splits on position, which
    is `ntile` again. `right_closed=True` is load-bearing, because the bins
    default to left-closed and on frequency that moves 3,227 scores and empties
    the bottom quintile. It is marked experimental, so the transform's tests and
    the asset check are what hold it. `labels=False` returns the bin index,
    which also retired `qcut`'s trap: a Categorical cast straight to an integer
    gives its dictionary index, not the label.
  - **Monetary is null for 28 customers, and the check now says so rather than
    not looking.** `monetary_gbp` is `net_revenue_gbp`, which `dim_retail_customer`
    already publishes as null for the customers whose orders held no revenue
    line — so `bin_quantiles` returns null and `concat_str`/`+` propagate it into
    `rfm_cell` and `rfm_total`. Kept null rather than coalesced to 0: a 0 scores
    them into the bottom quintile, which reads as "measured, worth nothing"
    instead of "nothing to measure". `segment` is unaffected, because the grid is
    R and F only. Two things this cost: `rfm_scores_do_not_split_ties` tested
    only `segment is null` and so could not see any of it, and Polars sorts nulls
    **first**, so a descending sort opened the table with the 28 least
    informative rows in the file. `nulls_last=True`, and the check now asserts
    the nulls fall exactly where monetary is null and nowhere else.
  - **`as_of_date` is a required parameter with no default.** Recency against
    `date.today()` makes every customer in a 2011 extract equally and
    enormously lapsed, and the segmentation quietly becomes a frequency ranking.
    It is read from the data and shipped as a column.
  - **The segment map is a 25-cell grid, not a rule list.** The widely-copied
    version ("Champions: R>=4 and F>=4", "Loyal: R>=3 and F>=3", …) has
    *overlapping* conditions, so the label depends on branch order — invisible in
    review. Monetary is deliberately not in the grid: R and F say what the
    relationship is doing, M says what it is worth.
  - **Recency runs to `last_purchase_date`, never to `last_order_date`.** The
    second is the last invoice of any kind, and 638 customers (10.8%) return
    something after their last order, a median of 9 days and up to 494 later.
    Measured to the return, they score as recent buyers: 235 recency scores and
    148 segments moved when recency moved to the purchase, in both directions,
    because the quintile break points move with them. Both dates ship in
    `analytics.retail_rfm`, so the table says what `recency_days` counts to.
  - Champions are 14.9% of the identified base and 62.5% of its revenue.
### First-order value against lifetime value

- **`dim_retail_customer.first_order_gbp` is the page's only forward-looking
  number, and the statistic that describes it is not the obvious one.** Pearson
  *r* against lifetime value is 0.643 and is almost entirely one customer: drop
  the single largest first order (£33,168 → £233,804) and it falls to **0.400**;
  under £5,000 it is 0.348. The **rank** correlation does not move — 0.598,
  0.598, 0.595 across the same three cuts — so that is what the page quotes,
  with the quintile medians (£190 → £406 → £705 → £892 → £1,904, repeat rate
  58% → 78%) as what it means in money. A Pearson *r* on a heavy-tailed money
  column is a statistic about the tail.
  - **An invoice, not a day.** `n_orders` counts invoices, so "order" has to
    mean the same thing in both columns — and 393 of the 5,881 customers bought
    twice on the day they arrived, so the choice moves the number. Ranking is on
    `min(invoice_ts)` (83 invoices carry more than one timestamp) then on
    `invoice`, because 11 customers opened two at the same minute and a
    non-deterministic tie-break is a column that changes between builds.
  - **Null for the 47 whose first invoice held no product line** — a `Manual`
    adjustment or the test SKU. Same `filter (where is_revenue_line)` shape as
    `net_revenue_gbp`, which is already null for 28 customers, so this is the
    model's existing convention rather than a new one.
  - **`first_order_gbp <= net_revenue_gbp` is true by construction and fails as
    a test, on about 5% of customers.** Every one is a one-order customer where the two
    columns are the same money summed in a different order; the excess tops out
    at 1.8e-12. Comparing two independently-summed doubles for containment is a
    float-equality test wearing an inequality. The shipped test is
    `accepted_range {min_value: 0}`, which is the same guarantee without the
    arithmetic.
  - **The chart cost four Evidence gotchas**, all written up in
    `reports/README.md`: a scatter over ECharts' `progressiveThreshold: 3000`
    never finishes rendering, `yLog=true` in markdown is the *string* `"true"`
    and leaves the axis linear, there is no `xLog` prop at all, and `> 0` is not
    a safe filter for a log axis when two customers carry 1e-14 of float residue.
  - `ntile(5)` is correct for the quintile table and wrong for the RFM scoring
    two sections below it, which is worth reading as a pair. A near-continuous
    currency column has almost no ties to split; `frequency` has 1,626 customers
    on one value.

### The revenue bridge (`agent/bridge.py`, `just explain-change`)

`explain_change(con, year_a, year_b, currency)` explains a change in net
revenue as volume, mix, price, new SKUs, discontinued SKUs, returns and FX,
then one step from net revenue to everything invoiced. It is deterministic
Python over `fct_retail_order_line`, written to be called by an agent, never
reimplemented by one. The bar set and what it was chosen over are
[`docs/decisions/0014-the-revenue-bridge-bars.md`](../../../docs/decisions/0014-the-revenue-bridge-bars.md).

- **The window comes from the fact's first and last `invoice_date`, never from
  a year's own last sale.** 2010's last sale is 23 Dec because the business
  closes over New Year; read as the end of coverage, a closure becomes missing
  data. 2010 against 2011 is compared over 1 Jan–9 Dec: net revenue **rises
  1.30% in EUR, where the full years show a fall of 2.71%**, and pro-rating
  2011 instead reads +4.84% in GBP
  ([`docs/decisions/0013-compare-aligned-periods.md`](../../../docs/decisions/0013-compare-aligned-periods.md)).
- **Every aggregate becomes a `Fraction`**, so the bars sum to the change with
  `==`. As floats the GBP bars miss by about 1e-9, which makes the identity
  useless as a test.
- **The identity cannot catch a wrong formula**: price is what is left after
  volume and mix, so the bars sum to the change whatever those compute.
  Pricing year b's units at year b's prices leaves the sum test green; only
  `tests/test_bridge.py`'s hand-worked values go red.
- **`render` prints every subtotal a reader would want**, and
  `alignment_note(bridge)` is the sentence an answer must carry when the years
  were cut. Against a local 8B model through Ollama, the first version's
  output got every bar copied correctly and two sums of bars invented; with
  the subtotals printed it invented none. Neither version got the model to
  repeat the unaligned figure, so a caller that paraphrases the bridge appends
  the note itself — `agent/loop.py` does (`just ask`,
  [`docs/FINANCE_AGENT.md`](../../../docs/FINANCE_AGENT.md)). `just mcp-server`,
  whose client writes the answer, cannot: it sends the note as a second block
  that asks to be quoted verbatim.
- **Totals and breakdowns go through `just metric`** (`agent/metrics.py`), over
  the metrics in `_retail_metrics.yml`, not through a new `sum`; what each mart's
  columns mean is `just describe-model <model>`. The metric rules are
  `contracts-and-data-quality`.
- **The answer for 2010 → 2011 is mostly churn**: continuing SKUs sold fewer
  units (volume −€1.85m) at slightly lower prices (−€0.23m) with a richer mix
  (+€0.65m), and new SKUs (+€2.74m) more than replaced it.

### Where retail touches the rest of the warehouse

- **`country_iso3` is what makes "retail" and "the country domain" one
  warehouse**, and it exists because the source's country column is a label
  rather than a key. `retail_country_map` (a seed, group `retail`) resolves all
  43 of the extract's labels once, in `stg_retail_lines`; the fact, the returns
  fact, the customer dimension and `analytics.retail_rfm` all carry it. Revenue
  by `region` or `income_group`, or revenue beside the electricity price a
  market pays, is a join now and was impossible before.
  - **34 of the 43 match `dim_country_year.country_name` exactly, which is the
    trap rather than the good news.** A join on name succeeds silently for those
    and drops the other nine: 19,721 lines and GBP 647,112, and `EIRE` alone is
    GBP 610,244 — the retailer's *second-largest market* — so a regional rollup
    built that way loses Ireland and looks complete.
  - **Six labels are human judgements.** `EIRE`→IRL, `RSA`→ZAF, `USA`→USA,
    `Czech Republic`→CZE (the dimension says Czechia), `Hong Kong`→HKG (Hong
    Kong SAR, China), and `Korea`→**KOR, not PRK**: the dimension carries both
    Koreas, the extract has no second Korea label, and a UK gift wholesaler's 63
    lines are not going to Pyongyang. Three more resolve to nothing on purpose —
    `European Community` and `West Indies` are groups of countries and
    `Unspecified` is the source's own unknown, 871 lines and GBP 11,515 between
    them.
  - **`country_iso3` here means "the code the country dimension uses", not
    ISO 3166-1.** `Channel Islands` is `CHI`, a World Bank pseudo-code; ISO would
    split it into JEY and GGY. The dimension is the authority because the
    dimension is what the code has to join to.
  - **The left join is load-bearing and an inner join is the silent version.**
    An inner join deletes the rows it cannot resolve — and then
    `relationships(country → retail_country_map)`, the test whose whole job is to
    name an unmapped label, *passes*, because the rows it would have read are the
    ones that were deleted. Measured against a warehouse copy by removing `EIRE`
    from the seed and making the join inner: **17,689 lines and GBP 610,244 gone,
    four customers with them, and all 90 nodes green.**
    `dbt_utils.equal_rowcount` cannot see it either — it compares
    `stg_retail_lines` to `fct_retail_order_line`, which is downstream and
    shrinks by the same amount. `stg_retail_lines_keeps_a_line_whose_country_the_map_has_never_seen`
    is the unit test that does, and its fourth fixture row — a label absent from
    the *mocked* map — is the whole test.
  - **`dim_retail_customer` takes the code with `max_by`, not `max`.** 13
    customers transact from two countries; two independent aggregates can name
    one country and code another.

- **The FX carry-forward stops being theoretical here.** 136,933 lines (13.1%)
  convert on a rate the ECB published earlier, and **every one falls on a
  weekend**, all but 402 of them on a Sunday: this business trades on Sundays and
  hardly ever on Saturdays (136,531 lines against 402), and it closes on exactly the days TARGET does, so no weekday closure ever
  coincides with an order. A model assuming "weekend" means Saturday and Sunday
  equally reads it backwards.
- **`fct_retail_order_line` carries a plain `year` beside `iso_year`.** The two
  agree on every row *only* because the business shuts 23 December to 4 January,
  so nothing lands on the three days a year where ISO week 1 crosses the new
  year. Grouping by `iso_year` where a calendar year is meant would be correct
  today and wrong the first New Year they trade.
- **The fixture is selected by shape, not sampled.** A 4% random draw keeps the
  volume and loses all six `A` adjustments and the single positive `C` line.
  `RETAIL_FIXTURE_SELECTION` in `scripts/record_fixtures.py` picks each shape
  explicitly and `tests/test_fixtures.py` asserts they survive. At 1.88 MB it is
  the largest file in the repo.
