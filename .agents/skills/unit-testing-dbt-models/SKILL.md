---
name: unit-testing-dbt-models
description: The dbt models that carry unit tests and what mutating each one proved — the method (break the model against a warehouse copy, record what moves), the fixtures that separate an ordering from its permutations, and the defects the data tests could not see. Use when adding or changing a dbt unit test, judging whether a model's data tests are adequate, or investigating a model that is not reproducible between builds.
---

# Unit testing the models (`dbt/models/**/_unit_tests.yml`)

The unit tests exist because a data test cannot
see a wrong answer that is a legal one, and every one of them was written after
mutating the model and watching its data tests stay green. This file is the
record of those mutations — what moved, what did not, and which fixture shapes
are strong enough to catch them.

The models are listed under *Warehouse schemas* in `AGENTS.md`; the domain
reasoning behind each is in `compliance-models`, `retail-models` and
`currency-and-calendar`.

## The method

- **The way a test here earns its place is mutation, and the method has three
  traps.** Break the model in a plausible way against a *copy* of the warehouse
  (`WAREHOUSE_PATH` at an absolute path — `just dbt-build` targets the real
  one), run its full data-test suite, and record the number that moves. "Nothing
  went red" is the finding, not the all-clear: across the seven models mutated
  this way — `stg_retail_lines`, `fct_cbam_exposure`, `fct_fx_rates_daily`,
  `fct_fx_rates_periods`, `fct_retail_returns`, `fct_retail_customer_cohorts`,
  `dim_retail_customer` — 38 mutations were run and the data tests caught 5.
  - **Run the unmutated baseline inside every batch.** A mutation that fails to
    *apply* is indistinguishable from a test that caught it, and both happened
    here — a `sed` pattern that spanned a hard wrap matched nothing, and a `cd`
    inside a shell function broke every relative path in the loop. The tell in
    both cases was the baseline row disagreeing with itself.
  - **Restore from a copy, never `git checkout <file>`.** During this work the
    tree is dirty by definition; `git checkout` is a revert to HEAD, not an
    undo, and it destroyed a round of uncommitted edits to three files.
  - **`dbt build --select <model>` cannot tell you which tests caught a
    mutation.** A failing unit test skips everything downstream of it, the
    model included — so the run stops after the first red one and reports
    `SKIP=25`. Reading that as "one test caught it" is wrong twice over: it
    names an arbitrary member of the red set, and it hides how many others
    fired. Measured here on the CBAM grid join, where the single name reported
    was a *different* test on two consecutive runs. Run the two phases
    separately — `dbt test --select <model>,test_type:unit`, which has no model
    build to skip and so runs every one, then `dbt build --select <model>
    --exclude test_type:unit` for the data tests against the mutated model.

## Claims the method had to correct

- **A join is not a census.** The FX periods staleness gap was sized by comparing
  the period-ends two models share — five rows — and was 22: the daily model stops
  emitting rows for a currency that leaves the ECB panel, which took the worst
  rows out of both sides of the comparison. To ask how often two models disagree,
  first count the rows only one of them has.
- **A fix that moves no number needs the part of it that does.** Restricting
  `fct_cbam_exposure`'s cleanest-source baseline to listed countries changes no
  cell, so only a fixture can hold it; the half that could be made visible — the
  fallback row's own excess, now null — is held by an `expression_is_true`. When a
  correctness fix is invisible in the data, look for the part that can be made to
  show.
- **A correct number reused for a different claim is a wrong number.** A review
  quoted the 70,174 lines *in* tied groups as the lines the tie-break *dropped*
  (36,656): a real figure with a new meaning, which no scanner can see.
- **Read a red set as candidates.** A unit test whose input is mocked `rows: []`
  goes red on any inner join, guarding nothing.

## The models, and what mutating each one proved

- **The unit tests exist because a data test cannot see a wrong answer that is
  a legal one.** `dim_date`'s
  `fiscal_quarter` carries `accepted_range 1-4`, which is what caught the
  `/3 + 1` float-division bug at quarter *5*. Change the same expression to `/ 4`
  and every fiscal quarter in the warehouse is wrong while **every data test on
  the model passes** — measured, not argued. Its three unit tests fail on it.
  `fiscal_year_start_date` and `fiscal_year_end_date` had no test of any kind
  before this.
- **`overrides.vars` is the real reason to unit test this model.**
  `fiscal_year_start_month` is configurable and the warehouse only ever builds
  `4`, so eleven of the twelve policies the model claims to support were untested
  *by construction*. The tests pin April, January (where `fiscal_year` must
  collapse onto `year`) and July (where the boundary falls mid-calendar-year).
  No data test can reach a value the project never builds.
- **`stg_retail_lines` is the other model, and there the blind spot is
  `accepted_values`.** It is two `case` expressions —
  `invoice_type` and `item_type` — and two boolean flags built off them,
  `is_stock_write_off` and `is_revenue_line`. `accepted_values`
  proves an answer is *in* the list, never that it is the right member of it. A
  misclassification moves money between buckets without changing any total, so no
  row-level constraint can see it. Mutated against a warehouse copy, running the
  model's data tests each time: dropping `upper()` from `stock_code` moves net
  revenue by **+GBP 1,702** and all pass; sending `AMAZONFEE` to `product`
  moves it by **-GBP 221,521** and all pass; removing
  `invoice_type <> 'adjustment'` from `is_revenue_line` changes **nothing at all**
  and all 19 pass. Only the fourth mutation goes red — `is_stock_write_off`
  losing its `invoice_type` term takes the flag from 3,393 rows to 22,557 — and
  only as a side effect of `stg_retail_write_offs_are_never_priced`, which
  notices because cancellations carry a price.
  - **The `upper()` number is the one to remember, because its scale is
    invisible.** Five lowercase `m` lines is what the model's comment warns
    about; the cost is actually the vouchers, because **all 100 of them arrive
    lowercase** (`gift_0001_20`, never `GIFT_`). The `voucher` branch is
    reachable *only* through the case fold, so dropping it books the entire
    family as product. The source also sends one bare `GIFT`, which is a product
    — the underscore in the pattern is doing work.
  - **The adjustment clause is the retail equivalent of the eleven unbuilt
    fiscal policies.** No `A` invoice has ever carried a product code, so
    `invoice_type <> 'adjustment'` has never once been the deciding term and
    nothing in the data can reach it. The unit test poses the row the source has
    not sent.
  - **Two more of that shape were closed, and one of them was a
    real inconsistency rather than a dormant clause.** `country` was
    `trim(country)` while its two neighbours in the same select list were
    `nullif(trim(...), '')`, so a blank country would have survived as `''` and
    joined the seed as a 44th label — a country in its own right, and one the
    `relationships` test could not name, because a *null* code is what that test
    skips. Unreachable today (0 null and 0 blank countries in 1,044,848 rows),
    so putting the `nullif` back moves nothing and taking it away again is
    **PASS=83, ERROR=0**; two fixture rows are the whole guard.
  - **`invoice_date` had no test of any kind, and the interesting part is how
    hard it is to make its hazard visible.** The string `invoice_ts` appeared
    nowhere in `staging/_unit_tests.yml`, so `cast(invoice_ts as date)` was
    unchecked while feeding `invoice_month`, every cohort grain and the RFM
    recency window. The hazard `RETAIL_COLUMNS` warns about is dlt typing the
    column `TIMESTAMP WITH TIME ZONE`, which renders a naive 07:45 as
    08:45+01:00 on a CET machine — and **at that offset not one of the
    1,044,848 rows changes date**, because the tills run 06:10 to 21:52 and
    nothing is within two hours of midnight. Push the drift to six hours and
    **27,340 order lines move to a different date, 521 of them onto a month that
    contradicts the `invoice_month` the ingest layer computed from the same
    column — and the build is still PASS=83, ERROR=0.** Two derivations of one
    fact, in two layers, with nothing comparing them; the fixture states the
    relation at 23:45, 23:59 on New Year's Eve and midnight exactly.
- **`fct_cbam_exposure` is the third, and the hardest of the three to test any
  other way.** It is a table of euro costs with a statutory deadline whose every
  figure is plausible, transcribed from a legal instrument — so there is no
  independent quantity to check the numbers against and its data tests are
  `not_null` and `accepted_range` with bounds that have to be generous, bar the
  two added with the route fix and the excess-window fix below. What is
  left to test is the *rules*. Mutated against a warehouse copy: resolving the
  fallback **per column instead of per row** changes not one number in the
  warehouse and every data test passes; **letting the annex's fallback row into
  the `excess_over_cleanest_source` window** also changes not one number, and
  every data test passes; **hardcoding the mark-up at 10/20/30** moves the
  fertiliser average from EUR 105.76 to EUR 115.18 a tonne, all passing;
  partitioning `excess_over_cleanest_source` **by product group instead of by
  good** takes the total from 18,153 t to 29,469 t, all passing. Two go red.
  `count(*)` in place of `count(<total>)` in `priced_goods` fails seven
  `not_null`s, because the 875 heading rows it lets through have no price at all;
  and **giving the fallback row an excess of its own** fails exactly one test,
  the both-directions `expression_is_true` written for it.
  It is caught because it is the only one of the four with **no near-miss**:
  `having count(*) > 0` is a tautology over a `group by` (283 goods out, not
  260), so it deletes the filter rather than weakening it. A rule that is binary
  has no plausible wrong answer; the other four do, which is the whole table.
  The unit test is still worth having, because the seven `not_null`s name the
  symptom — 875 nulls in three columns — and it names the heading rows.
  - **The excess window is the strongest unreachable-branch case here, because
    the mutation moves nothing *and* the reason it moves nothing is structural.**
    For 48 of the 260 goods the fallback cannot be strictly cheapest at all — the
    resolution rule copies it onto every listed country the annex prints "-" for,
    so a tie is guaranteed — and across the other 212 it is dearer than 87.5% of
    listed sources at the median good, narrowest margin 72%. The fixture has to
    price the fallback *below* both listed countries, which is a shape the
    regulation does not publish and, given what the mark-up is for, never should.
  - **The grid join was mocked away by every test on the model, and three
    shipped columns went untested for it.** `grid_factor_year`,
    `grid_factor_t_co2_per_mwh` and the `where is_latest_available` filter sat
    behind `- input: ref('dim_grid_emission_factors')` / `rows: []` in all three
    fixtures. Two of its rules are invisible to the data tests: making the join
    inner deletes 261 rows — 11,665 to 11,404, **including all 260 of the
    fallback rows the CBAM page reads for its headline ratio** — and replacing
    `is_latest_available` with a year literal strips the factor off 2,584 rows,
    because "latest" is per country here (2025 on 60 countries, 2024 on 59,
    2022 on one). **PASS=22, ERROR=0** for both: uniqueness holds on what is
    left, `not_null` cannot fire on rows that are gone, and this model has no
    row-count test. The third rule, the filter's presence, *is* caught — dropping
    it fans the mart out to 306,276 rows and the grain contract fails.
    - **The three older tests go red on the inner-join mutation and not one of
      them is a guard.** Their grid input is `rows: []`, so an inner join
      against an empty table deletes their whole fixture; give any of them a
      single factor row and they stop noticing. Same trap as
      `..._keeps_a_line_whose_country_the_map_has_never_seen` records for the
      country map, and the reason an empty mock is worth a second look: it can
      make a test look like a guard for a mutation it only detects by accident.
  - **Nulling is what made half of that rule data-testable, and the choice was
    the deliverable.** The open question the defect was filed with was whether
    the fallback should keep its own excess or lose it. Keeping it leaves the
    whole rule invisible to every data test forever; nulling it puts 260 cells
    in the warehouse that a test can read, and one `expression_is_true`
    (`is null = is_fallback_table`) then holds it. **Where a fix is otherwise
    unobservable, look for the half of it that can be made to show.**
  - **`markup_2026_pct` cannot be unit tested and that is the finding.** It is a
    ratio of two doubles, and the warehouse holds three distinct values of it
    that all print as `10.0` — 9.99999999999998578915, 10.00000000000000888178
    and 10.00000000000003197442. A column with no exact value can carry a range
    test and nothing else, which is the real cost of the 2026/1740 correction
    forcing the schedule from measured to asserted. The fixtures pick totals that
    *are* exact under the mark-up (2.5, 5, 10, 20, 40, 80 for 10/20/30%; 50 and
    almost nothing else for the fertilisers' 1%) so the certificate columns can
    be compared at all.
  - **`production_route_code` has to follow the row-level fallback rule, and
    "consistent by luck" is the wrong reading of a null.** Read off the
    country's row while direct, indirect and total come from the fallback — the
    exact split the rule exists to forbid — the *output* is uniformly null on
    all 755 fallen-back rows, which looks benign; the *input* is not. 202 of
    those rows take their tonnages from a fallback row that carries a route, and
    the mart discards it: six rows of grey hydraulic cement hold an identical
    1.28 / 0.09 / 1.37, the fallback row showing route `A` and the five countries
    using that same number showing blank. "1.37 tCO2e/t with no production route" is a row Annex I does
    not publish. The route comes off the row the tonnages came from.
    - **Nothing moved but the metadata**, which is why it survived. 202 rows
      gained a route, the row count held at 11,665 and the euro total held at
      EUR 2,462,927.40 to the cent. Every `accepted_range` and `not_null` on
      this mart is over a numeric column and the defect lived entirely in a
      VARCHAR that no test named — `_compliance.yml` gave it a `data_type` and
      nothing else. A contract pins a column's shape; only a test pins its
      meaning.
    - **The mutation table missed it because a mutation can only break a rule
      that was written down.** All four mutations targeted encoded rules; this
      was a rule the model's own comment stated in prose and the SQL never
      implemented. Read the comments as claims to check, not as documentation.
    - Held now by `dbt_utils.expression_is_true` on the column, which catches
      exactly the 202 rows when the fix is reverted. Its scope sits **in the
      expression** (`… or is_country_specific`) and not in a `config: where:`,
      because `where` makes dbt_utils wrap the model as `dbt_subquery` and the
      correlated reference then has to name that alias instead of the relation.
      `is not distinct from`, not `=`: 553 of the 755 correctly resolve to a
      null route, and `=` is unknown on a null, which `where not(...)` discards
      — the test would pass by not looking.
- **`fct_fx_rates_daily` is the fourth, and it is the one where the data tests
  look adequate and are not.** Fourteen of them: the grain, `rate_source_date <=
  date_day` (no backfill from the future), `rate_source_date = date_day` on
  published rows, positive rates, a non-negative age. **Five mutations, all
  fifteen green on every one.** Widening the cap from 7 days to 30 prices 46
  stale rows; removing the cap prices all 3,365 and leaves the model
  contradicting itself, `is_rate_stale` true beside a usable rate; `<=` to `<`
  costs 2 rows their rate; `is_rate_stale` on `>=` instead of `>` flags 2 rows
  stale *and* priced. Worst is dropping `partition by currency_code` from the
  carry window: **113,479 rows, 29.7% of the table, then quote another
  currency's fixing** — GBP's 0.7094 becomes 0.3718 — and the grain is still
  unique and every date still moves forward, so nothing sees it. Two unit tests
  catch all five.
  - **The existing tests guard direction and provenance, never identity.**
    `rate_source_date <= date_day` is a real test that stops a real bug (a
    default window frame reaching forward), and mixing currencies moves no date
    backwards, so it cannot help. Two independent properties, one asserted.
  - **A fixture for a partitioning bug has to make the partitions disagree.**
    The obvious symmetric setup — both currencies publishing on day 1 — returns
    the right answer with no partition at all, and the test is green forever.
    `fx_daily_never_carries_one_currency_rate_into_another` has BBB publishing
    *later* than AAA on every day AAA must carry, so an unpartitioned window
    hands AAA the wrong number three times out of three.
  - **What the cap refuses is worth a number.** The ISK's last fixing before the
    2008 collapse is 290.00 and the first after the nine-year gap is 125.01; the
    ARS goes 0.89130 to 1.76373 across its 26-day gap. Carrying either forward
    converts at a rate 132% and 98% from the next real quote. That is the
    argument for the cap being 7 rather than generous.
- **`fct_fx_rates_periods` is the fifth, and the only model so far where an
  existing test caught one of the mutations.** Seven mutations, six of them
  green on every data test. `avg_eur_per_unit` written as
  `1 / avg_units_per_eur` moves USD 2008 from 0.683499 to 0.679923; `max()` in
  place of `arg_max(.., rate_date)` takes USD 2014's period end from 1.2141 to
  1.3953 and **flips the sign of `period_end_vs_avg_pct`, -8.61% to +5.03%**;
  `min()` for `arg_min` puts the wrong `period_start_units_per_eur` on 16,975
  rows (85.9%); and `period_is_complete` on `<` instead of `<=` changes nothing
  at all. The two staleness mutations added with `period_end_is_stale` are the
  same shape: `>=` for `>` on the cap changes nothing (the distribution stops at
  3 days and resumes at 22, so no row sits on it), and ageing the closing fixing
  against `period_end_date` instead of `least(period_end_date,
  series_end_date)` turns 87 of the 116 open periods stale — a period that has
  not finished has a period end in the future. Averaging the dense
  `fct_fx_rates_daily` instead of the published fixings is the one that fails,
  on `fx_periods_annual_buckets_cover_every_fixing`.
  - **That test is the model to copy.** It sums `n_published_days` over the year
    buckets and compares it with the row count of `fct_fx_rates_published`, so
    the *shape* of the input is pinned rather than any value. It was written to
    guard the `dim_date` join and it catches an unrelated bug for free, which is
    what a structural assertion buys over a per-column range.
  - **`arg_max(x, rate_date)` against `max(x)` is the slip to watch for here**,
    because on a rising period they agree and the model has four columns of that
    shape. The fixture makes the period peak in the middle and close below where
    it opened, so last, first, max and min are four different numbers.
  - **The reciprocal gap is worst exactly when someone is looking.** 0.07% for
    EUR/USD in calm 2015, 0.52% in 2008 — and **11.3% for the Icelandic krona in
    2008**, which is the number that makes the rule matter rather than the USD
    one. Fixture values are chosen exact in binary floating point: mean of 0.5
    and 0.125 is 0.3125 against one over the mean of 2 and 8, which is 0.2.
  - **`period_is_complete`'s boundary is unreachable and stays that way.** No
    period ends on the series end date, so `<` and `<=` are indistinguishable in
    the warehouse; the branch is live only on the days the last fixing lands on
    a month, quarter, half or year end. `dim_date`'s eleven unbuilt fiscal
    policies and the retail `<> 'adjustment'` clause are the same category, and
    that is now three of the five models.
- **`fct_retail_returns` is the sixth, and unit-testing it turned up that the
  model is not deterministic.** Six mutations, every data test green on
  every one: checking "no prior purchase" before "no customer id" relabels the
  332 unmatchable rows; `>=` for "quantity exceeds purchase" takes matched from
  15,746 to 10,255; `<` for `quantity_is_consistent` takes consistent to 10,255;
  dropping `item_type = 'product'` from `returns` adds **1,190 rows** of
  cancelled postage and fees; the asof `>` costs 2 rows; and dropping
  `quantity > 0` from `purchases` does **nothing at all**, because every stock
  write-off is anonymous and `customer_id is not null` already excludes them
  (**PASS=16 ERROR=0** with the clause deleted, re-measured). That
  put it in the same class as `stg_retail_lines`' `<> 'adjustment'` and
  `period_is_complete`'s boundary — an argument for a fixture rather than for
  deleting the clause, which is what
  `return_matches_never_point_at_a_stock_write_off` now is: a write-off carrying
  a customer id, a shape the source has never sent, which an unfiltered
  `purchases` turns into the matched purchase with a **negative**
  `original_quantity` and a `match_status` that is still a legal value.
  - **`accepted_values` on `match_status` is the trap, and it is the same one
    `stg_retail_lines` has.** All four strings stay legal while tens of
    thousands of rows move between them, and no total changes.
  - **`quantity_is_consistent`'s `<=` is worth 5,613 rows — 34% of all
    matches** — because a complete return is the ordinary case, not an edge one.
  - **The model was not reproducible between builds, and it is a different
    mechanism from the float one.** The cause is ties in the `asof join`, which
    picks arbitrarily among rows tied on its inequality key, and enough of this
    purchase universe is tied that `matched` and `sum(original_quantity)` both
    moved across consecutive runs on byte-identical sources.
    `dim_retail_customer` had already met this and settled it by ranking on
    `min(invoice_ts)` then `invoice`; `int_retail_return_matches` now does the
    same in a `match_candidates` CTE, a `qualify row_number()` on
    `(invoice, line_number)`. Three builds now agree to the penny. It mattered
    more here than there — the table ships as Parquet in the release and feeds
    `reports/pages/retail.md`, so figures moved between releases with no
    upstream change.
    - **The figures live in the model, in the comment above
      `match_candidates`, and nowhere else on purpose.** How many groups are
      tied, how deep, how many returns land on one, and what choosing a line
      instead of summing costs were written out in four places — this file
      among them — so one re-measurement took four edits, and the copy that got
      missed would have looked exactly as authoritative as the three that did
      not. Read them there.
    - **The tie-break picks one line and deliberately does not sum them, and
      the consequence outlives the digits**: most of the tied rows flagged
      'matched, quantity exceeds purchase' would be plain matches if the tied
      lines were added up — the customer did buy that many, across two lines of
      one order — so **that bucket is an upper bound on "the rule found the
      wrong sale", not a count of it.** Summing is a re-specification of the
      matching rule (`original_line_number` would have nothing to point at) and
      belongs in its own decision, not inside a determinism fix.
    - **A tie-break fixture has to separate the ordering from its permutations.**
      The first version put the winning row on both the lowest invoice *and* the
      lowest line number, so `order by line_number, invoice` passed it too. It
      now puts the lowest line number on the highest invoice, and all three
      permutations fail.
    - **…and that was still not enough: for a week the test did not catch the
      tie-break being deleted outright.** Separating the three *orderings* says
      nothing about separating "ordered" from "not ordered at all". Delete the
      `qualify` and `return_matches_break_a_tied_purchase_the_same_way_every_build`
      passed — measured at the commit *before* the test
      moved to `int_retail_return_matches`, so it was the test's own blind spot
      and not something the move introduced. **Fixed**, and the
      repair is worth more than the defect, because the first diagnosis was wrong.
      - **The mechanism is DuckDB's *parallel* asof join, not a deterministic
        reordering.** The first reading was that dbt's `union all` of literal
        selects fed the join in an order that made it land on the tie-break's
        row anyway. It does not: over 300 runs of the compiled unit-test SQL the
        un-tie-broken join returned **all three** tied rows — 135 / 86 / 79. At
        `threads=1` it is deterministic and takes the first-listed row; at 2, 4
        and 8 it spreads. So the old test was not blind, it was **flaky against
        its own mutation**, passing 28.7% of runs (287/1,000) — which is how it
        passed the two spot-checks that pronounced it broken-but-stable.
      - **No fixture can make this certain, and that is a property of the bug.**
        The mutated model returns *some* member of the tie group and the
        tie-break's answer is always a member of that group, so every possible
        expectation is reachable by luck. Row count cannot separate them either:
        an `asof join` returns exactly one row per left row with or without the
        `qualify` (50/50 runs, both ways). The test can only make a false pass
        unlikely, and must say by how much.
      - **Tie groups draw independently; extra probes into one group do not.**
        Three return lines matching the *same* tied group gave identical picks
        in 300/300 runs — the arbitrary choice is made once per group, so a
        second return buys nothing and a second *group* multiplies. Four groups
        take the false pass from 28.7% to **1.1%** (22/2,000), and to **0%**
        single-threaded. The healthy model stays deterministic at 1, 2, 4 and 8
        threads (100/100 each), so the strengthened test is never flaky in CI:
        the nondeterminism exists only while the model is already broken.
      - **Never list the winner first.** `dim_retail_customer`'s fixture below
        puts its three winners last, first and in the middle, to defeat a
        *positional rule* — right for a mutation that deterministically takes
        one position (there, the first-listed row 92.5% of the time). Against a
        random draw a winner-first group contributes almost nothing, because
        first is exactly what the broken join picks. Vary the winner's position
        among the **non-first** ones: 3rd of 3, 2nd of 3, 4th of 5, 2nd of 3.
      - **The fix was already written on this page, for another model.** The
        `dim_retail_customer` bullet below records "a test for a
        non-determinism bug can itself be flaky" and the three-tied-customers
        repair — learned there, and never carried across to the model whose
        precedent it *was*. A lesson filed under one model is not a lesson
        applied to the tree.
      - Do not "fix" it by reordering the existing rows: that pins the current
        arbitrary pick, which is the bug wearing the fix's clothes. Group 1 is
        unchanged for exactly that reason; the other three were appended.
      - The general lesson is the one this whole page is built on, one turn
        further round: a mutation that a test survives is a finding about the
        *test* — and **a mutation it survives only sometimes is a finding about
        what a single run can observe.** Re-run any mutation on a determinism
        guard tens of times, not once; a single green run cannot tell a blind
        test from a flaky one, and those need different repairs.
- **`fct_retail_customer_cohorts` is the seventh, and the two things that define
  the triangle's *edge* were both untested.** Six mutations against its data
  tests: `<=` to `<` on the ragged bound deletes the newest diagonal of every
  cohort (325 rows to 300, taking 615 active customers and GBP 342k with it),
  and `is_complete_period` inverted relabels every still-open period as
  finished — both green. Only two go red, both on
  `fct_retail_cohorts_month_zero_is_full_retention`, which is the shape worth
  copying: it pins a *structural* property (a cohort is defined by its first
  purchase, so month zero is 100% by construction) rather than a value.
  - **The two filters either side of a ratio are separately correct and jointly
    unanchored.** `active_customers` counts on `invoice_type = 'sale' and
    quantity > 0` because it must agree with `dim_retail_customer`; the money
    sums on `is_revenue_line`. So a customer whose only purchase that month was
    postage is active and worth nothing, and
    `revenue_per_active_customer_gbp` is a ratio across two populations — 88 of
    25,598 active customer-months, 0.34%. The structural test anchors one end
    only, which is why the mutation is invisible.
- **`dim_retail_customer` is the eighth, and it is the model the returns fix
  *learned its rule from*.** Its data tests, every one of them on
  a date, a count or an identifier — not one on money. Eight mutations, **none
  caught**: `min(country)` for `max` relabels 13 customers, the repeat flag on
  `>= 1` makes all 5,881 repeat customers, `n_orders` over every invoice type
  moves it 36,975 to 44,811, and dropping the sign flip takes the mean return
  rate from +5.81% to -5.81%.
  - **The ninth defect was not reachable by mutation at all, and that is the
    lesson.** `max_by(country_iso3, country)` pairs the code to the label
    `max(country)` picked — but DuckDB's `arg_max` **skips rows whose value
    argument is null**, and three seed labels map to no code on purpose
    (`Unspecified`, `West Indies`, `European Community`). A customer
    transacting from `United Kingdom` and `Unspecified` therefore took the
    label `Unspecified` and the code `GBR`: a row that agrees with nothing, and
    exactly what the comment beside the line claimed to prevent. Every mutation
    in this campaign asks *what if this line said something else*; here the line
    said the right thing and the aggregate underneath it did not — so the whole
    method was blind to it, and a code review found it instead. Latent on all 13
    multi-country customers, so no data test could reach it either. The fix is a
    struct (`(max_by({ 'country_iso3': country_iso3 }, country)).country_iso3`),
    because a struct holding a null field is not itself null; the guard is a
    third fixture, which is also what finally pins `min(country)`.
  - **Dropping `, invoice` from `first_order_line`'s window makes the model
    non-reproducible**, exactly as `fct_retail_returns`' tied `asof` did. Four
    builds against byte-identical sources gave four different
    `sum(first_order_gbp)`, spread GBP 4,219, against a baseline stable to the
    penny over three runs. 10 customers have two invoices tied on their earliest
    timestamp; worst single swing GBP 1,182.10. The `fct_retail_returns`
    bullet above already cited this model as the *precedent* for that fix — the rule was learned here, applied
    there, unit tested there, and left unpinned here for the whole time.
  - **A test for a non-determinism bug can itself be flaky, and the first
    version was.** With the tie-break deleted DuckDB returns the first-listed
    row 92.5% of the time and the *correct* one by luck 5% (40 trials), so a
    fixture with one tied customer passes a broken model about one run in
    twenty — observed, on the third verification run. The fix is three tied
    customers with the winner listed last, first and in the middle, so no
    positional rule satisfies all three and luck has to strike three times.
    Verified 8/8 red afterwards. **Re-run a mutation several times whenever the
    bug it encodes is itself non-deterministic**; one green is not a survival.
  - **A mutation whose effect another line cancels is not evidence either way.**
    Turning the join to `first_purchase` into a `left join` changed nothing,
    because the inner join to `first_order_value` is fed from the same
    `purchases` CTE and still drops the same 61 customers. It reads as a
    survivor and is not one — it never reached the rule. Score it separately or
    it inflates the "nothing went red" count.
  - **Asserting a column is not pinning it.** The first fixture asserted
    `first_order_date` while every customer in it bought on exactly one day, so
    `min(invoice_date)` and `max` returned the same answer and the mutation
    swapping them passed. A column needs an input where the candidate
    implementations *disagree*, which is the same lesson as the FX partitioning
    fixture and `lake_matches_warehouse`' two drift cases.
- **`fct_country_weather_year` is the ninth, and it is the only one so far where
  the *test's own premise* was the defect.** `_country_stats.yml` carried a
  `dbt_utils.expression_is_true` under a comment claiming the `(max + min)/2`
  degree-day convention "runs warmer than the mean-based one, never colder", by
  construction, and that this was therefore the one test catching the two totals
  being swapped. The expression was actually `hdd_minmax_total >= 0 and
  hdd_total >= 0` — non-negativity already carried by `not_null` and two
  `accepted_range {min_value: 0}`, and **invariant under the swap it claimed to
  catch**. Swapping the columns in the final SELECT builds cleanly and **every
  data test on `fct_country_weather_year` passes**, with DEU 2022 reading
  2140.15 for 2133.10.
  - **The ordering it asserted is false, so the "obvious" fix reddens the
    build**: the midpoint total is the larger in 49.7% of the archive's rows
    (`weather-models` has the measurement). Encoding the comment as an
    expression is the one repair to avoid.
  - **So the fixture puts a country on each side of it.** AAA's midpoint total
    lands above its mean-based one, BBB's below, which pins that the columns are
    distinguishable *without* asserting an order between them. This is the
    `fct_fx_rates_daily` partitioning lesson in a new shape: there the symmetric
    fixture was green against a broken model, here a fixture with both gaps
    pointing the same way would quietly license the false claim.
  - **A comment is a claim, and this repo's own rule found it late.**
    `fct_cbam_exposure`'s route defect is filed above as "read the comments as
    claims to check, not as documentation" — that was a rule the SQL never
    implemented. This is the same failure one level up: prose asserting a
    physical relationship, sitting directly on top of a test that did not
    encode it, so nothing could notice the relationship was false. The
    verification is one query, and it was never run.

- **`fct_co2_estimate_versions` is the tenth, and it held the `dim_retail_customer`
  trap for the whole time that bullet existed.** Its first and latest estimates
  were bare `arg_min`/`arg_max`, which skip a null value, and the snapshot
  keeps null estimates (126 country-years). An estimate OWID adds to a null year
  would read first = latest = the new value, and one set to null would keep the
  old value as the latest: revised, and unchanged. Latent, because nothing has
  been revised yet, so no data test and no number could show it; a code review
  found it. The fix is the same struct idiom, and the unit test mocks the
  snapshot as an input, with a year set to null, an added year and an ordinary
  revision; the bare aggregates fail it. **Grep the tree for a trap when it is
  first fixed**: the grid-factor snapshot uses the same aggregate and is safe
  only because it stores no nulls. A country-year OWID deletes outright is a
  separate gap the fix does not touch: the snapshot closes its row without a
  new version, and the model never reads `dbt_valid_to`.
- **`expect` is full-set equality, so a model that generates its own rows needs a
  fixture file.** `dim_date` expands its bounds to whole calendar years, so any
  mocked `stg_fx_rates` inside one year yields 366 rows and all 366 must be
  listed. They live in `dbt/tests/fixtures/` (dbt's `test-paths`, *not* the
  Python `tests/fixtures/ingest/`) — and `.gitignore` needed
  `!dbt/tests/fixtures/*.csv`, because the blanket `*.csv` there had exactly one
  exception for the seeds. Without it `dbt test` passes locally against files git
  never took and CI fails on a missing fixture. `stg_retail_lines` is 1:1 on its
  input, so its cases are inline `dict` rows and the truth table *is* the
  fixture — the CSV files are the price of a model that generates rows, not of
  unit testing. `format: csv` and `dict` allow a subset of
  *columns*; `format: sql` does not — it fails with `Binder Error: Referenced
  column "date_key" not found`, which is how that was established.
- **The expected values are generated by a different formulation than the one
  under test** — an explicit rotation of the calendar, `[start .. 12, 1 .. start-1]`,
  position = fiscal month. An oracle that reuses the expression it is checking
  passes whatever that expression does.
