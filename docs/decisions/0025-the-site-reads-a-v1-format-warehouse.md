# 0025. The site stays on Evidence, reading a warehouse written in DuckDB's v1.0.0 storage format

Status: accepted 2026-12-01 (#216)

## Context

Evidence is the one layer here whose upstream has stopped moving. Its
open-source packages have published one release since December 2025: 40.1.8,
with `core-components` 5.4.2 and the `duckdb` connector 2.0.1, all on
2026-02-06 (the npm registry, read 2026-12-01). The DuckDB 2 upgrade meets that
stall at one point:

- **The site build reads the warehouse with DuckDB 1.4.** `evidence sources`
  opens `warehouse.duckdb` through `@duckdb/node-api` 1.4.2-r.1 and extracts each
  source query to Parquet. A visitor's browser reads only that Parquet, with
  `duckdb-wasm`, so the build's reader is the only one that meets the warehouse
  file, and it reads storage versions 64 to 67.
- **DuckDB 2.0 creates files that reader refuses.** A file at 2.0's default
  format holds 999 in its header field and is tagged `v2.0.0+`, and the sources
  step fails on it: `Trying to read a database file with version number 999, but
  we can only read versions between 64 and 67.`

The warehouse already asks for an older format. `dbt/profiles.yml` creates it
with `storage_compatibility_version: v1.0.0`, and `publish/restore_history.py`
and the export create theirs at the same value. Measured on 2026-12-01 against a
copy of the real landing zone, with DuckDB 2.0.1 and dlt 1.33.0a4, the first
dlt whose `duckdb` extra admits DuckDB 2:

- **dbt built every model from empty, with every data test passing**, and the
  file came out at format 64, tagged `v1.0.0+`. DuckDB 1.5.6 opens it.
- **Evidence built the whole site from it with no query errors**, and every
  source query returned the same row count as a DuckDB 1.5.6 build from the same
  landing zone. Its findings page, served locally, renders in a browser.
- **The same tables copied into a file at 2.0's default format reproduced the
  refusal above.** `sources:strict`, which `publish/build_report.py` runs, exits
  1 on it, so a Pages build stops before it deploys. Plain `npm run sources`
  exits 0 on the same error.

The other cost of the stall is security. On 2026-12-01 Dependabot listed 57
open advisories against `reports/package-lock.json`, across 16 packages, and
its update job failed for every one of them. The logs read give the reason as
`security_update_not_possible`: Evidence's own packages pin the vulnerable
versions. `@evidence-dev/evidence` pins `@sveltejs/kit` and
`@sveltejs/adapter-static` exactly, and `core-components` pins `echarts` at
5.6.0. Most are build and test tooling that never reaches a visitor. The
shipped JavaScript does contain `echarts` (an XSS advisory, fixed in 6.1.0) and
PrismJS (DOM clobbering). The site is static and renders only warehouse data:
its one kind of input is a dropdown whose options come from that data.

## Decision

Evidence stays the BI layer. Under DuckDB 2, the warehouse stays at
`storage_compatibility_version: v1.0.0` (format 64), at every point that creates
it. That setting keeps the site's reader working, not only the release's reader
floor, and with it the DuckDB 2 upgrade needs no change to the site.

## Rejected

- **Letting the warehouse take DuckDB 2's default format.** The site's reader
  cannot open it.
- **Handing Evidence Parquet instead of the DuckDB file.** It would end the
  coupling to the storage format, since the connection would read exported files
  rather than the warehouse. It costs an export step before every site build and
  an `initialize.sql` beside the source queries, which the connector runs before
  each one, to present the files under the schema names they read. That script's
  errors are swallowed (`.catch(() => null)` in the connector), so a mistake in
  it would surface as missing tables. It buys nothing while the v1.0.0 format
  works, and it is the first fallback, unmeasured.
- **Replacing Evidence now.** The stall and the advisories are real, but nothing
  has broken, and a replacement rewrites every page.
- **An npm `overrides` entry for the advisories.** It would run Evidence on
  versions it was never built against; the `echarts` fix is a major version.

## Consequences

- **The setting is load-bearing for the site at whichever step creates the
  file**, because it acts only at creation. In CI that is usually
  `publish/restore_history.py`, which runs before dbt and creates the warehouse
  at `PUBLISHED_STORAGE_COMPATIBILITY`. dbt creates it, through
  `dbt/profiles.yml`, on a local build from empty, under `just serve`, and in a
  Pages build with no release to borrow from or whose borrow step failed (it
  soft-fails). The export takes the same constant, and
  `test_dbt_asks_for_the_same_storage_format_as_the_release` holds the profile
  to it, so a removal fails `just test` before any build. Past that, a DuckDB 2
  build that created the file without the setting stops at the sources step,
  and the previous site keeps serving.
- **Revisit when any of these holds**, trying the Parquet hand-off before a
  replacement:
  - DuckDB stops writing the v1.0.0 storage format.
  - A table the site reads needs a type or feature that format 64 cannot store.
  - An advisory in the shipped JavaScript can be exploited with what the site
    renders, while Evidence still pins the vulnerable version.
  - Evidence stops building on the Node LTS `pages.yml` uses.
