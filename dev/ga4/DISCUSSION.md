# GA4 star schema: where the prototype stands and what changes next

Notes from the review of 2026-12-11. This branch is a **prototype to discuss, not to merge as is**: it ports the GA4
Dataform template (`ga4_core`) onto Interloper's compute/storage assets, and the review changed several of its
decisions. This file records them so the work can continue from here.

## What the branch does

- **`feat:` incremental tables** (core, BigQuery, DuckDB tests): `il.Table(incremental=True, input_offsets=...,
  cluster_by=..., partition_by=...)` builds one partition at a time and skips a day whose inputs were not modified
  since it was built. The check reads metadata only, so a skipped day costs nothing. Destinations gain three hooks
  (`partition_modified`, `changed_days`, `stored_otherwise`) whose defaults always rebuild; BigQuery overrides them
  and writes a day as one `WRITE_TRUNCATE` query job into `table$YYYYMMDD`.
- **`fix(google-cloud):`** BigQuery falls back to application default credentials when no connection is set.
- **`feat(assets):`** the `google_analytics4_star_schema` source: `fact_events`, `fact_sessions`, `fact_page_views`,
  `fact_items`, `fact_transactions`, `fact_refunds`, `quality_daily`, `dim_users`, `dim_properties`, every table
  `<table>__<property_id>`. Event parameters and user properties listed in the source's configuration become typed
  columns of `fact_events`.
- **`refactor(assets)!:`** the GA4 export source publishes only its `events` reference.
- **`feat(app):`** a read-only view of a source's configuration in file mode. Demo only, to be dropped.

Run it with `uv run interloper dev -f dev/ga4/collection.yaml` (see the comments in that file). Validated against the
Dataform template on a test property: identical row counts and column values for November, and a rerun skips every
unchanged day.

## What the review decided

1. **Keep the framework surface small.** `incremental`, `input_offsets` and `cluster_by` on `il.Table` add a lot of
   developer surface at once, and surface cannot be walked back, whereas logic can change freely. Clustering is
   BigQuery-specific and sits oddly under storage while partitioning is declared on the asset.
   Direction: options specific to BigQuery move into the Google Cloud extension (for instance a BigQuery-specific
   asset or view decorator), not into core's `Table`. Partitioning as a configurable attribute of an instance is
   being looked at separately.
2. **Write mode is open.** `WRITE_TRUNCATE` of one partition (one atomic job) versus delete plus insert (the current
   default of `DatabaseDestination.write_query`). Either is acceptable; pick one deliberately and say why.
3. **Explicit column names.** `ep_<name>` and `up_<name>` become explicit prefixes, consistent with the export's own
   naming (`event_params`, `user_properties`), for example `event_param_<name>` and `user_property_<name>`. Explicit
   and consistent beats short.
4. **`quality_daily` leaves the star schema.** A star schema holds facts and dimensions only; data quality becomes its
   own asset (or source), where it can also grow.
5. **The GA4 star schema moves to a private extension**, following the `campaign-matcher` model: its own repository
   with its manifest, published to the group's package registry and appended to the production images by adding a
   line to the images repository's `extensions.txt`.
6. **Keep the table and column names of the Dataform template**, so a project on the template can move to Interloper
   and keep its downstream reports.

## The open question to settle first

The private extension can only use what public Interloper ships: production images install it with `--no-deps` on
top of the public image. So where the cost-saving logic (build a day once, skip what did not change) lives decides
the rest:

- **A. Public Interloper, reshaped.** A BigQuery-specific asset in the Google Cloud extension owns clustering and
  incremental builds; core's `Table` stays as it is. Every future star schema benefits. Needs agreement on the surface
  first.
- **B. Inside the private GA4 package.** The GA4 source decides which days to rebuild and issues its own jobs. No
  framework surface, but it repeats what the framework should own.
- **C. No skipping.** Opinionated fixed lookback windows (for example 3 days for every table). Simplest; it pays to
  reread the window on every run, which is significant for large properties.

Current leaning: **A**, with the GA4 package written so it does not depend on the exact shape A takes.

## Next steps

| # | Step | Owner |
|---|---|---|
| 1 | Settle where the cost-saving logic lives (A, B or C above) and the shape of its surface | Alvaro and Guillaume |
| 2 | Decide the write mode (`WRITE_TRUNCATE` or delete plus insert) | Alvaro and Guillaume |
| 3 | Rework the framework part to the agreed surface; drop the options added to `il.Table` | Alvaro |
| 4 | Create the private repository for the GA4 star schema on the `campaign-matcher` model and move the source there | Alvaro |
| 5 | Rename the promoted columns to explicit prefixes | Alvaro |
| 6 | Move `quality_daily` out into a data quality asset | Alvaro |
| 7 | Add the remaining properties of the first client to its configuration | Alvaro |
| 8 | Look into partitioning as a configurable attribute of an instance | Guillaume |
| 9 | Improve editing a source's configuration in the app (the read-only view here is a stopgap) | Guillaume |

Also raised during the prototype and still open: a configuration change (a new parameter) does not invalidate days
already built; an empty partition counts as not built, so tables with no rows are rebuilt on every run; and a build
record kept in Interloper's database would make the skip work on any warehouse.
