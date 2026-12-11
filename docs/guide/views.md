# Views & references

Two kinds of asset besides the one that writes rows. A **view** materializes its definition: its
destination creates a warehouse view from what `data()` returns. A **reference** materializes
nothing: it points at a table that already exists, or at a decision table whose rows people edit
in the app, and reads it. Both are assets in every other
respect, with lineage, relations, a schema and a place in the catalog.

| | Asset | View | Reference |
|---|---|---|---|
| `data()` returns | rows | a view definition | nothing to return |
| A run | conforms and writes | creates or replaces the view | does nothing |
| `upstream.data` | the data read | the destination's reference to the upstream | |

All three are one `il.Asset` declaring two settings: `compute`, how `data()` receives its upstreams
and what its result is, and `storage`, what a run keeps it as. An asset is `compute=il.Python()`
with `storage=il.Table()`, the defaults; a view `compute=il.Sql()` with `storage=il.View()`, which
`@il.sql_view` declares; a reference `compute=None` with `storage=il.External(table, editable)`, which
`@il.reference` declares. A preset is named for its compute, then its storage, `asset` standing for
the default table. Extensions add computes: `interloper-polars` adds `Polars()`, which hands
`data()` each upstream as a lazy frame and stores the plan's result as a table, declared by
`@polars_asset` (see [Polars assets](polars.md)).

## Views

```py
@il.source
class Reporting(il.Source):
    @il.sql_view(relations={"orders": il.Relation("asset", "shop.orders", many=True)})
    def order_totals(self, orders: list[il.Upstream]) -> str:
        return " UNION ALL ".join(f"SELECT date, total FROM {upstream.data.name}" for upstream in orders)
```

A view has exactly one destination, declared like any asset's. Each upstream parameter receives
the destination's reference to that upstream in `data`: on a SQL warehouse a `TableReference`,
whose `name` is the qualified table, quoted for the dialect. The function composes the definition
from those references; a many-valued relation is a list, and the author writes the `UNION ALL`.

A raw-SQL view is written in one dialect. `@il.sql_view(compute=il.Sql("bigquery"))` pins it to
BigQuery destinations; `il.Sql()`, the default, is the author's assertion that the SQL is portable,
and it is checked against no dialect.

A view is unpartitioned and reads no upstream data, so it may sit on partitioned upstreams: it
refers to the whole table, and the warehouse resolves the query. It is recreated on every run,
cheaply and idempotently, so it reads every account its automatic relations match, those added
later included. Put it in a job after its connectors.

An upstream the view cannot refer to is left out of what `data()` receives, with a `LOG` warning
naming it: one with no destination, none this destination reaches (`reaches`, decided from
configuration: same BigQuery location, same DuckDB database), or no table there yet. A
many-valued relation's list holds only the upstreams that remain; a single-valued one receives
`None`. This is judged when the view runs, after its upstreams in the same run, so a table created
earlier in the run is there.

What the graph checks, when it is built: the view has one destination, and its dialect, when
declared, is the destination's. Anything the query gets wrong is the warehouse's verdict when the
view is created, reported as the view's failure.

### Portable views

`interloper-sql` adds `ibis_view`: each upstream's `data` is an `ibis.Table` typed from the
upstream's declared schema, the function returns an Ibis expression, and the destination compiles it
for its own dialect. The expression's columns must match the view's declared schema. The base package
depends on Ibis only; the SQLAlchemy destination lives behind `interloper-sql[postgres]`, so a package
that defines `ibis_view`s pulls in no database driver.

```py
from interloper_sql import ibis_view, union

@ibis_view(schema=Totals, relations={"orders": il.Relation("asset", "shop.orders", many=True)})
def totals(self, orders: list[il.Upstream]) -> ibis.Table:
    rows = union(orders, account_id=lambda upstream: upstream.asset.source.discriminator)
    return rows.group_by([rows.date, rows.account_id]).aggregate(total=rows.total.sum())
```

Every upstream of a `ibis_view` must declare a schema: that is what types its table.

### Query tables

`@il.sql_asset` is written like `@il.sql_view`, and `ibis_asset` like `ibis_view`, and both are
stored as a table: each run runs the query into the asset's table, so a read scans the table
instead of the query's upstreams. Use one for a query too
costly to recompute on every read, such as a dimension built from every day of raw history. The
table is created from the declared schema and keeps its columns and types (on BigQuery its modes and
descriptions too), whatever the query's own; the query's columns are matched by name. It replaces a
view of the same name, and a rebuild that fails leaves the previous rows. DuckDB and BigQuery run
queries; a query asset over any other destination is refused when its graph is built. An
unpartitioned table is rebuilt whole by every run, each run of a backfill included, so give it a job
of its own.

## References

```py
@il.source
class GoogleAnalytics4Export(il.Source):
    property_id: str = il.InputField(discriminator=True)

    @il.reference(table="events_*", dataset="analytics_{property_id}", schema=Events)
    def events(self) -> None:
        """The property's raw export, read and never written."""
```

A reference names its table as written, wildcard and all; the dataset is the asset's, the source's
by default. Either may name a field of the source in braces (`dataset="analytics_{property_id}"`),
filled per instance, which is how the GA4 export points `events` at the property's own dataset.
Without a `table`, a reference refers to its own table, named as any asset's is. Nothing is created
or written by a run. Downstream assets read it like any asset, and views build on it like any table.

### Decision tables

`editable=True` makes a reference a **decision table**: rows people decide (a bucket, an
assignment), which the app edits in a grid and rewrites whole, in every destination of the asset.
Everything computed from those decisions is an ordinary asset reading the table as an upstream.

```py
class Bucket(il.Schema):
    bucket_id: str
    name: str
    active: bool


@il.source
class CampaignMatcher(il.Source):
    @il.reference(editable=True, schema=Bucket)
    def buckets(self) -> None:
        """The buckets campaigns are sorted into."""

    @il.asset
    def campaign_matches(self, buckets: il.Upstream | None = None) -> list[dict]:
        ...
```

A decision table declares a `schema`, which every write is checked against, and no `partitioning`,
since it is only ever written whole; either is refused when the class is defined. A run does
nothing for it, and a table nobody has written yet reads as no data, as any missing upstream does:
an optional relation receives `None`. The catalog marks it with `editable` on its definition.

The API reads any asset's rows through its default destination, paged, capped and searched
(`GET /api/organisations/{org_id}/assets/{asset_id}/rows`), and rewrites a
decision table with the editor role (`PUT` on the same path), refusing rows that fail the schema
and a write over rows that changed since they were read.

A source whose tables exist in one warehouse only says so with a narrowed `destinations` relation,
checked when a destination is bound: the GA4 export declares
`relations={"destinations": il.Relation("destination", "bigquery_destination", many=True, optional=True)}`
on its `@il.source`, so the app offers it BigQuery destinations only.

## Backends

| Destination | Views |
|---|---|
| BigQuery | yes; `reaches` the same location |
| DuckDB | yes; `reaches` the same database |
| Snowflake, ClickHouse, Databricks, Fabric, SQL | not yet: `table_parts`, `replace_view` and `reaches` to implement |
| GCS, S3, CSV, files, Sheets, Memory | no: a view there is a configuration error |
