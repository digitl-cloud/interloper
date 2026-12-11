# Polars assets

`interloper-polars` adds `polars_asset`: each upstream reaches `data()` as a `pl.LazyFrame` typed
from the upstream's declared schema, the function returns a lazy frame, and the plan runs when the
asset is written. On a destination that streams, Polars then reads only the columns and rows the
plan uses, so an asset over a large table pays for the slice it needs, not for the table.

```py
import datetime as dt

import polars as pl
import interloper as il
from interloper_polars import polars_asset

class DayTotal(il.Schema):
    date: dt.date | None
    total: float | None

@polars_asset(schema=DayTotal, relations={"orders": il.Relation("asset", "shop.orders")})
def totals(orders: il.Upstream) -> pl.LazyFrame:
    return orders.data.group_by("date").agg(pl.col("total").sum())
```

## When the work happens

A Polars asset reads its upstreams when its plan runs, not before `data()`:

| Step | Python asset | `ibis_asset` | `polars_asset` |
|---|---|---|---|
| Before `data()` | a read step per upstream: the destination reads it | no step: the destination refers to it | no step: each upstream is a lazy frame over its destination |
| `data()` | computes rows | builds an expression | builds a plan |
| Output | normalize, conform | check the expression's schema | check the plan's schema |
| Write, per destination | store the rows | the warehouse runs the query | Polars runs the plan, reading the upstreams; the destination stores the result |

Rows read while the plan runs are part of running it, timed by the write step, as a warehouse's
reads are for a query. Like a query, the plan runs once per destination the asset writes to, and
reads its upstreams each time.

## What it needs

- **Schemas.** The asset declares one, and so does every upstream: an upstream's schema types its
  frame, and the plan's columns (`collect_schema()`, which reads nothing) must match the asset's in
  name and type, or the run fails naming the missing, extra and retyped columns, each retyped one
  with the type the plan produces and the declared one. Types match exactly, with no widening (see
  [Types](#types)): a count from `pl.len()` is `UInt32` and a declared `int` is `Int64`, so the
  plan casts it, `pl.len().cast(pl.Int64)`; a declared `datetime` is microseconds in UTC, so a
  plan producing nanoseconds or naive timestamps casts too.
- **No normalizer.** A normalizer works on rows; a Polars asset reshapes in its plan, and declaring
  one is refused when the graph is built.
- **Stored upstreams.** Nothing is read before the plan runs, so an upstream with no destination
  fails the run, and one with nothing stored for the window fails the write that runs the plan,
  naming it. A Python asset gets `None` for both instead.

## Which destinations stream

A destination streams by overriding `scan(context, columns, limit)` (see
[custom destinations](destinations.md#custom-destinations)): the plan then reads the window's rows,
the columns it uses, and at most the rows a `head(n)` asks for. Filters are not pushed into the
destination, and a plan that filters reads every declared column, since Polars asks its source for
all of them along with the filter. DuckDB streams. A column the plan reads that the upstream's
DuckDB table lacks (a table created before its schema gained it) fails the write, naming the
column, and so does a fractional column (`DOUBLE`, `DECIMAL`) its schema now declares `int`, which
reading would round; a nested field whose model gained or lost a field since the table was written
still reads, the new field `null`.

Every other destination is read whole when the plan runs, through `read()`, and the plan runs over
what was read. One whose reads return nested fields as JSON text (ClickHouse, Snowflake) cannot
hand those fields to a plan: a plan reading one fails, naming the column.

## Types

Each declared field becomes a Polars type:

| Declared | Polars |
|---|---|
| `bool` | `Boolean` |
| `int` | `Int64` |
| `float` | `Float64` |
| `Decimal` | `Decimal(38, 9)` |
| `datetime` | `Datetime("us", "UTC")` |
| `date` | `Date` |
| `bytes` | `Binary` |
| `str`, anything else | `String` |
| nested model | `Struct` of its fields |
| repeated field | `List` of its item |

A `datetime` reaches `data()` in UTC, whatever zone the destination's session labels it with.
`interloper_polars.types.polars_schema(schema)` gives a schema's Polars types, for an empty frame
of the right shape: `pl.LazyFrame(schema=polars_schema(DayTotal))`.
