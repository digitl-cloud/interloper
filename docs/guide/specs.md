# Specs & serialization

Every component, and everything that configures one (normalizers, runners, schemas), is
**serializable**: an instance is "a class plus its configuration", and a `Spec` is its wire
form. Specs are how a DAG travels to another process, how a run is described in a YAML file,
and how the platform stores and rebuilds components.

## The spec envelope

```py
spec = source.to_spec()
spec.path     # "my_package.sources.Shop"    the class, as an import path
spec.key      # "" (or a catalog key instead of a path)
spec.id       # the instance id
spec.init     # the constructor payload, nested specs included
```

A component is named by exactly one of `path` (a fully qualified import path, what `to_spec()`
emits) or `key` (a [catalog](catalog.md) key, what hand-written specs may use). `init` holds
every field's value, defaults included; only a field left at `None` is omitted. It also carries
one entry per relation that holds a binding, under the relation's own name: a list for a `many`
relation, a single value otherwise. `id` is required only when something references it.

Round-trip:

```py
rebuilt = il.Source.from_spec(spec)          # must reconstruct to a Source
rebuilt = il.Component.from_spec(spec.model_dump())
```

Calling `from_spec` on a subclass enforces the kind: a spec reconstructing to something else
raises `TypeError`. Nested `key` references resolve through the catalog passed in, or the
settings-configured catalog built lazily.

## The reference rule

One rule decides whether a bound target is written out or pointed at, and no kind knows about
it:

- a target that **has a parent** is emitted under that parent and is a `{ref: id}` everywhere
  else. An asset lives under its source, so an upstream is always a reference;
- a target with **no parent** is written out in full the first time the traversal reaches it,
  and is a `{ref: id}` at every later one. A destination shared by two sources is inline once
  and referenced once.

A `{ref: id}` resolves inside the document first, then through `collection=`:

```py
il.Component.from_spec(spec, collection=il.Collection(shop))
il.DAG.from_spec_file("daily.yaml", collection=il.Collection(shop))
```

In a hand-written manifest the referenced component has to be in the tree or in the collection
passed in, since there is nothing else to ask. In the platform, the organisation's collection
answers it: `collection=store.collection(org_id)`. A reference nobody answers raises `SpecError`.

`DAG.from_spec` and `DAG.from_spec_file` also hand the collection to the DAG they build: its
automatic relations match the collection after the DAG's own nodes, and a match the document does
not carry joins the run read-only (see [Dependencies](dependencies.md#how-wiring-works)).

## Sources and their assets

A source is the unit of reconstruction. Its spec carries the assets as an **override map** keyed
by asset key rather than as individual specs, which keeps the document compact and lets
per-asset state (its own destinations, `enabled`, its bound upstreams) survive:

```py
Shop(account_id="act_1").to_spec().init
# {"account_id": "act_1", "assets": {"orders": {"id": "...", "enabled": True}, ...}}
```

Reconstruction builds each asset class with its overrides. The map is also the list of assets the
source ends up with: an asset absent from a non-empty map does not exist after reconstruction.
To restrict what runs while keeping every asset wired, use `select` instead. A key the source does
not declare is refused, naming the keys it does declare, and so is an undeclared asset in an
`assets=[...]` list given in code.

## Spec files

`Spec.from_file(path)` loads a YAML document, interpolating `${VAR}` placeholders from the
environment in every string value. Unresolved variables are a hard error, so credentials never
need to live in the file. A manifest is one component, nested, and is exactly `to_spec()` output:

```yaml
path: interloper.job.cron.CronJob
init:
  cron: "0 7 * * *"
  destinations:
    - key: bigquery_destination
      id: bq
      init:
        project: dwh
        location: EU
        connection:
          key: google_cloud_connection
          init:
            service_account_key: ${GCP_KEY}    # block style: ${VAR} inside { ... } is not valid YAML
  targets:
    - key: facebook_ads
      init:
        account_id: act_1
        connection:
          key: facebook_ads_connection
          init:
            access_token: ${FB_TOKEN}
            app_id: "1"
        assets:
          ads_stats:
            id: fb-ads-stats
            enabled: false
    - key: facebook_ads_star_schema
      init:
        assets:
          fact_ad_performance:
            ads_stats: [{ref: fb-ads-stats}]     # the asset has a parent: always a reference
```

Without the explicit `ads_stats:` line the DAG binds every `facebook_ads.ads_stats` node it holds. Neither
target declares `destinations`: the job's are the default for every target that has none, so a
target writes its own only to use something else. A parentless component mentioned a second time is a
reference too (`destinations: [{ref: bq}]` on a target that needs the same destination as
another one but not the job's), which is the one reference rule, with no flag.

```py
job = il.Job.from_spec_file("daily.yaml")
dag = il.DAG.from_spec_file("daily.yaml")          # any runnable component
```

Invalid YAML, a missing file, undefined variables, malformed documents and unresolved references
raise `SpecError`; a component kind that is not a workload raises `DAGError` from
`DAG.from_spec_file`. The CLI's `interloper run -f` is this call.

## DAG specs

A `DAGSpec` is a list of component specs, one per root of the graph: sources with their asset
override maps, plus standalone assets. Every item shares one traversal, so the reference rule
holds across the whole document and a destination bound to several roots is written once. As
YAML it is one document per root, separated by `---`:

```py
from interloper.dag import DAGSpec

dag_spec = dag.to_spec()
payload = dag_spec.model_dump(mode="json")
dag = il.DAG.from_spec(DAGSpec(**payload))
```

It is what the Docker and Kubernetes runners ship to each container, and what
`interloper run --format inline` accepts. The override map is built from the DAG's **actual** asset instances, so a parent the run
only reads travels as its own document carrying that one asset with `enabled: false`,
and stays read-only after the round-trip.

## What makes something serializable

`Serializable` is a pydantic model with a few additions:

- strict construction: unknown keyword arguments raise `TypeError` instead of being dropped;
- `to_spec()`, `from_spec()`, `from_spec_file()`, `classpath()`, `resolve_path()`.

`Component` extends it with identity (`kind`, `key`, `id`, `parent`), relations and
`config_schema()`, the JSON Schema of the user-facing fields. Runners, normalizers and schemas
are serializable without being components. The full picture is in the
[component model](../extending/components.md).
