# Live dashboards demo

The whole dashboard journey inside Interloper: an organisation's semantic layer, a question to the assistant that
answers with a live widget, the widget saved to a dashboard, and the dashboard updating as new data lands.

## What is in this folder

- `interloper.yaml`: the agent (`google-cloud:gemini-3-flash-preview`, Gemini on Vertex AI), a throwaway encryption key, and the catalog:
  DuckDB, the Facebook and Bing star schemas, the campaign semantic layer, the demo feed and the cron job.
- `collection.yaml`: what `interloper dev -f` applies, read-only in the app: a DuckDB warehouse
  (`warehouse.duckdb` in this folder), two Facebook star schemas (account 1001 "Demo Retail DE" in EUR, 1002
  "Demo Retail CH" in CHF), one Bing star schema (B-01, EUR), the `campaign_semantic_layer` source, the
  `demo_ads_feed` source, and a cron job running the feed every minute.
- `seed.py`: writes the warehouse: 90 days of history ending the day before yesterday, the `dim_campaigns` and
  `dim_accounts` tables at the names the star schemas publish (`facebook_ads.dim_campaigns__1001`,
  `bing_ads.dim_campaigns__b_01`, ...), each `fact_campaign_performance__<account>` as a view, and two organisation
  KPIs in `campaign.metric_definitions`: `cost_per_order` (cost / purchases) and `click_to_order_rate`
  (purchases / clicks). The Bing mapping is left out on purpose: the demo adds it live.
- `demo_feed.py`: the source `DemoAdsFeed`, whose asset `campaign_day` writes yesterday's rows for every campaign,
  restated on each run a little more complete (spend, clicks and purchases grow as late data would), through the
  normal destination write, so each run is an execution the dashboards refresh on.

Each fact view is the feed's rows for its account plus the history's rows for every day and campaign the feed has
not written. The history stops the day before yesterday, so yesterday comes from the feed alone and nothing is
counted twice, even after a reseed on a later day.

## Prerequisites

From the repository root:

```sh
uv sync --all-packages --all-extras
pnpm install
```

And the assistant's model. By default it is Gemini on Vertex AI, with no API key: your own Google credentials
(`gcloud auth application-default login`) and a project with Vertex AI enabled, in the shell that runs `interloper dev`:

- `export GOOGLE_CLOUD_PROJECT=<a project with Vertex AI enabled> GOOGLE_CLOUD_LOCATION=global`
- or another model: `export INTERLOPER_AGENT_MODEL=anthropic:claude-sonnet-4-5` and its provider's key
  (`ANTHROPIC_API_KEY=...`).

## Run it

```sh
cd dev/live-demo
uv run python seed.py --reset         # the warehouse from scratch, history up to the day before yesterday
GOOGLE_CLOUD_PROJECT=<project> GOOGLE_CLOUD_LOCATION=global uv run interloper dev -f collection.yaml --port 3100
```

Seed while `interloper dev` is stopped when you can: DuckDB admits one process at a time. Open the printed sign-in link
(`http://127.0.0.1:3100/api/dev/sign-in?code=...`); it lands in the organisation `interloper-workspace`, named after
the uv workspace this folder belongs to. Within a minute the cron job runs the feed and yesterday appears.

Where its state lives: with no Postgres configured, `interloper dev` keeps it in SQLite under the repository root's
`.interloper/` (`files.db`; a file-mode `interloper dev` from `dev/` applies its own collection over it on start,
and this one applies this folder's back). To run on the Postgres `make dev-up` uses, export the
`INTERLOPER_POSTGRES_*` variables of the Makefile's `DEV_ENV` before the same command: dev then keeps file mode's
collection in a database of its own beside the configured one. The warehouse is DuckDB either way. Don't run
`make dev-up` itself for this demo: it serves `dev/collection.yaml`.

## Demo script

Start every question in a new conversation (the **+** at the top of the assistant's panel), so each answer is a
fresh query. Run the whole demo within one clock hour: the feed compresses a day of late data into an hour,
growing yesterday from half to complete and starting over at the full hour.

1. **The setup.** Open Assets and group by source: two Facebook star schemas (DE in EUR, CH in CHF), one Bing star
   schema, the demo feed, and the Campaign Semantic Layer, which every star schema leads into: the organisation's
   definitions apply on top of all of its platforms.
2. **A refused question.** Ask the assistant "ROAS for Facebook and Bing together, last 30 days, EUR accounts". Bing
   publishes no `revenue` (it reports conversions, whose meaning is Bing's), so the recipe engine will not add the
   two platforms' ROAS together. The assistant explains why, or shows them side by side with Bing empty, instead of
   guessing a number.
3. **The organisation's definitions.** Open the Campaign Semantic Layer, the asset `metric_definitions`, and Edit:
   the Definitions form opens (Table shows the raw rows).
   - Under **Our KPIs**, the two KPIs already defined: "Cost per order" (cost / purchases) and "Click-to-order rate"
     (purchases / clicks). Each card says where it works: **Facebook ads only**, since Bing has no purchases.
   - Under **Platform mappings**, Add mapping: **On** Bing ads **count** conversions **as** purchases. The dropdowns
     offer only what the engine accepts: Bing's own metrics, and only targets in the same unit that Bing does not
     publish. As the row completes, the KPI cards change to **works on all platforms (Bing ads through your
     mapping)**.
   - Add a second mapping: On Bing ads count conversion value as revenue. Describe both ("Our Bing conversion goal
     is an online order").
   - Save and run. Nothing is deployed: the next question uses the definitions.

   Mistakes are caught before saving: a KPI named "CPC" is refused as a built-in metric, an incomplete row blocks
   Save and run, and a platform with nothing of its own to map says so.
4. **Ask again (new conversation).** The same question is answered: one ROAS for Facebook and Bing, and the widget
   names the definitions it relies on ("Per your organisation's definition: bing_ads: conversion_value counted as
   revenue"). Save to dashboard, New dashboard, "Paid media".
5. **The client's KPI (new conversation).** "Cost per order by platform and currency, last 30 days": the
   organisation's own metric, Bing's purchases through the mapping, and the widget says so. Asked without
   "currency", it is refused for the CHF account rather than adding EUR to CHF. Save it to "Paid media".
6. **A refused sum (new conversation).** "Total spend across all currencies": refused, with spend by currency
   offered instead.
7. **Live updates.** Ask "Yesterday's spend for the EUR accounts as a KPI", save it to "Paid media", and open
   Dashboards, "Paid media". Every minute the feed restates yesterday, its run succeeds, and every widget reruns its
   recipe: the KPI and "Updated" change on their own, with no AI involved.

## Back to a clean state

- The warehouse (history, feed rows, metric definitions back to the two KPIs): `uv run python seed.py --reset`.
- Dashboards: delete each on the Dashboards page. Conversations: delete them from the assistant's conversation list.
  Both live in the app's own database, which `seed.py` does not touch.
