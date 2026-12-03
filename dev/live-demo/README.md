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
  `bing_ads.dim_campaigns__b_01`, ...), each `fact_campaign_performance__<account>` as a view, and a starting set of
  campaign groups in `campaign.campaign_groups`.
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
uv run python seed.py                 # idempotent; --reset deletes the warehouse first
uv run interloper dev -f collection.yaml --port 3100 --no-browser
```

Seed while `interloper dev` is stopped: DuckDB admits one process at a time. Open the printed sign-in link
(`http://127.0.0.1:3100/api/dev/sign-in?code=...`); it lands in the organisation `interloper-workspace`, named after
the uv workspace this folder belongs to. Within a minute the cron job runs the feed and yesterday appears.

Where its state lives: with no Postgres configured, `interloper dev` keeps it in SQLite under the repository root's
`.interloper/` (`files.db`; a file-mode `interloper dev` from `dev/` applies its own collection over it on start,
and this one applies this folder's back). To run on the Postgres `make dev-up` uses, export the
`INTERLOPER_POSTGRES_*` variables of the Makefile's `DEV_ENV` before the same command: dev then keeps file mode's
collection in a database of its own beside the configured one. The warehouse is DuckDB either way. Don't run
`make dev-up` itself for this demo: it serves `dev/collection.yaml`.

## Demo script

1. **The semantic layer.** Open Sources, the `Campaign Semantic Layer`, and the asset `campaign_groups`. Show the
   rules: "Black Friday" is Black Friday, "Retargeting" is Always-on, "Search" is Search, "Brand Awareness" is Brand.
   Edit one (rename Always-on to Retargeting), Save and run.
2. **Ask the assistant.** "Show weekly spend by campaign group for the last 90 days": a line chart, split by currency,
   with the group just renamed. Then "Top Facebook campaigns by ROAS last 30 days as a table".
3. **A refused question.** "Total spend across all currencies": the recipe engine refuses to add EUR to CHF and the
   assistant explains why, and offers spend by currency instead.
4. **Save widgets.** On each widget card, Save to dashboard, the first into a new dashboard ("Demo").
5. **Live updates.** Open Dashboards, "Demo". Ask for "Yesterday's spend by currency as a KPI" and save it too: every
   minute the feed restates yesterday, the run's execution succeeds, and the widgets rerun their recipes, so
   yesterday's spend climbs each minute with no AI involved. The feed compresses a day of late data into an hour:
   yesterday grows from half to complete through each hour and starts over at the full hour, so run the demo within
   one hour.
6. **Exclude a campaign.** Back in `campaign_groups`, add a rule `pattern: Brand Awareness`, `exclude: true`, Save and
   run. The dashboard drops the campaign from every widget on its next refresh, and the assistant's next answer says
   one campaign was excluded.

Before the next demo, reset: `uv run python seed.py --reset`.
