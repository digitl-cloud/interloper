# Ecosystem

`interloper-core` is the framework. The packages below build on it; each is documented in its
own README. All are versioned and released together. In the repository they sit under
`packages/platform/` (the core and the platform) and `packages/extensions/` (the framework
extensions).

Install each by name next to the core:

```sh
pip install interloper-core interloper-duckdb
```

The core's one extra, `otel`, adds the OpenTelemetry SDK and exporters, as described in
[Telemetry](telemetry.md).

## Framework extensions

Each package says what it brings in its `extension.yaml`, under the sections listed here; see
[Extensions & registries](../extending/extensions.md).

| Package | Provides | Manifest sections |
|---------|----------|-----------|
| `interloper-pandas` | `DataFrameRepresentation`, `DataFrameNormalizer`: assets may return pandas DataFrames, normalized and conformed natively. | `representations`: `dataframe` |
| `interloper-arrow` | `ArrowRepresentation`: assets and destinations may hand over pyarrow tables and record batches. `ParquetFormat`: object-store destinations write and read Parquet through pyarrow. | `formats`: `parquet`; `representations`: `arrow` |
| `interloper-polars` | `PolarsRepresentation`: eager and lazy Polars frames. `Polars`, `polars_asset`: assets computed by a lazy Polars plan over their upstreams, read when the plan runs (see [Polars assets](polars.md)). | `representations`: `polars` |
| `interloper-google-cloud` | `GoogleCloudConnection`, `BigQueryDestination` (a `DatabaseDestination` with typed Parquet loads and time partitioning), `GCSDestination` (an `ObjectStoreDestination` over Cloud Storage: hive-partitioned Parquet, JSONL or CSV), `GoogleSheetsDestination` (a `DatabaseDestination` writing one tab per asset). | `components` |
| `interloper-duckdb` | `DuckDBConnection`, `DuckDBDestination` (a `DatabaseDestination` writing typed tables to a local DuckDB file or a MotherDuck database, one schema per dataset). | `components` |
| `interloper-aws` | `AWSConnection` (an access key pair, or boto3's default credential chain), `S3Destination` (an `ObjectStoreDestination` over Amazon S3: hive-partitioned Parquet, JSONL or CSV). | `components` |
| `interloper-azure` | `AzureConnection` (a Microsoft Entra service principal), `FabricWarehouseDestination` (a `DatabaseDestination` over a Microsoft Fabric Warehouse's SQL endpoint: typed T-SQL DDL, one schema per dataset, atomic partition replaces in an explicit transaction, batched parameterised inserts). | `components` |
| `interloper-slack` | `SlackConnection`, `SlackHook`: a notification hook posting run and backfill outcomes to a channel, with a link back to the app when `server.external_url` is set. | `components` |
| `interloper-sql` | `Ibis`, `ibis_view`, `ibis_asset`, `union`: portable views and query tables authored as Ibis expressions, compiled for the destination's dialect. With the `postgres` extra, `SQLConnection` and `SQLDestination`: a `DatabaseDestination` over SQLAlchemy Core, one table per asset with datasets as SQL schemas; PostgreSQL through psycopg, any other SQLAlchemy dialect whose driver is installed. | `components` |
| `interloper-snowflake` | `SnowflakeConnection`, `SnowflakeDestination` (a `DatabaseDestination` with typed DDL, quoted case-preserving identifiers and atomic partition replaces through a staged Parquet `COPY INTO`). | `components` |
| `interloper-clickhouse` | `ClickHouseConnection`, `ClickHouseDestination` (a `DatabaseDestination` writing `MergeTree` tables, one database per dataset, partitioned to match the asset and replaced atomically per partition through a staging table and `REPLACE PARTITION`; self-hosted servers and ClickHouse Cloud). | `components` |
| `interloper-databricks` | `DatabricksConnection` (an OAuth service principal or a personal access token), `DatabricksDestination` (a `DatabaseDestination` writing Delta tables in Unity Catalog through a SQL warehouse: Parquet staged in a volume, each partition replaced by one atomic `INSERT ... REPLACE WHERE`). | `components` |
| `interloper-assets` | Ready-made sources and connections for advertising, analytics and commerce platforms (Facebook Ads, Google Ads, Bing Ads, Amazon Ads, LinkedIn, TikTok, Pinterest, Snapchat, Criteo, Search Console, and more), plus the `demo` source. | `components` |
| `interloper-docker` | `DockerRunner`: each operation runs in a container, events stream back to the host. | `runners`: `docker`; `launchers`: `docker` |
| `interloper-k8s` | `KubernetesRunner`: each operation runs as a Kubernetes Job. | `runners`: `kubernetes`; `launchers`: `kubernetes` |

## The platform

| Package | Role |
|---------|------|
| `interloper-db` | Persistence: components, relations, runs, events, organisations. Migrations and the store the CLI's `db` commands operate. |
| `interloper-scheduler` | Cron controller, hook evaluator, credential renewal, queue worker, reaper and launchers. Acts on the jobs, hooks and connections the core declares. |
| `interloper-api` | FastAPI backend reading catalog metadata and persisted state. |
| `interloper-app` | The web UI (Nuxt SPA), served by the API image or standalone. |
| `interloper-mcp` | An MCP server exposing the catalog, lineage and run history to agents. |
| `interloper-agent` | The assistant (pydantic-ai) over the same data. |
| `interloper-toolkit` | Shared tooling for the agent and MCP server. |

Deployment artifacts (Docker images, a Helm chart) are described in the repository README.
