# ================================================================
# Interloper — Multi-target Dockerfile
# ================================================================
#
# Targets (build with: docker build --target <target> .):
#
# Every runtime role ships in two variants:
#
#   <role>          loaded: the role's packages, plus every component class a
#                   catalog can name, plus what the role runs on
#   <role>-slim     pure: core plus the role's own packages, nothing optional
#
#   core            the framework + assets (per-asset Job target for runner.type=kubernetes)
#   core-slim       the framework and nothing else
#   scheduler       core + db + scheduler + assets (cron + queue worker + reaper)
#   scheduler-slim  core + db + scheduler (in-process launcher only)
#   api             core + db + api + agent (assets installed; SDK extras skipped),
#                   with the extensions' UIs built into their packages
#   api-slim        core + db + api
#   mcp             core + db + toolkit + mcp (read-only MCP server, PAT auth)
#   mcp-slim        core + db + toolkit + mcp, no assets
#   frontend        pre-built Nuxt SPA served by nginx (single variant)
#
# Two rules decide what a loaded image carries. Any role that builds a catalog
# must be able to import every class a catalog can name, which is why the api
# and mcp ship sources, destinations and hooks they never execute: they
# describe them, and a class that fails to import is skipped with a warning
# rather than an error. The vendor SDKs are the exception, since their imports
# are guarded: only the roles that actually execute assets (scheduler, core)
# carry them, which is what keeps the api and mcp images a fraction of the size.
#
# The slim variants are a base to extend, not a smaller deployment: no vendor
# SDKs, no destinations, no launcher beyond in-process, no telemetry SDK, and
# no ready-made sources. A deployment layers exactly the packages it needs on
# top of one. See "Extending an image" in the docs.
#
# The static documentation site has its own standalone build: docs.dockerfile.
#
# Tagging convention: one image per role, the slim variant rides the tag.
#   docker build --target scheduler      -t interloper-scheduler:0.2.0 .
#   docker build --target scheduler-slim -t interloper-scheduler:0.2.0-slim .
#
# Build args carry what "loaded" means and are the single source of truth for
# it: the Makefile and the publish workflow pass none, so these defaults are
# what ships. The slim stages declare none of them, so none of this can reach
# them (an ARG is only in scope where it is redeclared).
#
#   COMPONENT_PACKAGES  comma-separated packages of destinations and hooks,
#                       with their connections, that every loaded image
#                       carries so its catalog can name them (default: all
#                       nine in packages/extensions). Each maps to
#                       --package {name}. The ready-made sources come from
#                       interloper-assets, which each stage names itself
#                       since its extras differ by role, and the scheduler
#                       names its two launcher packages.
#   ASSETS_EXTRAS       comma-separated interloper-assets extras (default: bing,facebook)
#                       Each extra maps to --extra {name} on interloper-assets.
#                       Pass "" to disable.
#   API_EXTRAS          comma-separated interloper-api extras (default: agent).
#                       agent bundles interloper-agent so the /agent routes
#                       mount; agent.enabled still gates them at runtime.
#   COMMON_EXTRAS       comma-separated extras applied unscoped (default:
#                       otel,postgres). Each maps to --extra {name}, applied to
#                       whichever selected packages carry it: otel lands the
#                       SDK/exporters via core plus the FastAPI/SQLAlchemy
#                       instrumentors via api/db where those packages are in
#                       the image; postgres lands the SQL destination's driver
#                       via interloper-sql. uv refuses an extra no selected
#                       package defines, so postgres needs interloper-sql in
#                       COMPONENT_PACKAGES. Pass "" to disable.
#
# ================================================================

ARG COMPONENT_PACKAGES=interloper-aws,interloper-azure,interloper-clickhouse,interloper-databricks,interloper-duckdb,interloper-google-cloud,interloper-slack,interloper-snowflake,interloper-sql
ARG ASSETS_EXTRAS=bing,facebook
ARG API_EXTRAS=agent
ARG COMMON_EXTRAS=otel,postgres


# ── Python base: workspace manifests for dependency caching ────
# Debian rather than Alpine: some vendor packages (DuckDB, the Snowflake
# connector) publish no musllinux wheels and would have to compile from source.
# Both stages pin the same release, since the venv built here runs there.
FROM ghcr.io/astral-sh/uv:python3.14-trixie-slim AS base

WORKDIR /interloper
ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy

COPY docker/uv-sync.sh docker/uv-sync.sh
COPY pyproject.toml uv.lock ./
COPY packages/platform/interloper-core/pyproject.toml           packages/platform/interloper-core/pyproject.toml
COPY packages/platform/interloper-db/pyproject.toml             packages/platform/interloper-db/pyproject.toml
COPY packages/platform/interloper-scheduler/pyproject.toml      packages/platform/interloper-scheduler/pyproject.toml
COPY packages/platform/interloper-api/pyproject.toml            packages/platform/interloper-api/pyproject.toml
COPY packages/platform/interloper-app/pyproject.toml            packages/platform/interloper-app/pyproject.toml
COPY packages/platform/interloper-toolkit/pyproject.toml        packages/platform/interloper-toolkit/pyproject.toml
COPY packages/platform/interloper-agent/pyproject.toml          packages/platform/interloper-agent/pyproject.toml
COPY packages/platform/interloper-mcp/pyproject.toml            packages/platform/interloper-mcp/pyproject.toml
COPY packages/extensions/interloper-assets/pyproject.toml       packages/extensions/interloper-assets/pyproject.toml
COPY packages/extensions/interloper-pandas/pyproject.toml       packages/extensions/interloper-pandas/pyproject.toml
COPY packages/extensions/interloper-arrow/pyproject.toml        packages/extensions/interloper-arrow/pyproject.toml
COPY packages/extensions/interloper-polars/pyproject.toml       packages/extensions/interloper-polars/pyproject.toml
COPY packages/extensions/interloper-google-cloud/pyproject.toml packages/extensions/interloper-google-cloud/pyproject.toml
COPY packages/extensions/interloper-aws/pyproject.toml          packages/extensions/interloper-aws/pyproject.toml
COPY packages/extensions/interloper-azure/pyproject.toml        packages/extensions/interloper-azure/pyproject.toml
COPY packages/extensions/interloper-duckdb/pyproject.toml       packages/extensions/interloper-duckdb/pyproject.toml
COPY packages/extensions/interloper-clickhouse/pyproject.toml   packages/extensions/interloper-clickhouse/pyproject.toml
COPY packages/extensions/interloper-databricks/pyproject.toml   packages/extensions/interloper-databricks/pyproject.toml
COPY packages/extensions/interloper-snowflake/pyproject.toml    packages/extensions/interloper-snowflake/pyproject.toml
COPY packages/extensions/interloper-sql/pyproject.toml          packages/extensions/interloper-sql/pyproject.toml
COPY packages/extensions/interloper-slack/pyproject.toml        packages/extensions/interloper-slack/pyproject.toml
COPY packages/extensions/interloper-docker/pyproject.toml       packages/extensions/interloper-docker/pyproject.toml
COPY packages/extensions/interloper-k8s/pyproject.toml          packages/extensions/interloper-k8s/pyproject.toml


# ── Python runtime base ───────────────────────────────────────
FROM python:3.14-slim-trixie AS runtime

RUN groupadd --system app && useradd --system --gid app --create-home app
ENV PATH="/interloper/.venv/bin:$PATH"
# glibc gives each thread its own malloc arena, up to eight per CPU, and keeps
# what a request frees in the arena of the thread that served it; two arenas
# keep a threaded server's resident memory near what it actually holds.
ENV MALLOC_ARENA_MAX=2

# ── Executing runtime: system libraries vendor drivers load ────
# Only the roles that run assets (scheduler, core) open vendor connections;
# the api and mcp import the same classes to describe them and never load the
# drivers. mssql-python (interloper-azure, Fabric) dlopens these at connect.
FROM runtime AS runtime-exec

RUN apt-get update \
    && apt-get install -y --no-install-recommends libltdl7 libkrb5-3 libgssapi-krb5-2 \
    && rm -rf /var/lib/apt/lists/*


# ================================================================
# BUILD STAGES
# ================================================================

# ── node workspace (the app, the SDK, the extensions' UIs) ───
# Pin the node stages to the *build* platform (the runner's native arch)
# rather than the target. What they build is static, architecture-independent
# assets, so there is no reason to run the heavy Vite/Rollup/Tailwind build
# under QEMU for the linux/arm64 target: emulating that bundler is what made
# the multi-arch frontend build hang. Only the nginx runtime stage is built
# per-target-arch (a trivial COPY), and the api's Python build copies the
# extension UIs' output in.
FROM --platform=$BUILDPLATFORM node:26-alpine AS node-workspace

WORKDIR /repo
# Node ships without corepack since v25; it installs the pnpm `packageManager` pins.
RUN npm install --global corepack && corepack enable
# The pnpm workspace is the repository's; the examples are not in the context.
COPY --parents package.json pnpm-workspace.yaml pnpm-lock.yaml \
    packages/platform/interloper-app/app/package.json packages/platform/interloper-app/app/patches \
    packages/platform/interloper-app/sdk/package.json packages/extensions/*/ui/package.json ./
RUN pnpm install --frozen-lockfile --ignore-scripts \
    --filter @interloper/app --filter @interloper/ui --filter './packages/extensions/*/ui'
COPY packages/platform/interloper-app/app/ packages/platform/interloper-app/app/
# nuxt.config reads the workspace version from the Python package beside the app.
COPY packages/platform/interloper-app/pyproject.toml packages/platform/interloper-app/
RUN cd packages/platform/interloper-app/app && pnpm exec nuxt prepare


# ── frontend (Nuxt SPA, built static) ────────────────────────
FROM node-workspace AS build-spa

WORKDIR /repo/packages/platform/interloper-app/app
RUN NUXT_PRESET=static pnpm build


# ── extension UIs (built static, into their packages) ────────
# Each UI builds into its Python package's static/ directory; /out gathers
# those directories alone, for the api build to lay over the source.
FROM node-workspace AS build-extension-uis

COPY packages/platform/interloper-app/sdk/ packages/platform/interloper-app/sdk/
RUN pnpm --filter @interloper/ui build
# package.json keeps the COPY valid while no extension has a UI.
COPY --parents package.json packages/extensions/*/ui ./
RUN mkdir /out \
    && pnpm --filter './packages/extensions/*/ui' build \
    && for static in packages/extensions/*/src/*/static; do \
        if [ -d "$static" ]; then mkdir -p "/out/$static" && cp -R "$static/." "/out/$static/"; fi; \
    done


# ── scheduler ─────────────────────────────────────────────────
# One image runs cron + queue worker + reaper in the same process. It carries
# both launchers; launcher.type picks between them at runtime.
FROM base AS build-scheduler
ARG COMPONENT_PACKAGES
ARG ASSETS_EXTRAS
ARG COMMON_EXTRAS

RUN --mount=type=cache,target=/root/.cache/uv \
    docker/uv-sync.sh --frozen interloper-core interloper-assets interloper-db interloper-scheduler \
        interloper-docker interloper-k8s
COPY . .
RUN --mount=type=cache,target=/root/.cache/uv \
    docker/uv-sync.sh interloper-core interloper-assets interloper-db interloper-scheduler \
        interloper-docker interloper-k8s


# ── scheduler-slim ────────────────────────────────────────────
# No build ARG is declared here, so none is in scope and the venv gets the
# named packages alone: the in-process launcher, and no sources to run.
FROM base AS build-scheduler-slim

RUN --mount=type=cache,target=/root/.cache/uv \
    docker/uv-sync.sh --frozen interloper-core interloper-db interloper-scheduler
COPY . .
RUN --mount=type=cache,target=/root/.cache/uv \
    docker/uv-sync.sh interloper-core interloper-db interloper-scheduler


# ── core (the framework itself; leaf per-asset Job target) ────
# Used as runner.config.image when runner.type=kubernetes. Executes a single
# mini-DAG via `interloper run --format inline`. No DB, no scheduler,
# no launcher: core + assets + destinations + pandas.
FROM base AS build-core
ARG COMPONENT_PACKAGES
ARG ASSETS_EXTRAS
ARG COMMON_EXTRAS

RUN --mount=type=cache,target=/root/.cache/uv \
    docker/uv-sync.sh --frozen interloper-core interloper-assets
COPY . .
RUN --mount=type=cache,target=/root/.cache/uv \
    docker/uv-sync.sh interloper-core interloper-assets


# ── core-slim ─────────────────────────────────────────────────
# The framework alone, the base every other slim image builds on.
FROM base AS build-core-slim

RUN --mount=type=cache,target=/root/.cache/uv \
    docker/uv-sync.sh --frozen interloper-core
COPY . .
RUN --mount=type=cache,target=/root/.cache/uv \
    docker/uv-sync.sh interloper-core


# ── api ───────────────────────────────────────────────────────
# The api never executes asset code — it only reads catalog metadata
# (Catalog.from_paths runs definition() on each module, which is pure
# introspection). interloper-assets is still installed so its modules
# remain importable from the catalog, but the heavy SDK extras
# (bing/facebook) are skipped.
FROM base AS build-api
ARG COMPONENT_PACKAGES
ARG API_EXTRAS
ARG COMMON_EXTRAS
ENV ASSETS_EXTRAS=""

RUN --mount=type=cache,target=/root/.cache/uv \
    docker/uv-sync.sh --frozen interloper-core interloper-assets interloper-db interloper-api
COPY . .
# The extensions' UI bundles, installed inside their packages like any other file.
COPY --from=build-extension-uis /out/ ./
RUN --mount=type=cache,target=/root/.cache/uv \
    docker/uv-sync.sh interloper-core interloper-assets interloper-db interloper-api


# ── api-slim ──────────────────────────────────────────────────
FROM base AS build-api-slim

RUN --mount=type=cache,target=/root/.cache/uv \
    docker/uv-sync.sh --frozen interloper-core interloper-db interloper-api
COPY . .
RUN --mount=type=cache,target=/root/.cache/uv \
    docker/uv-sync.sh interloper-core interloper-db interloper-api


# ── mcp ───────────────────────────────────────────────────────
# Like the api, the MCP server only reads catalog metadata — assets stay
# importable but the heavy SDK extras are skipped. pydantic-ai is never
# pulled: the shared tool logic lives in interloper-toolkit.
FROM base AS build-mcp
ARG COMPONENT_PACKAGES
ARG COMMON_EXTRAS
ENV ASSETS_EXTRAS=""

RUN --mount=type=cache,target=/root/.cache/uv \
    docker/uv-sync.sh --frozen interloper-core interloper-assets interloper-db interloper-toolkit interloper-mcp
COPY . .
RUN --mount=type=cache,target=/root/.cache/uv \
    docker/uv-sync.sh interloper-core interloper-assets interloper-db interloper-toolkit interloper-mcp


# ── mcp-slim ──────────────────────────────────────────────────
FROM base AS build-mcp-slim

RUN --mount=type=cache,target=/root/.cache/uv \
    docker/uv-sync.sh --frozen interloper-core interloper-db interloper-toolkit interloper-mcp
COPY . .
RUN --mount=type=cache,target=/root/.cache/uv \
    docker/uv-sync.sh interloper-core interloper-db interloper-toolkit interloper-mcp


# ================================================================
# RUNTIME STAGES
# ================================================================

# ── scheduler (cron + worker + reaper; singleton) ─────────────
FROM runtime-exec AS scheduler
COPY --from=build-scheduler --chown=app:app /interloper/.venv /interloper/.venv
USER app
CMD ["interloper", "scheduler", "--cron", "--worker", "--reaper"]

FROM runtime AS scheduler-slim
COPY --from=build-scheduler-slim --chown=app:app /interloper/.venv /interloper/.venv
USER app
CMD ["interloper", "scheduler", "--cron", "--worker", "--reaper"]

# ── core (the framework; also the per-asset Job target) ───────
FROM runtime-exec AS core
COPY --from=build-core --chown=app:app /interloper/.venv /interloper/.venv
USER app
CMD ["interloper"]

FROM runtime AS core-slim
COPY --from=build-core-slim --chown=app:app /interloper/.venv /interloper/.venv
USER app
CMD ["interloper"]

# ── api (HTTP backend; horizontally scalable) ─────────────────
FROM runtime AS api
COPY --from=build-api --chown=app:app /interloper/.venv /interloper/.venv
USER app
EXPOSE 3000
CMD ["interloper", "api"]

FROM runtime AS api-slim
COPY --from=build-api-slim --chown=app:app /interloper/.venv /interloper/.venv
USER app
EXPOSE 3000
CMD ["interloper", "api"]

# ── mcp (streamable-HTTP MCP server; horizontally scalable) ───
FROM runtime AS mcp
COPY --from=build-mcp --chown=app:app /interloper/.venv /interloper/.venv
USER app
EXPOSE 3001
CMD ["interloper-mcp"]

FROM runtime AS mcp-slim
COPY --from=build-mcp-slim --chown=app:app /interloper/.venv /interloper/.venv
USER app
EXPOSE 3001
CMD ["interloper-mcp"]

# ── frontend (nginx serving the pre-built SPA) ────────────────
FROM nginx:1.30-alpine-slim AS frontend
COPY --from=build-spa /repo/packages/platform/interloper-app/app/.output/public/ /usr/share/nginx/html/
# nginx-alpine expands /etc/nginx/templates/*.template into
# /etc/nginx/conf.d/ at startup with envsubst. API_UPSTREAM is required;
# the Helm chart sets it to the in-cluster API service.
COPY docker/frontend.nginx.conf.template /etc/nginx/templates/default.conf.template
ENV API_UPSTREAM=http://localhost:3000
EXPOSE 80
