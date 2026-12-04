# Running the app

The web UI is part of the platform: a FastAPI backend, a Postgres database, a scheduler, and the
Nuxt single-page app served as static assets. The core framework does not need any of it; the
platform needs the core.

## Packages

| Package | Role |
|---------|------|
| `interloper-db` | Persistence and migrations. |
| `interloper-api` | The HTTP backend the UI talks to. |
| `interloper-scheduler` | Cron controller, hook evaluator, credential renewal, queue worker, reaper, launchers. |
| `interloper-app` | The built SPA, served by the API process. |

## Images

Every release publishes one image per role to `ghcr.io/digitl-cloud`, plus a Helm chart that
deploys them. Each image comes in two variants:

| Tag | Carries |
|-----|---------|
| `interloper-<role>:<version>` | **Loaded**: the role's own packages, every component class a catalog can name (ready-made sources, BigQuery and GCS destinations, the Slack hook) and what the role runs on (both launchers on the scheduler, the agent on the api, telemetry). |
| `interloper-<role>:<version>-slim` | **Slim**: `interloper-core` plus the role's own packages, nothing optional. No sources, no destinations, no launcher beyond in-process, no telemetry SDK. |

The roles are `api`, `scheduler`, `core`, `mcp` and `frontend` (nginx, single variant). The
loaded images are what the Helm chart deploys and what a deployment configured from the
catalog wants: `launcher.type` and `agent.enabled` select between things already in the image,
so switching one is a restart and never a rebuild.

`core` is the framework itself, with no platform around it: the Kubernetes runner uses it as
the per-asset Job target, and `interloper-core:<version>-slim` is `interloper-core` and nothing
else, which makes it the base to build on when you ship your own components.

Two rules decide what a loaded image carries. Any role that builds a catalog must be able to
import every class the catalog can name, which is why the api and mcp ship sources,
destinations and hooks they never execute: they *describe* them, and a class that fails to
import is skipped with a warning rather than an error, so the answer would quietly be wrong.
The vendor SDKs (`bingads`, `facebook-business`) are the exception, because the
asset modules guard those imports: only the roles that actually execute assets, `scheduler` and
`core`, carry them. That single distinction is why the api and mcp images are a fraction of the
size of the two that run assets.

## Extending an image

The slim images exist to be built on. Every package is on PyPI, so adding what a deployment
needs is an install in a child image:

```dockerfile
FROM ghcr.io/digitl-cloud/interloper-scheduler:<version>-slim

USER root
RUN pip --python /interloper/.venv/bin/python install --no-cache-dir \
      "interloper-assets[facebook]" \
      interloper-google-cloud \
      my-own-connectors
USER app
```

The `--python` flag matters, and it goes before the subcommand. The application lives in the
virtualenv at `/interloper/.venv`, which was built by uv and therefore has no `pip` of its own;
a bare `pip install` would resolve to the base image's interpreter instead and land the package
somewhere the app never looks, with no error to show for it.

Anything installed this way registers itself: a package declaring components in its manifest's
`components` section joins the catalog on the next start, with no change to the image's command.
List what you want enabled under `catalog.include` and the deployment sees exactly that, as
described in [Catalog](../guide/catalog.md) and
[Extensions & registries](../extending/extensions.md).

An extension that ships routes or a UI goes into the **api** image: the API mounts its routes
and serves its UI bundle, and the frontend image only proxies `/api` to it. Install it in the
scheduler or core image as well when it also brings components that run there.

The same recipe works on a loaded image when you want everything it ships plus your own
components.

## One process per role

Each role starts through the command its package contributes, which is what the images run:

```sh
interloper api                                  # the api image: the HTTP API
interloper scheduler --cron --worker --reaper   # the scheduler image: cron (with hooks and renewal), worker, reaper
```

`interloper scheduler` takes `--no-cron`, `--no-worker` and `--no-reaper` to split its services
across replicas: cron and the reaper are singletons, the worker scales out, and replicas split
the work through row locks. Without a flag, a service follows its `enabled` setting
(`cron.enabled`, `worker.enabled`, `reaper.enabled`), which every pod reading the same
`interloper.yaml` shares; that is why the images and the chart name all three.

## One process

```sh
interloper app --api --cron --worker --reaper
```

runs every service in one process against the configured Postgres, serving the UI on port 3000.
It needs `interloper-app` installed. Each service can be toggled off on its own. Local work runs
through `interloper dev` instead (below).

## Configuration

`interloper.yaml` in the working directory, or `INTERLOPER_*` variables:

```yaml
postgres:
  host: localhost
  user: interloper
  database: interloper          # password: INTERLOPER_POSTGRES_PASSWORD

auth:
  google_client_id: ...
  google_client_secret: ...
  microsoft_client_id: ...
  microsoft_client_secret: ...
  allowed_domains: [example.com]

catalog:
  include:
    - my_package.sources.Shop
    - interloper_assets.facebook_ads.connector.source.FacebookAds
```

The file is not interpolated: a field left out of a block is read from its `INTERLOPER_<SECTION>_<FIELD>`
variable, which is where secrets go. `INTERLOPER_ENCRYPTION_KEY` is required while login or
encryption is on, as both are by default, and the api, scheduler and MCP server refuse to start
without it, naming the setting: resource configs are encrypted at rest with it, and a login signs the
cookie it keeps between the provider's two legs with a key derived from it, so every replica can
finish a login another one started. `auth.enabled: false` and `encryption.enabled: false` turn them
off for an instance only its developer reaches, as `interloper dev`'s projects do: every caller acts
as the local developer, a super-admin, the platform answers only the hosts `server` names and the
loopback and refuses a write or a realtime socket another site's page starts, and resources are
stored in plaintext. A resource stored encrypted stays unreadable while encryption is off. People sign in with a
Google account or a Microsoft work or school account, whichever providers have a client configured.
The Microsoft app registration is multi-tenant and emits the optional ID token claims `email` and
`xms_edov`: a login whose address does not belong to a verified domain is refused. The address is
what a profile is trusted by: a first login, through either provider, whose address a profile already
holds is offered to link to it. The person proves the profile is theirs by signing in the way it
already does, which links the new account at once, or, with SMTP configured, by following a link
emailed to its address within the hour; nothing is stored until one of them happens. People see and
remove their ways to sign in under Settings, Authentication, Sign in; removing one signs out their
other sessions, and the last one stays.
`allowed_domains` restricts who may sign up; `super_admin_emails`
bootstraps platform administrators, promoted when the API starts and at login (promote-only). Once
one exists, super-admins grant and revoke the access from the admin portal's Users page, and
register the OAuth clients of apps that cannot register themselves on its OAuth clients page (see
[Connecting clients](connecting-clients.md#registering-a-client-yourself)). In-house OAuth app credentials for connectors live in
`INTERLOPER_<PROVIDER>_CLIENT_ID` and `_CLIENT_SECRET`; a provider without them has no sign-in
tab, only manual credential entry. Its redirect URI, to register in the provider console, is
`<server.external_url>/auth/<provider>`, unless `INTERLOPER_<PROVIDER>_REDIRECT_URI` overrides it. The full settings list is in
[Settings](../reference/settings.md). With the Helm chart, each key of the release Secret (`secrets`)
reaches every interloper pod as the variable of the same name; the root-level `extraEnv` maps
keys from other Secrets one by one.

## Database

```sh
interloper db init          # create the database, tables and run migrations; idempotent
interloper db upgrade       # migrate an existing database to head
```

`interloper db init` is the only command that writes the schema; run it once per release, before
the serving commands. `interloper api`, `interloper scheduler` and `interloper app` never write it:
they stop at startup, naming `interloper db init`, while the database is behind the release, and
serve one ahead of it, as after a rollback. A single container runs
`interloper db init && interloper app`.

## Local development

`interloper dev` serves the project in the current directory, its own sources and extensions
included, on `127.0.0.1`, opening the app on an organisation named after the project, and
restarts the platform when one of its Python files changes; [Extensions](../extending/extensions.md#building-it-with-the-sdk) walks
through it.

The repository runs the same way, from its root: `uv run interloper dev -f dev/collection.yaml --run`
serves it with the Nuxt dev server on port 3000, declares the demo source and a daily job, and
fires the job once, its state in SQLite under `.interloper/` unless a Postgres is configured; its
`interloper.yaml` turns login and encryption off, so it needs no key and no login provider.
`make compose-up` runs the roles' images in Docker instead, a seed putting the demo source and its
job in, and nginx serving the built app, encryption on and login off unless
`INTERLOPER_AUTH_ENABLED=true`. The screenshots on the [Tour](index.md) come from a
seeded instance with a few more demo components added.
