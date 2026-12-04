# Writing an extension in its own repository

An extension is a Python package that adds to interloper: sources and connections, settings,
commands, API routes, a page in the app. This page builds one from an empty directory with the
packages PyPI and npm publish, runs it inside the real app while you edit it, and ships it as a
wheel. [Extensions & registries](extensions.md) explains what each part does once it is
installed.

## What you need

- [uv](https://docs.astral.sh/uv/), which runs every command below.
- Node.js and npm, for a UI only.
- macOS or Linux. On Windows, work inside WSL.

## Create the project

An extension starts as an ordinary uv library, with `interloper-app` as its one development
dependency: it carries the platform you run locally and the `interloper extension` commands.

```sh
uv init --lib interloper-acme
cd interloper-acme
uv add --dev interloper-app
uv run interloper extension init
```

`init` makes the project an extension and declares nothing yet:

- `pyproject.toml` gains the `interloper.extensions` entry point naming the package, and
  `interloper-core` as a dependency;
- `src/interloper_acme/extension.yaml` is the manifest: the extension's key (`acme`), its name and
  description, and later every part it declares;
- `interloper.yaml` is the configuration every `interloper` command run in this directory reads.
  It turns login and encryption off, so the local instance needs no login provider and no key:
  every request acts as its local developer, and what it stores is plaintext. It holds no secret:
  commit it with the project. The local instance keeps its state in SQLite files in `.interloper/`, which
  ignores itself and which `interloper dev` offers to start afresh when a release changes the
  database ([Extensions](extensions.md#building-it-with-the-sdk)); add a `postgres` section to
  keep it in a Postgres you run instead.

## Add what it declares

`add` writes one part, its files and its manifest entry, and adds the dependency the part needs.
A name defaults to the extension's key.

```sh
uv run interloper extension add source weather
uv run interloper extension add connection weather
uv run interloper extension add settings
uv run interloper extension add command sync
uv run interloper extension add routes
uv run interloper extension add ui
```

| Part | Writes | Declares |
|---|---|---|
| `source` | `src/interloper_acme/weather/source.py`: a source and its assets | `components` |
| `connection` | `src/interloper_acme/weather/connection.py`: the credentials a source reads | `components` |
| `settings` | `src/interloper_acme/settings/acme.py`: a settings section `interloper.yaml` fills | `settings` |
| `command` | `src/interloper_acme/commands/sync.py`: an `interloper sync` command | `cli` |
| `routes` | `src/interloper_acme/routes.py`: API routes under `/api/organisations/{org_id}/ext/acme` | `routes` |
| `ui` | `ui/`, a Vue page built with `@interloper/ui`, and `src/interloper_acme/ui.py` declaring its build | `ui` |

`add ui` adds the routes when the extension has none, since its page reads them. Edit the files
as you like: the manifest names them, nothing else does.

## Run it in the app

```sh
uv run interloper dev
```

`dev` serves the project with the real app on `http://127.0.0.1:3000`, and opens it in your
browser on an organisation named after the project, where your extension's pages are in the
sidebar; with login off, you are its local developer. Keep
it running while you work:

- an edit to a Python file, the manifest or `interloper.yaml` restarts the platform;
- the UI comes from its own Vite dev server, built or not: a stylesheet edit applies in place and
  a `.vue` edit reloads the page.

`--port` serves on another port, and `--no-browser` only prints the address. A source class
can join the catalog without an extension, from any module: `uv run interloper dev weather.OpenMeteo`.
The collection can also come from files: an instance in a module (`uv run interloper dev
weather.paris`), or the documents of a spec file (`uv run interloper dev -f collection.yaml`).
Either serves the collection from those files alone, read-only in the app, from a database of its
own, and `--run` fires each job they declare once at start; without them, `dev` serves the
collection you build in the app. To run against a checkout of the platform instead of its
release, its app and its `@interloper/ui` included, add it editable:
`uv run --with-editable <checkout>/packages/platform/interloper-app interloper dev`.
[Extensions & registries](extensions.md#building-it-with-the-sdk) says more about all three.

## Build and ship it

```sh
uv run interloper extension build
uv run interloper extension check
```

`build` installs the UI's dependencies, type-checks and builds it into `src/interloper_acme/static/`,
then builds the sdist and the wheel into `dist/`, and checks that the wheel carries the UI.
`check` imports every entry of every installed manifest and names what fails or what nothing
reads. Publish the wheel the way you publish any package (`uv publish`); a deployment installs it
beside the platform, and its parts appear with no other change.
