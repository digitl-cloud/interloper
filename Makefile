.PHONY: build docker-build docker-build-linux docker-push docker-build-push \
        compose-up compose-down compose-seed \
        scale-up scale-down scale-reset scale-generate scale-scheduler scale-load scale-lineage


# ###############
# SETUP
# ###############

setup:
	pre-commit install
	uv sync --all-packages --all-extras


# ###############
# QUALITY
# ###############

check-python:
	uv run ruff check packages
	uv run ruff format --check
	uv run ty check
	PYTHONDONTWRITEBYTECODE= uv run pytest -n auto --maxprocesses 4

# Every extension UI in the pnpm workspace: the extensions' own and the examples'.
EXTENSION_UIS := --filter './packages/extensions/*/ui' --filter './examples/*/ui'

check-typescript:
	cd packages/platform/interloper-app/app && pnpm run lint && pnpm exec nuxt typecheck
	pnpm --filter @interloper/ui build
	pnpm --filter @interloper/ui $(EXTENSION_UIS) typecheck

check:
	make check-python
	make check-typescript


# ###############
# BUILD
# ###############

build-app:
	cd packages/platform/interloper-app/app && pnpm install && NUXT_PRESET=static pnpm build
	rm -rf packages/platform/interloper-app/src/interloper_app/static/*
	cp -r packages/platform/interloper-app/app/.output/public/* packages/platform/interloper-app/src/interloper_app/static/
	touch packages/platform/interloper-app/src/interloper_app/static/.gitkeep

# Each UI builds into its Python package's static/, which the package's wheel carries.
build-extensions:
	pnpm install
	pnpm --filter @interloper/ui build
	pnpm $(EXTENSION_UIS) build

# The SDK as npm installs it, from a project outside the workspace.
check-sdk-package:
	pnpm --filter @interloper/ui build
	pnpm --filter @interloper/ui check:package

# An extension created, grown, built and checked with `interloper extension`, in a fresh project.
check-extension:
	pnpm --filter @interloper/ui build
	uv run --no-project python dev/check_extension.py


# ###############
# DOCKER
# ###############

REGISTRY      := europe-docker.pkg.dev/dc-int-connectors-prd/docker
VERSION       := $(shell python -c "import tomllib; print(tomllib.load(open('pyproject.toml','rb'))['project']['version'])")
# What a loaded image carries is set by build args of the dockerfile, which is
# the single source of truth for it. Set one here to override it for a local
# build (e.g. `make docker-build-api COMPONENT_PACKAGES=interloper-google-cloud`);
# left unset, the dockerfile default is what ships.
COMPONENT_PACKAGES ?=
ASSETS_EXTRAS      ?=
API_EXTRAS         ?=
COMMON_EXTRAS      ?=

# Only what is explicitly set above reaches docker: the slim stages declare
# none of these ARGs, so passing one there would only warn about an unconsumed
# build arg.
BUILD_ARGS := $(foreach arg,COMPONENT_PACKAGES ASSETS_EXTRAS API_EXTRAS COMMON_EXTRAS,\
                $(if $($(arg)),--build-arg $(arg)=$($(arg))))

# Image catalog. Each role is its own repository "interloper-<role>", and each
# Python role ships two variants: the loaded image on the bare tag, and the
# extras-free one on a "-slim" tag.
#   interloper-<role>:<version>        loaded (every package and extra the role can use)
#   interloper-<role>:<version>-slim   slim (core + the role's own packages)
# plus the matching "latest" / "latest-slim" tags on stable releases.
# Each stem here is also the dockerfile target that builds it.
# NOTE: the `docker` job matrix in .github/workflows/publish.yaml mirrors this
# catalog; update both together when adding or removing a role or variant.
ROLES := api frontend core scheduler mcp

# The frontend is nginx serving static files: nothing optional to strip, so it
# ships as a single image.
SLIM_ROLES := api core scheduler mcp

TARGETS := $(ROLES) $(addsuffix -slim,$(SLIM_ROLES))

# Split a stem ("scheduler-slim") back into its role and variant.
is_slim   = $(filter %-slim,$(1))
role_of   = $(patsubst %-slim,%,$(1))
image_of  = interloper-$(call role_of,$(1))
tag_of    = $(VERSION)$(if $(call is_slim,$(1)),-slim)
latest_of = latest$(if $(call is_slim,$(1)),-slim)

# Pattern rules. Order matters on macOS' GNU make 3.81 (no shortest-stem):
# the more specific docker-build-linux-% must come first.
docker-build-linux-%:
	docker build --target $* -f dockerfile --platform linux/amd64 \
		$(BUILD_ARGS) \
		-t $(call image_of,$*):$(call tag_of,$*) \
		-t $(call image_of,$*):$(call latest_of,$*) \
		-t $(REGISTRY)/$(call image_of,$*):$(call tag_of,$*) \
		-t $(REGISTRY)/$(call image_of,$*):$(call latest_of,$*) .

docker-build-%:
	docker build --target $* -f dockerfile \
		$(BUILD_ARGS) \
		-t $(call image_of,$*):$(call tag_of,$*) \
		-t $(call image_of,$*):$(call latest_of,$*) \
		-t $(REGISTRY)/$(call image_of,$*):$(call tag_of,$*) \
		-t $(REGISTRY)/$(call image_of,$*):$(call latest_of,$*) .

docker-push-%:
	docker push $(REGISTRY)/$(call image_of,$*):$(call tag_of,$*)
	docker push $(REGISTRY)/$(call image_of,$*):$(call latest_of,$*)

docker-build:       $(addprefix docker-build-,$(TARGETS))
docker-build-linux: $(addprefix docker-build-linux-,$(TARGETS))
docker-push:        $(addprefix docker-push-,$(TARGETS))

docker-build-push:
	$(MAKE) docker-build-linux
	$(MAKE) docker-push


# ###############
# COMPOSE STACK
# ###############
#
# The roles' images in Docker (Postgres, api, scheduler, frontend), seeded by
# dev/seed.py, with no host Postgres or Python. The local instance needs no
# target: `uv run interloper dev -f dev/collection.yaml` (see AGENTS.md).
#
#   make compose-up     build and start everything, the app on http://localhost:3000
#   make compose-down   stop it and drop its database
#   make compose-seed   run only the one-shot seed
DEV_DIR := dev

# Dev super-admin: the seed promotes the profile holding this address, and your
# first login with it joins that profile. Resolved highest-first from: the make
# command line, a repo-root .env (gitignored), the shell env, else the default
# below. Set it once in .env, e.g.:
#   INTERLOPER_DEV_USER_EMAIL=you@example.com
-include .env
# Read only for the variables COMPOSE_ENV forwards, never exported: an export
# would hand .env to every recipe, the test run included.
INTERLOPER_DEV_USER_EMAIL ?= admin@dev.local

# The app login's providers (the /auth flow), Google and Microsoft. Put each
# client id + secret in .env (they're secrets). A provider's client must list
# http://localhost:3000/api/auth/<provider>/callback as a redirect URI for
# compose; cookie_secure=false lets the session cookie stick over local http.
INTERLOPER_AUTH_GOOGLE_CLIENT_ID ?=
INTERLOPER_AUTH_GOOGLE_CLIENT_SECRET ?=
INTERLOPER_AUTH_MICROSOFT_CLIENT_ID ?=
INTERLOPER_AUTH_MICROSOFT_CLIENT_SECRET ?=
INTERLOPER_AUTH_COOKIE_SECURE ?= false
# Login is off in compose unless this is true (then a provider above signs in).
INTERLOPER_AUTH_ENABLED ?= false

# Forward the dev-user identity and the providers (resolved from .env / shell
# env above) into compose's env interpolation.
COMPOSE_ENV := INTERLOPER_DEV_USER_EMAIL=$(INTERLOPER_DEV_USER_EMAIL) \
               INTERLOPER_AUTH_GOOGLE_CLIENT_ID=$(INTERLOPER_AUTH_GOOGLE_CLIENT_ID) \
               INTERLOPER_AUTH_GOOGLE_CLIENT_SECRET=$(INTERLOPER_AUTH_GOOGLE_CLIENT_SECRET) \
               INTERLOPER_AUTH_MICROSOFT_CLIENT_ID=$(INTERLOPER_AUTH_MICROSOFT_CLIENT_ID) \
               INTERLOPER_AUTH_MICROSOFT_CLIENT_SECRET=$(INTERLOPER_AUTH_MICROSOFT_CLIENT_SECRET) \
               INTERLOPER_AUTH_COOKIE_SECURE=$(INTERLOPER_AUTH_COOKIE_SECURE) \
               INTERLOPER_AUTH_ENABLED=$(INTERLOPER_AUTH_ENABLED)

compose-up:
	cd $(DEV_DIR) && $(COMPOSE_ENV) docker compose up --build

compose-down:
	cd $(DEV_DIR) && docker compose down -v

compose-seed:
	cd $(DEV_DIR) && $(COMPOSE_ENV) docker compose up --build seed

# ###############
# SCALE TEST
# ###############
#
# A stack shaped like production (Postgres held to its database tier, two api
# replicas behind a proxy) to load with many organisations, browsers and runs.
# See dev/scale/ and the "Scale test" section of AGENTS.md.
#
#   make scale-up                               # build the api from this checkout, start the stack
#   make scale-generate ARGS="--orgs 20"        # add organisations with history and sessions
#   make scale-scheduler ARGS="--live-runs 3"   # scheduler loops + pods, in one terminal
#   make scale-load ARGS="--stages 10,25,50"    # browsers, in another
#   make scale-lineage ARGS="--repeat 5"        # time the toolkit's lineage tools on the database
#   make scale-down                             # stop it and drop the database
SCALE_DIR := dev/scale
SCALE_ENV := INTERLOPER_POSTGRES_HOST=localhost \
             INTERLOPER_POSTGRES_PORT=5434 \
             INTERLOPER_POSTGRES_USER=postgres \
             INTERLOPER_POSTGRES_PASSWORD=postgres \
             INTERLOPER_POSTGRES_DATABASE=interloper \
             INTERLOPER_ENCRYPTION_KEY=scale-encryption-key-not-for-production

scale-up:
	cd $(SCALE_DIR) && docker compose up -d --build

scale-down:
	cd $(SCALE_DIR) && docker compose down -v
	rm -f $(SCALE_DIR)/state/sessions.json

# Drop and recreate the database; the api replicas are stopped around it, since
# a reset cannot drop a database they are connected to.
scale-reset:
	cd $(SCALE_DIR) && docker compose stop api proxy
	cd $(DEV_DIR) && $(SCALE_ENV) uv run interloper db reset --yes
	rm -f $(SCALE_DIR)/state/sessions.json
	cd $(SCALE_DIR) && docker compose start api proxy

scale-generate:
	cd $(DEV_DIR) && $(SCALE_ENV) uv run python scale/generate.py $(ARGS)

scale-scheduler:
	cd $(DEV_DIR) && $(SCALE_ENV) uv run python scale/scheduler.py $(ARGS)

scale-load:
	cd $(DEV_DIR) && uv run python scale/load.py $(ARGS)

scale-lineage:
	cd $(DEV_DIR) && $(SCALE_ENV) uv run python scale/lineage.py $(ARGS)
