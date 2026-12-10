# CHANGELOG

<!-- version list -->

## v0.153.0 (2026-12-10)

### Refactoring

- File formats are a registry and Parquet moves to interloper-arrow
  ([`79f4789`](https://github.com/digitl-cloud/interloper/commit/79f4789b338b88e9be516eaac5fd9d98b1c8ed7e))

- One wire shape for a component reference and an edge
  ([`934bb62`](https://github.com/digitl-cloud/interloper/commit/934bb628c1f0f63d1c186e3d4966663fdee5d295))

- Responses nest the component they name
  ([`8ad2197`](https://github.com/digitl-cloud/interloper/commit/8ad21977cb9dda8dfd7c19a93f706cb035eb246f))

- The platform's component ref replaces the outline
  ([`99333b0`](https://github.com/digitl-cloud/interloper/commit/99333b04533308b3ea42eaf7e87fd83379e9c3fd))

### Breaking Changes

- A run or backfill (API, overview recent, realtime record, toolkit) carries component {id, kind,
  key, source_key, parent_id, name}, null once its target is deleted, in place of component_kind,
  component_key and component_name; the API drops component_id, the realtime record keeps it. The
  overview's attention nests component, upcoming nests job, coverage sources nest component, and
  name no longer falls back to the key: label with name ?? key. The toolkit's run and backfill tools
  answer RunResponse and BackfillResponse (execution_counts or run_counts where they list or read
  one); job_health, run_stats and error_breakdown rows nest job, pipeline_overview attention nests
  component, asset_coverage rows nest asset. RunResponse and BackfillResponse import from
  interloper_db, and their from_run and from_backfill take a collection. JobOutcome.job and
  KeyCoverage.asset replace their flat fields. A local SQLite database made before this release is
  refused: delete .interloper/.


## v0.152.0 (2026-12-09)

### Bug Fixes

- **assets**: A TikTok Ads connection entered by hand carries its app ID and secret
  ([`94b1720`](https://github.com/digitl-cloud/interloper/commit/94b17201ef247959afa7804e36f37017d205bb3f))

- **assets**: Facebook ad_accounts no longer requests failed_delivery_checks
  ([`eec3f8e`](https://github.com/digitl-cloud/interloper/commit/eec3f8e59eac2f47c34b2d939587ffb71a1b8162))

### Chores

- **dev**: The scale harness generates star schemas and reads asset rows
  ([`558c331`](https://github.com/digitl-cloud/interloper/commit/558c3318e5b603940e07bdadea596efa76d68102))

### Documentation

- Design rules for what a change may add
  ([`cb097bc`](https://github.com/digitl-cloud/interloper/commit/cb097bc848b8d74107f0e75a24e78ec2a8f55c7d))

### Features

- A connection setup link creates the connection under a known id
  ([`d66bbe7`](https://github.com/digitl-cloud/interloper/commit/d66bbe7ce18980cbc2a5fa792a58c7a651a2898d))

- Star-schema dimensions are tables rebuilt by each star run
  ([`d3e9d81`](https://github.com/digitl-cloud/interloper/commit/d3e9d8138e8240324e1490737cef91ff1b7854aa))

- **mcp**: Create connections from credentials already in the conversation
  ([`1107450`](https://github.com/digitl-cloud/interloper/commit/11074501fb7cbf29bd8b594d22c22247b002072d))

- **mcp**: Open the connection form through URL elicitation
  ([`7705e2c`](https://github.com/digitl-cloud/interloper/commit/7705e2c13e242ad08660c9346dfb9c4cc6234af1))

### Performance Improvements

- Components load only what their caller reads
  ([`8101207`](https://github.com/digitl-cloud/interloper/commit/8101207e5435f34c5ed4579556f21e60bdbe431b))

### Refactoring

- An asset declares how it is computed and where it is stored
  ([`9370aba`](https://github.com/digitl-cloud/interloper/commit/9370abae8311ac6cea5fe2603956498c6cb1ac13))

- Components resolve through a collection and relations hold refs until read
  ([`bfbcdcb`](https://github.com/digitl-cloud/interloper/commit/bfbcdcb4f5e701f9cf4dc318202393dac8377cc0))

- The Python compute alone shapes what data() returned
  ([`27c2c2d`](https://github.com/digitl-cloud/interloper/commit/27c2c2d5ad765ff28851c2e44718a0d5a0dba9e2))

### Breaking Changes

- `interloper_db.HydrationError` and `interloper_db.ComponentDriftError` are removed; catch
  `ComponentLoadError`, and `DecryptionError` for a payload that no longer decrypts.

- `ComponentStore.load(id)` is removed; use `store.collection(org_id).load(str(id))`.

- `RelationStore.list(org_id, query)` is removed; use `store.collection(org_id).edges(query)`.

- `Relation.fills` is private; use `Relation.matches(owner, collection)`.

- The asset rows and partition row counts routes answer 409, not 404, for a component that no longer
  builds, as every other route does.


## v0.151.0 (2026-12-07)

### Features

- **k8s**: Run and operation pods are not safe to evict
  ([`4ebdd74`](https://github.com/digitl-cloud/interloper/commit/4ebdd7492cc1684fed2e0e4743e5f66b534c946a))


## v0.150.0 (2026-12-04)

### Bug Fixes

- **app**: An extension's utilities rank below the app's
  ([`7d61f08`](https://github.com/digitl-cloud/interloper/commit/7d61f08fb77d0f217eb5e3ec4e4620e44a980f60))

- **app**: Interloper dev signs in on the organisation, not an extension's page
  ([`89cafd8`](https://github.com/digitl-cloud/interloper/commit/89cafd811e20ffc2f4d674ee24e311e2d843131c))

### Chores

- Add a review-slop skill for a branch's Python
  ([`bab9d13`](https://github.com/digitl-cloud/interloper/commit/bab9d137f16ce0097b4db3df13049cb8d00560e2))

- Run the repository with interloper dev alone
  ([`ff9995e`](https://github.com/digitl-cloud/interloper/commit/ff9995efb518b0a20551254bee590643cf892554))

### Documentation

- A star schema's group names its platform, which cross-platform sources stamp
  ([`a4c6839`](https://github.com/digitl-cloud/interloper/commit/a4c6839b89037fc0f648279280d19427fb16e193))

### Features

- Settings turn login and encryption off, and interloper dev runs on them
  ([`a030e11`](https://github.com/digitl-cloud/interloper/commit/a030e11e7ae1649f2ee85ae20c5e1ee053df4292))

- **app**: An extension's UI builds against the checkout's SDK in interloper dev
  ([`9f5dee0`](https://github.com/digitl-cloud/interloper/commit/9f5dee0cef32593ea99b1a52d996f1d6b442c5fd))

- **app**: Asset UI actions in the modal's header, beside a References switch
  ([`e508917`](https://github.com/digitl-cloud/interloper/commit/e5089174acd0f9c10868d44facf56326a1cac1aa))

- **app**: Interloper dev --run fires each declared job once at start
  ([`3acd490`](https://github.com/digitl-cloud/interloper/commit/3acd4905bfc77fc1804f171c68ebf619ee61b60f))

- **app**: Interloper dev serves the app from an editable platform checkout
  ([`9a2f217`](https://github.com/digitl-cloud/interloper/commit/9a2f217187b86d244d90a5acbfefc4ebd47625ab))

- **core**: The CSV destination is content, enabled like any other component
  ([`cc550ef`](https://github.com/digitl-cloud/interloper/commit/cc550efb71d05aed383bf06787eb05fdff51ae31))

### Breaking Changes

- Login and encryption are on by default and need INTERLOPER_ENCRYPTION_KEY: the api, the scheduler
  and the mcp server no longer start without it. The auth settings section moves to interloper-db
  (interloper_db.settings.AuthSettings). The release invalidates the tokens of runs in flight, so
  deploy it while no run executes.


## v0.149.0 (2026-12-01)

### Bug Fixes

- **app**: Keep upstream picks and counts consistent, name each source's type
  ([`69a03ff`](https://github.com/digitl-cloud/interloper/commit/69a03ffcb513a8ec7f7e8e7a5abb668c13b2f2d2))

- **dev**: The scale harness reads relation rows by their renamed columns
  ([`9cc1241`](https://github.com/digitl-cloud/interloper/commit/9cc124191d09dcdd25c5da0cc0509194dd8e1c82))

### Features

- References the app edits, and an asset's rows read through its destinations
  ([`a481476`](https://github.com/digitl-cloud/interloper/commit/a48147679918c4ab8ba0f22e7263f0c675b63fa5))

- **app**: Asset UIs, row previews and table editors
  ([`0d6a82b`](https://github.com/digitl-cloud/interloper/commit/0d6a82bc804447fff806194b9ea6bd2ec47eac6c))

- **app**: Interloper dev offers to recreate a SQLite database at another revision
  ([`eb78481`](https://github.com/digitl-cloud/interloper/commit/eb78481c1bcbaffd0c33f560632d5824667dd47c))


## v0.148.0 (2026-11-26)

### Features

- An asset's upstream relations read only its upstream sources
  ([`d331726`](https://github.com/digitl-cloud/interloper/commit/d33172601136a9a00e804a5bf1615b04fa24f1ad))

- **app**: Choose the sources a source and an asset read
  ([`0e7242d`](https://github.com/digitl-cloud/interloper/commit/0e7242df52e7e9a97cac1f17de189f2f6503e595))

- **assets**: A star schema takes its platform's discriminator, so several share a dataset
  ([`67245c4`](https://github.com/digitl-cloud/interloper/commit/67245c4a7915bbcd49d430b4afdecaf91c4a29bd))

### Refactoring

- Name relation rows from, relation and to
  ([`a127d0f`](https://github.com/digitl-cloud/interloper/commit/a127d0f54b54be5a6ddd09553f131d7be81972f7))

### Breaking Changes

- The relation API speaks the same names. GET /relations returns from_id, relation, to_id, from_kind
  and to_kind and filters on relation, from_kind, to_kind and to_id; a component's relations carry
  to_id, to_kind, to_key and to_name; POST /components/{id}/relations takes {relation, to_id};
  DELETE is /components/{id}/relations/{relation}/{to_id}; bind_relation and unbind_relation take
  relation and to_id; lineage edges carry relation instead of param_name.


## v0.147.0 (2026-11-25)

### Bug Fixes

- **app**: A user's chat message stands out from the panel
  ([`34aa082`](https://github.com/digitl-cloud/interloper/commit/34aa082b032c4aa504ecb1162ba30b7a74bac040))

- **app**: Chat tables and inline code on the app's type scale
  ([`509150d`](https://github.com/digitl-cloud/interloper/commit/509150db707da6fad78c7b033d0b7076b84a6ff1))

- **app**: Overview skeletons as tall as what replaces them
  ([`6d6366f`](https://github.com/digitl-cloud/interloper/commit/6d6366f6ad117463a04ff26c46cc18ba5af428d1))

- **app**: Pad the agent panel's chat bubbles
  ([`543180d`](https://github.com/digitl-cloud/interloper/commit/543180d87037f7d1da73acdd410365133d746f72))

- **app**: Space the asset pane at 16px
  ([`bc3100e`](https://github.com/digitl-cloud/interloper/commit/bc3100ee242d5b9ef45bd9573f6040f1a5843792))

### Chores

- Cap function complexity at today's maximum
  ([`e2d7f6f`](https://github.com/digitl-cloud/interloper/commit/e2d7f6f7b0d68d97b8166e2aaec303dc84454cd1))

- One ruff config for the workspace
  ([`5c7917d`](https://github.com/digitl-cloud/interloper/commit/5c7917dff75f05cb062f1173f455b28f050df066))

### Continuous Integration

- Trigger a downstream build once a release's images are tagged
  ([`2a1c357`](https://github.com/digitl-cloud/interloper/commit/2a1c357b77a881b7a409682c566f2ddb768643b0))

- Wait for a running Checks before releasing
  ([`1beb2f3`](https://github.com/digitl-cloud/interloper/commit/1beb2f3babd9688b0e8454cbf6b23934e27e45ef))

### Features

- **app**: A connection's last renewal before its next
  ([`22e228d`](https://github.com/digitl-cloud/interloper/commit/22e228d4ec45cf1169acb71410052ac17a20865c))

- **app**: Fade pages and content in, on one easing
  ([`62b467e`](https://github.com/digitl-cloud/interloper/commit/62b467e210f2d37593c2a8358c7175282da0646a))

- **app**: Gray Alpha and Beta badges
  ([`7391c1c`](https://github.com/digitl-cloud/interloper/commit/7391c1c368f55bf86813ce32fe86a85faaac7d6f))

- **app**: The agent panel as a full-height column
  ([`cdf7beb`](https://github.com/digitl-cloud/interloper/commit/cdf7beb978fd6bfde193e2e2c47b4cbada742903))

- **app**: The Assets status filter back inline
  ([`81fc31f`](https://github.com/digitl-cloud/interloper/commit/81fc31f6eadcf63ae61b31fb006522e28ac1c6ad))

- **app**: The overview on the list pages' width
  ([`e974e41`](https://github.com/digitl-cloud/interloper/commit/e974e412cf324d4a6e8a316ccd42434ab2984c3a))

- **google-cloud**: Describe the BigQuery destination
  ([`3e9e727`](https://github.com/digitl-cloud/interloper/commit/3e9e727911282b2aa4c7862598b4ae0588de0d1e))

- **sql**: The SQL database destination leaves alpha
  ([`1f14c9d`](https://github.com/digitl-cloud/interloper/commit/1f14c9d4d83900cd1bba37b589e2ad843d70ac86))

### Refactoring

- Enable bugbear, simplify, comprehension, perf and clock rules
  ([`181cbb1`](https://github.com/digitl-cloud/interloper/commit/181cbb1d76f3043b4387f690a2e45110f13e649e))


## v0.146.0 (2026-11-25)

### Bug Fixes

- **app**: Square a table row's highlight
  ([`90389fb`](https://github.com/digitl-cloud/interloper/commit/90389fb9cbc4800fb0f99d986a29b8dc0a48dd34))

### Continuous Integration

- Build arm64 images on native runners, and release without rerunning the checks
  ([`06e26f2`](https://github.com/digitl-cloud/interloper/commit/06e26f2f5e8e4a60c926a10b0bf879b635a7ed1c))

### Documentation

- Name the example extension interloper-acme
  ([`acde364`](https://github.com/digitl-cloud/interloper/commit/acde3642275d3d9fa6c52a6da70e1043a516e0ce))

### Features

- Upstream relations follow the organisation
  ([`be1139c`](https://github.com/digitl-cloud/interloper/commit/be1139c7384cb42d129c4420cce5431e325d3014))

- **app**: Wider list column, the page recentres beside the agent, bigger titles
  ([`4898999`](https://github.com/digitl-cloud/interloper/commit/4898999fc7182956d924e04e3ed805049e8eb835))

### Performance Improvements

- Read followed upstream edges where the rows are read
  ([`deef01a`](https://github.com/digitl-cloud/interloper/commit/deef01ab4aff8bc3cdf284ccf8afe92441f5ecff))


## v0.145.0 (2026-11-24)

### Features

- **app**: Lay pages out on a content column
  ([`93e3cb8`](https://github.com/digitl-cloud/interloper/commit/93e3cb8ede9c81b1621436b715007a767f9e64e1))


## v0.144.0 (2026-11-24)

### Continuous Integration

- Keep a Docker build green when the build cache cannot be written
  ([`7de406b`](https://github.com/digitl-cloud/interloper/commit/7de406b2eff4b7cb2ba6b828e65d5ec64b144f75))

- Publish releases from the Publish workflow, idempotently
  ([`2c4c495`](https://github.com/digitl-cloud/interloper/commit/2c4c495419f06ead441ba405b7cc9b89310bce49))

### Features

- **app**: Quieter controls
  ([`b124c59`](https://github.com/digitl-cloud/interloper/commit/b124c590b1f5a3784970d374572807a3d00e7d03))

### Refactoring

- **assets**: Move the campaign matcher out of interloper-assets
  ([`822a1d8`](https://github.com/digitl-cloud/interloper/commit/822a1d8d30748fc0e761b04cbe9dde6717984b81))

### Breaking Changes

- **assets**: Interloper-assets no longer ships CampaignMatcher; a deployment that uses the
  campaign_matcher source installs the extension package that provides it.


## v0.143.0 (2026-11-24)

### Bug Fixes

- **api**: Require the FastAPI that lists route contexts
  ([`7beb3ca`](https://github.com/digitl-cloud/interloper/commit/7beb3ca6340eb8465ca6dcc0f91c45692a4cdb13))

- **mcp**: Serve through uvicorn without log handlers of its own
  ([`de639bc`](https://github.com/digitl-cloud/interloper/commit/de639bcfe0b2cd9d142fa5541c20a3d8413f621c))

### Features

- Log a project's own modules at the command's level
  ([`60dd47c`](https://github.com/digitl-cloud/interloper/commit/60dd47cf196ed7e0d160a7a065afaabc3b6481a1))

- Print one log format from every command
  ([`74b500e`](https://github.com/digitl-cloud/interloper/commit/74b500e6e7d480320dd535082834ed2c3af6d184))

- **app**: Drop the border from cards
  ([`6fce483`](https://github.com/digitl-cloud/interloper/commit/6fce4838a5e4f224839ccbee4df62dfa697ea956))

- **app**: Pad and space pages 16px at every width
  ([`a6bb21d`](https://github.com/digitl-cloud/interloper/commit/a6bb21dc3cb4acaca3d9ca6bec34d0dbec832612))

- **app**: Say when dev installs dependencies
  ([`45b2847`](https://github.com/digitl-cloud/interloper/commit/45b28476a237285978efc79688bf073e470ee00b))


## v0.142.0 (2026-11-24)

### Bug Fixes

- **app**: Resize the agent panel from its border, clear of the scrollbar
  ([`d126a40`](https://github.com/digitl-cloud/interloper/commit/d126a405c2d87ed37283160ae95278df09ce2436))

### Chores

- Leave migration revisions out of coverage
  ([`acd6260`](https://github.com/digitl-cloud/interloper/commit/acd62607232869ed57dbb414072e857f8b8d4595))

### Features

- **api**: Relay a SQLite database's changes to the realtime socket
  ([`6603cff`](https://github.com/digitl-cloud/interloper/commit/6603cffab53a6d887a92f8109963724ad45184cf))

- **app**: Fold the completed coverage types behind one show-all button
  ([`fcf2aea`](https://github.com/digitl-cloud/interloper/commit/fcf2aea93a7ef23898bf90eeea953b3cba8fe2d2))

- **app**: Run interloper dev on SQLite unless a Postgres is configured
  ([`06b4fce`](https://github.com/digitl-cloud/interloper/commit/06b4fce4f8e456039c58098cb4ceea1863ac5667))

- **db**: Bring a SQLite database up to what a Postgres one holds
  ([`334d093`](https://github.com/digitl-cloud/interloper/commit/334d093377584a6119c05cda111476f87c689cfd))

### Performance Improvements

- **api**: Keep the garbage collector off what the server loads before it starts
  ([`50ca03d`](https://github.com/digitl-cloud/interloper/commit/50ca03d819d3ecea4291b2810eb0cfab8530a956))

### Refactoring

- **db**: Leave a SQLite file's folder to interloper dev
  ([`1a28b81`](https://github.com/digitl-cloud/interloper/commit/1a28b81f6c86c99b0a8edfb166c7f847c413d41c))

- **db**: Never migrate a SQLite database
  ([`8f5adcc`](https://github.com/digitl-cloud/interloper/commit/8f5adcc209a22535eee54804d39abecb039ef28b))

- **db**: Stamp an execution's partition key in the fold on Postgres
  ([`8a8f078`](https://github.com/digitl-cloud/interloper/commit/8a8f078d0360d8151e7fa249e0ec25803e6adab3))

- **db**: Write the SQLite fold triggers as plain SQL
  ([`290e438`](https://github.com/digitl-cloud/interloper/commit/290e4386d6b65a74388b78205173cccb4109866e))


## v0.141.0 (2026-11-22)

### Bug Fixes

- **app**: Let an extension install on every Python the platform supports
  ([`66202f8`](https://github.com/digitl-cloud/interloper/commit/66202f8a5283478fd106c5b09939938fd32a9f56))

### Chores

- Give the scale test production's database round trip and one replica per browser
  ([`bc96942`](https://github.com/digitl-cloud/interloper/commit/bc96942da78a7172000e93d2adb237ebca64d128))

### Documentation

- Walk through writing an extension in its own repository
  ([`e07c1c3`](https://github.com/digitl-cloud/interloper/commit/e07c1c3b111905c1dfbaeb44df0d2056a210cb28))

### Features

- **app**: Serve a project with interloper dev
  ([`51527be`](https://github.com/digitl-cloud/interloper/commit/51527be1f63856e2f89c481cbf57d777c0a62436))

- **app**: Serve the collection from files with interloper dev -f
  ([`c343092`](https://github.com/digitl-cloud/interloper/commit/c3430926fbdcfbfcdbc9bf8e2c3b0e637670fb3a))

- **app**: Serve the repository with interloper dev and retire app --dev
  ([`0701f60`](https://github.com/digitl-cloud/interloper/commit/0701f601634670123e44a12f6983a89d0cb81f75))

- **app**: Start the Vite server of a UI added while interloper dev runs
  ([`58a7198`](https://github.com/digitl-cloud/interloper/commit/58a7198f4dcbe2c5bfaed1d37600587885b68cf9))

- **chart**: Autoscale the api and spread its pods
  ([`76c91d7`](https://github.com/digitl-cloud/interloper/commit/76c91d7b9cb26c65a6347907c44c7194daef1dec))

### Performance Improvements

- Compress what the api and the frontend send
  ([`9bf6307`](https://github.com/digitl-cloud/interloper/commit/9bf630728514c110350b78fb3dc1fc6fdaa22977))

- Read the coverage calendar level by level
  ([`e9d37ba`](https://github.com/digitl-cloud/interloper/commit/e9d37bada509fa2e12cd7b3ed697e62069d4f172))

- **api**: Serve the catalog from bytes serialised once, and send nothing to a caller that holds it
  ([`f0f3d47`](https://github.com/digitl-cloud/interloper/commit/f0f3d47d47f0e7c398abaee5eaff339db61887c8))

- **api**: Share one database session per read request and authorise it in one statement
  ([`f52b502`](https://github.com/digitl-cloud/interloper/commit/f52b5021c25c8b18cede4ae5c755c436ef6411e4))

- **app**: Load the components listing once per organisation
  ([`933eb89`](https://github.com/digitl-cloud/interloper/commit/933eb898cd580ef8056250935ddf2d3115d1de8b))

- **core**: Print the command list and each command's help without loading the platform
  ([`7ce6c10`](https://github.com/digitl-cloud/interloper/commit/7ce6c10cbae372ae4fabd96a07e2874fb30335b3))

- **db**: Load the components listing's relation targets and parents once
  ([`582f05c`](https://github.com/digitl-cloud/interloper/commit/582f05c18fb6c04974b26a45fca783c59c7ebf24))

### Refactoring

- **db**: Fold the migrations into the three that hold what the models cannot say
  ([`e62d6dc`](https://github.com/digitl-cloud/interloper/commit/e62d6dcc72b7552c1c45fa5592d33fd1e47b20e0))

- **db**: The serving commands never write the schema
  ([`c1d1da1`](https://github.com/digitl-cloud/interloper/commit/c1d1da190e43c90e7d4b182aab2ee5cfdaee49b6))

### Breaking Changes

- **db**: `--no-create-tables` is gone, and `interloper api`, `scheduler` and `app` no longer create
  or migrate the schema: run `interloper db init` first (a single container runs `interloper db init
  && interloper app`).


## v0.140.1 (2026-11-21)

### Chores

- Add a scale test that loads a production-shaped stack
  ([`37a1865`](https://github.com/digitl-cloud/interloper/commit/37a186522e31ee882141eeb55453cf9858c24be7))

### Performance Improvements

- **db**: Read an organisation's health without loading every component row
  ([`0ac4f5f`](https://github.com/digitl-cloud/interloper/commit/0ac4f5f3d5117484255e9ccff96eb70789a9d99d))

- **db**: Read coverage from a partitions table folded from executions
  ([`63e50ce`](https://github.com/digitl-cloud/interloper/commit/63e50ce5aafb24279cc8ac29382c15b6ea7a43fc))

- **db**: Read the coverage calendar from a count per asset and what did not succeed
  ([`d275f22`](https://github.com/digitl-cloud/interloper/commit/d275f22880dfffe60b10a4087df129c0830ca62b))

- **db**: Store on a run that it was retried, and index the runs reads
  ([`e7d1843`](https://github.com/digitl-cloud/interloper/commit/e7d184347de399def674486fbcee8d9db4a2cd8b))


## v0.140.0 (2026-11-21)

### Bug Fixes

- **assets**: Check an AdUp connection by reading its advertiser
  ([`0bfd675`](https://github.com/digitl-cloud/interloper/commit/0bfd6752547b8d21c0c25bc35ef533384d8248d5))

- **assets**: Check Search Ads 360 connections and repeat a search page Google failed to serve
  ([`0080d9f`](https://github.com/digitl-cloud/interloper/commit/0080d9f39bf09bcd2dcc864a0932fc2abf974385))

- **assets**: Fail an Impact export job on a refused poll
  ([`8181998`](https://github.com/digitl-cloud/interloper/commit/8181998370f77326ec7106f06e21c0f3b16eebc8))

- **assets**: Fail the Google Ads check with Google's reason, and on credentials that reach no
  customer
  ([`84ffa70`](https://github.com/digitl-cloud/interloper/commit/84ffa70f3ec5d5914770a8a9f1c0ed1f853b95d9))

- **assets**: Raise a Criteo answer that carries errors beside its data
  ([`2ec38c3`](https://github.com/digitl-cloud/interloper/commit/2ec38c3a5c26e88d1864498ac700e7546e042336))

- **assets**: Read Campaign Manager 360 and Display & Video 360 report files as text
  ([`0f71bcc`](https://github.com/digitl-cloud/interloper/commit/0f71bcc680fa7832e263fcd7bee4d383dbabe331))

- **assets**: Read Google Ads ads_stats per ad, day and device
  ([`b652b7d`](https://github.com/digitl-cloud/interloper/commit/b652b7ded1d9f2437b218c31114e62616362c95f))

- **assets**: Read Impact actions by the day they happened
  ([`c9c891e`](https://github.com/digitl-cloud/interloper/commit/c9c891e7de1cdadafdcc77ea6e5d8f5778935aca))

- **assets**: Read Pinterest Ads campaigns, ad groups and ads of every status
  ([`338827b`](https://github.com/digitl-cloud/interloper/commit/338827b89cb821fcb843043effef0750e4501d2e))

- **assets**: Report Pinterest's own reason when it refuses a connection check
  ([`d329123`](https://github.com/digitl-cloud/interloper/commit/d329123d097476ffb651e4b5bdcbe9a38a9de9b7))

- **assets**: Say Awin transactions and Impact actions change status later
  ([`ede97cc`](https://github.com/digitl-cloud/interloper/commit/ede97ccb20849e8a7cf94772c07b69620aa33705))

- **assets**: Send the Brandwatch key as apikey and check it
  ([`5c7f039`](https://github.com/digitl-cloud/interloper/commit/5c7f0390c73a2ee54a4c86749b54be51b63510cc))

- **assets**: Stop Search Ads 360 search paging on a repeated page token
  ([`ae42de4`](https://github.com/digitl-cloud/interloper/commit/ae42de440cb28cf5a71f78842c275941562a261a))

### Features

- **app**: Drop the timeline legend and name the status in a bar's tooltip
  ([`ea09ecb`](https://github.com/digitl-cloud/interloper/commit/ea09ecb22e373ec0f59f86c1c9a7c89e54b1c0dd))

- **app**: Group the sidebar in sections and merge the twin asset and run pages
  ([`3a4e959`](https://github.com/digitl-cloud/interloper/commit/3a4e9593963171c9fb03b10a27eacda6edaabb16))

- **app**: Open options menus from the vertical ellipsis
  ([`e1d4c03`](https://github.com/digitl-cloud/interloper/commit/e1d4c030358fb61214957f1f5aa2e5c603fa012a))

- **app**: Show statuses as badges again
  ([`ae7eaf7`](https://github.com/digitl-cloud/interloper/commit/ae7eaf75486eef73318eff22b4fc8f01b46a1865))

- **assets**: Offer Google Ads client accounts reached through a manager
  ([`27b9c8e`](https://github.com/digitl-cloud/interloper/commit/27b9c8eefff865794af4d86345d576e10a236e43))

- **core**: Add HttpRetryPolicy, a REST client's retry policy
  ([`b885186`](https://github.com/digitl-cloud/interloper/commit/b8851866d3776e530214e913fd3904f7bf47ff9a))

- **core**: Send each REST request once unless the client declares a retry policy
  ([`9ba29f6`](https://github.com/digitl-cloud/interloper/commit/9ba29f6f3ba446bb224f0c51036d08aa07d7cd74))

### Refactoring

- **assets**: Read Google Ads over its REST API through one client
  ([`820059d`](https://github.com/digitl-cloud/interloper/commit/820059d5e55cc29045de4dc3e2f34d162c0aa06e))

### Breaking Changes

- **assets**: Google Ads ads_stats loses segments_click_type, segments_keyword_ad_group_criterion,
  segments_keyword_info_match_type and segments_keyword_info_text, and its rows are no longer split
  by click type or keyword.

- **assets**: Interloper-assets has no google extra any more. It held only google-ads, which nothing
  needs now; drop google from ASSETS_EXTRAS and from interloper-assets[...] installs.


## v0.139.0 (2026-11-20)

### Bug Fixes

- **app**: Keep the run rail's card rings clear of its scroll clip
  ([`d5c9c37`](https://github.com/digitl-cloud/interloper/commit/d5c9c37c1ef7c68593fe6c958e0c6f1e5fc616e5))

- **app**: Sign out with a full page load, so no page runs without an organisation
  ([`9235cc1`](https://github.com/digitl-cloud/interloper/commit/9235cc107b896f5e14a4ddc00d81ef35dc506f2f))

- **assets**: Page the LinkedIn Ads account lookup by cursor
  ([`c52d734`](https://github.com/digitl-cloud/interloper/commit/c52d734b6719b1e4f5fc073bc97fe15d635eb043))

- **assets**: Read whole LinkedIn campaigns and campaign groups
  ([`22d736b`](https://github.com/digitl-cloud/interloper/commit/22d736bf7ce6bb18107cdef4285afc515b8dc5a6))

- **core**: Raise the provider's reason when it refuses an access token request
  ([`183c51b`](https://github.com/digitl-cloud/interloper/commit/183c51bd7d91fc127984c6318adaf1b9ed3995d0))

### Features

- **app**: Declutter the app around one quiet set of status marks
  ([`62bd1d6`](https://github.com/digitl-cloud/interloper/commit/62bd1d6b2c983c00fb599d771c3b3cdfc093c3da))

- **db**: Stamp the id of the run that last completed on its component
  ([`cc92d70`](https://github.com/digitl-cloud/interloper/commit/cc92d701308eaefa7271942e1d3c36af9e4638e4))

### Performance Improvements

- **agent**: Import a model provider's SDK only when building for it
  ([`ba53ca6`](https://github.com/digitl-cloud/interloper/commit/ba53ca6670287e4dce8ce0faf56baa249ef4c8fb))

- **db**: Bound the overview's memory by its response, not the org's history
  ([`c60b194`](https://github.com/digitl-cloud/interloper/commit/c60b194ac02b30d5546fd72eeb43ea1e9c9d2e73))

- **docker**: Cap glibc malloc arenas at two in the Python images
  ([`c58a577`](https://github.com/digitl-cloud/interloper/commit/c58a5773fbacf9bbd8314b2a6aec078b17d2b2bc))


## v0.138.0 (2026-11-19)

### Bug Fixes

- **api**: Bound fetch-field lookups like connection checks
  ([`b46373a`](https://github.com/digitl-cloud/interloper/commit/b46373ac277a8a13b9177c4f87671b161119f67b))

- **api**: Build invitation and promotion links from the public URL
  ([`b8a1fcc`](https://github.com/digitl-cloud/interloper/commit/b8a1fccf21af4d15994f414b08205aa9dd207451))

- **app**: Drawers no longer crop the rings of what scrolls in them
  ([`ab0dfd9`](https://github.com/digitl-cloud/interloper/commit/ab0dfd95efabc63a135a06469863fce742b20659))

- **app**: Give the wizard room and the stepper Nuxt UI's own look
  ([`bcc143c`](https://github.com/digitl-cloud/interloper/commit/bcc143cd7bb6b4a482c217febd55f7bd2e06ab13))

- **app**: Publish the interloper-app wheel with the web app built in
  ([`4aa04a3`](https://github.com/digitl-cloud/interloper/commit/4aa04a324f951586625fc077acc20a1c7c82da8c))

- **assets**: Ask Data Kiosk for a day Amazon has ready in Selling Partner products
  ([`207162e`](https://github.com/digitl-cloud/interloper/commit/207162ef5f7e4eb55d9e02dd1999f145f594f1f4))

- **assets**: Bound Amazon Ads report downloads with a read timeout
  ([`0347395`](https://github.com/digitl-cloud/interloper/commit/034739590f6d10486a23255024537b16da9b70de))

- **assets**: Decode Amazon Selling Partner reports by their compression and bound downloads
  ([`76e05d6`](https://github.com/digitl-cloud/interloper/commit/76e05d68a35962ef4b383972218e90e06c7e9895))

- **assets**: Fail Amazon Ads report jobs fast and stop logging their signed URL
  ([`069c4ad`](https://github.com/digitl-cloud/interloper/commit/069c4ad6bf5cf6744e9b884890197576b9200587))

- **assets**: Fail clearly on malformed The Trade Desk answers
  ([`8c2d55a`](https://github.com/digitl-cloud/interloper/commit/8c2d55ae82c6e46246f79c2cfe366e044d9be9c6))

- **assets**: Follow Graph's next links without the access token
  ([`7d37639`](https://github.com/digitl-cloud/interloper/commit/7d37639aa8e61d1e3afe35da5149d34145266779))

- **assets**: Import Bing Ads reporting through its package
  ([`eb57280`](https://github.com/digitl-cloud/interloper/commit/eb572805de5779718aaf0c4106f859f94a87296e))

- **assets**: Keep the signed URL out of a refused Selling Partner download's error
  ([`42331b9`](https://github.com/digitl-cloud/interloper/commit/42331b99d46186de3b489bf8b7381512ae62960b))

- **assets**: Keep The Trade Desk API key on The Trade Desk's hosts
  ([`5fdd5ba`](https://github.com/digitl-cloud/interloper/commit/5fdd5baedee52679bc8668e2edcd531bc53d4962))

- **assets**: Name LinkedIn organizations without decoration
  ([`7653b4e`](https://github.com/digitl-cloud/interloper/commit/7653b4e091fc8a3a1fd857ee62ab2ff1555556be))

- **assets**: Raise a Facebook Ads page too heavy at one row
  ([`eeacdb2`](https://github.com/digitl-cloud/interloper/commit/eeacdb27ef19909029d69a24047a6331b66d63ee))

- **assets**: Raise an Amazon Ads report poll refused for good at once
  ([`358356d`](https://github.com/digitl-cloud/interloper/commit/358356d6322dd3bd9e6efdc0144148f3941cae52))

- **assets**: Raise Graph's own reason, and show it in the Meta checks
  ([`1e21af2`](https://github.com/digitl-cloud/interloper/commit/1e21af29a342e3519d64ca205ff1f190222c2599))

- **assets**: Raise LinkedIn's own reason, and show it in the LinkedIn checks
  ([`98d157f`](https://github.com/digitl-cloud/interloper/commit/98d157fc43cc6b96f3a3cfb61aeeb2136ae29139))

- **assets**: Read every Data Kiosk record and page, scoped to the source's marketplace
  ([`be7f306`](https://github.com/digitl-cloud/interloper/commit/be7f306cfa9eb353cfe3e842155a4eef4435c40c))

- **assets**: Read every Facebook Ads account through the Graph engine
  ([`e4b49cb`](https://github.com/digitl-cloud/interloper/commit/e4b49cbf3131807084eaa32b04b5fbb1d4d85614))

- **assets**: Read every page of The Trade Desk's REST queries
  ([`1293189`](https://github.com/digitl-cloud/interloper/commit/12931892a1461f79756bf952639cf77fba16173e))

- **assets**: Read Google's service-account APIs over plain HTTP
  ([`d5d7563`](https://github.com/digitl-cloud/interloper/commit/d5d756368c92fa518b83706211e3e9ac443f89d8))

- **assets**: Read one day of Graph insights as one response
  ([`095cea0`](https://github.com/digitl-cloud/interloper/commit/095cea008ca8b2ccaebc0647f57542189a384be7))

- **assets**: Read the whole LinkedIn ad account
  ([`6e9663b`](https://github.com/digitl-cloud/interloper/commit/6e9663b87e51eed24ab7034f5fa9df426db0f4d5))

- **assets**: Send Facebook Ads reports' action_breakdowns by action type
  ([`766c4cb`](https://github.com/digitl-cloud/interloper/commit/766c4cbbe229046f21841c4d7b65e9b0919a849d))

- **assets**: Send the Facebook Ads account lookup's token as its bearer
  ([`8c01619`](https://github.com/digitl-cloud/interloper/commit/8c01619bd97a496ad95be2b2ee376cdb075d1bf6))

- **assets**: Show Login with Amazon's reason when the Selling Partner check is refused
  ([`6b4f432`](https://github.com/digitl-cloud/interloper/commit/6b4f432970942b06d04bc3cc43219400f18db495))

- **assets**: Stop Amazon Ads list paging on a repeated token
  ([`88e98a0`](https://github.com/digitl-cloud/interloper/commit/88e98a0651b27e337bb065063b643c74c4f03894))

- **assets**: Wait out Graph rate limits in one shared Graph engine
  ([`8fe8056`](https://github.com/digitl-cloud/interloper/commit/8fe8056db9bf234be4b9ff66d741eb6adc9527b4))

- **core**: Raise when an offset-paged endpoint repeats a page
  ([`c71d83b`](https://github.com/digitl-cloud/interloper/commit/c71d83bb35abb722d70594eb0d3567c407e8f307))

- **core**: Stop paging on a repeated cursor and resend cookies to later pages
  ([`4160dd9`](https://github.com/digitl-cloud/interloper/commit/4160dd9a2d096041155cf43288aad4410b7f9df3))

- **sql**: Declare packaging, which ibis imports without requiring it
  ([`7678056`](https://github.com/digitl-cloud/interloper/commit/7678056c8daf67773e07419af3e18473489d6d29))

### Build System

- Build extension UIs into their packages, images and wheels
  ([`11d4dad`](https://github.com/digitl-cloud/interloper/commit/11d4dad2e9b4330fea1a0da3f155ac73aa1562fd))

- Stop exporting the repo-root .env to every make recipe
  ([`18a7497`](https://github.com/digitl-cloud/interloper/commit/18a74979d06bf37f8fa536271f314106ae064b6b))

### Chores

- **api**: Drop the unused google-auth dependency
  ([`8662853`](https://github.com/digitl-cloud/interloper/commit/866285345de960df7303e621655572754a47fa6e))

### Features

- **api**: Ask before linking a new sign-in method, and let people remove them
  ([`e8a69bf`](https://github.com/digitl-cloud/interloper/commit/e8a69bf5ef3dc113dd316ea4745eff11d59e175e))

- **api**: Sign in with Microsoft work and school accounts
  ([`827e177`](https://github.com/digitl-cloud/interloper/commit/827e1772afdc6483b1bd4dc986a1c0b5934bff43))

- **app**: Add the @interloper/ui SDK for building extension UIs
  ([`d4c947e`](https://github.com/digitl-cloud/interloper/commit/d4c947e4d7fc0ca9bbce56e11b3df1d55b166130))

- **app**: Build extension UIs with interloper extension add ui and build
  ([`488cbcd`](https://github.com/digitl-cloud/interloper/commit/488cbcd169b621ab18a6887da604f7f0bbf160a7))

- **app**: Create and grow extensions with interloper extension init and add
  ([`ce69982`](https://github.com/digitl-cloud/interloper/commit/ce699823ef1663d44813828986e3a65267a6bb4f))

- **app**: Publish the @interloper/ui SDK on npm
  ([`d396384`](https://github.com/digitl-cloud/interloper/commit/d396384fd7f2317b1e71993fe70c0904a334d231))

- **app**: Toolbars, filters and panes work at phone width
  ([`d6c2f70`](https://github.com/digitl-cloud/interloper/commit/d6c2f7060bc5ed9c3b87c6ae902d11e7f613d89f))

- **assets**: Replace the Adservice source with Adtraction
  ([`5edc0d1`](https://github.com/digitl-cloud/interloper/commit/5edc0d1c3ded84d9569f6ea336caf94431bbc4ca))

- **core**: Spell %, $, € and £ as words in normalized column names
  ([`e03e5ba`](https://github.com/digitl-cloud/interloper/commit/e03e5ba9bcd7f77c3a17397be32eb99e047e81a5))

### Refactoring

- **api**: Drop the authorization server's old /api/auth/oauth paths
  ([`11dfc9c`](https://github.com/digitl-cloud/interloper/commit/11dfc9c841ac817d5afa55f75e7328da4e0014bc))

- **assets**: Drop the LinkedIn Organic normalizer subclass
  ([`f62eade`](https://github.com/digitl-cloud/interloper/commit/f62eade9f014b33fd7a3a25fa90421db0059fd87))

- **assets**: Give normalizers their own module
  ([`00ed346`](https://github.com/digitl-cloud/interloper/commit/00ed3462b77815a6bec7b8ce94ee20e714697465))

- **assets**: Read Adservice through one API engine
  ([`334d50e`](https://github.com/digitl-cloud/interloper/commit/334d50ea0f75c32e2fc322105305d0b7b5081c3c))

- **assets**: Read AdUp through one API engine
  ([`4aad8bc`](https://github.com/digitl-cloud/interloper/commit/4aad8bcfe905a5f4c3995bf2e91ea7e18f9e7f49))

- **assets**: Read Amazon Ads through one API engine
  ([`7a2f2ab`](https://github.com/digitl-cloud/interloper/commit/7a2f2abaf1b4b93f599f231b5c686fd1adf7f9d4))

- **assets**: Read Amazon Selling Partner through one API engine
  ([`b5ff3ed`](https://github.com/digitl-cloud/interloper/commit/b5ff3ed016db5b39d0268c0ea83f3650ee341ba8))

- **assets**: Read Awin through one API engine
  ([`35ed8c0`](https://github.com/digitl-cloud/interloper/commit/35ed8c0f7cfb0208bea277bd7d7f3b0509cd107a))

- **assets**: Read Bing Ads through one API engine
  ([`4253afe`](https://github.com/digitl-cloud/interloper/commit/4253afead06d03e71a475d2e82b444c2f4c13dd8))

- **assets**: Read Brandwatch through one API engine
  ([`ef2b0ed`](https://github.com/digitl-cloud/interloper/commit/ef2b0ed9bd49d5aabf1a3a1ce87fa5a88bf20ed5))

- **assets**: Read Campaign Manager 360 through one API engine
  ([`ca2360a`](https://github.com/digitl-cloud/interloper/commit/ca2360a757adf752dfa9bd3ad09ca4c7bdae9b63))

- **assets**: Read Criteo through one API engine
  ([`a4e2027`](https://github.com/digitl-cloud/interloper/commit/a4e2027fd7aba014ee6c9767047129906c8398bf))

- **assets**: Read Display & Video 360 through one API engine
  ([`58e0429`](https://github.com/digitl-cloud/interloper/commit/58e0429e21f94322538feb0da0f62673f93c4533))

- **assets**: Read Facebook Ads through one API engine
  ([`2e8d63a`](https://github.com/digitl-cloud/interloper/commit/2e8d63a02ce1726a056bca8e167558568d8cc7fb))

- **assets**: Read Facebook Insights through one API engine
  ([`12bc1ff`](https://github.com/digitl-cloud/interloper/commit/12bc1ff432c6e42844bd92678370ed33b8b11557))

- **assets**: Read Google Ads through one API engine
  ([`ca5a3c6`](https://github.com/digitl-cloud/interloper/commit/ca5a3c6cee0319495662d3d14f1364e22567f6a9))

- **assets**: Read Impact through one API engine
  ([`d151299`](https://github.com/digitl-cloud/interloper/commit/d15129936c11106fa690ce8e03d393cfe12fea2c))

- **assets**: Read Instagram Insights through one API engine
  ([`83bfe2f`](https://github.com/digitl-cloud/interloper/commit/83bfe2f16c2adef6825e11581b0cfa068a313c1c))

- **assets**: Read LinkedIn Ads and LinkedIn Organic through one LinkedIn engine
  ([`083ff55`](https://github.com/digitl-cloud/interloper/commit/083ff5548d5463f543be8f6f83a18ab6ea46f82c))

- **assets**: Read LinkedIn Ads through one API engine
  ([`ac5d39a`](https://github.com/digitl-cloud/interloper/commit/ac5d39a89e94bfb618e40b2303d708443475bb01))

- **assets**: Read LinkedIn Organic through one API engine
  ([`c18b549`](https://github.com/digitl-cloud/interloper/commit/c18b549308456fd08a1a0b715270038c6a3526fc))

- **assets**: Read Pinterest Ads through one API engine
  ([`9d03cd7`](https://github.com/digitl-cloud/interloper/commit/9d03cd788b4e0709ff4c2b72447c7ce1c6ceb419))

- **assets**: Read Search Ads 360 through one API engine
  ([`4c729a4`](https://github.com/digitl-cloud/interloper/commit/4c729a4ffdda9353c0404f6462521b9a5fd36de1))

- **assets**: Read Search Console through one API engine
  ([`bebc12e`](https://github.com/digitl-cloud/interloper/commit/bebc12ee8d523443b408a9064fcb43ffab3dfbdc))

- **assets**: Read Snapchat Ads through one API engine
  ([`c640650`](https://github.com/digitl-cloud/interloper/commit/c640650b00e9a31ec0baf99646c4274d33b8ce9f))

- **assets**: Read Teads through one API engine
  ([`3253576`](https://github.com/digitl-cloud/interloper/commit/3253576eed60d19b88c5eb48340e456708d6f899))

- **assets**: Read The Trade Desk through one API engine
  ([`1dc747b`](https://github.com/digitl-cloud/interloper/commit/1dc747be46283807bbfd4422c9ae676ad67958b9))

- **assets**: Read TikTok Ads through one API engine
  ([`d2ea0cb`](https://github.com/digitl-cloud/interloper/commit/d2ea0cb5438dca1df0562d5069fd1e2c6cae3aee))

- **assets**: Read Usercentrics through one API engine
  ([`26cb817`](https://github.com/digitl-cloud/interloper/commit/26cb817ad71e636960e56e00ea50a4c617aab0cd))


## v0.137.0 (2026-11-16)

### Features

- **app**: Load extension UIs against the app's own modules
  ([`6076c4b`](https://github.com/digitl-cloud/interloper/commit/6076c4bb962596b620b34029b9f5b693aaf00150))

### Refactoring

- **db**: Drop profiles.google_id
  ([`2ce9fb6`](https://github.com/digitl-cloud/interloper/commit/2ce9fb69f50e1d7909e22de40c95299e3a57b75a))


## v0.136.0 (2026-11-16)

### Features

- **api**: Serve extension UI bundles
  ([`b92359f`](https://github.com/digitl-cloud/interloper/commit/b92359fea486bb596f0b3f4c9a28e1e9b41d4049))

### Refactoring

- Sign in through providers, with an identities table
  ([`3fd2fcc`](https://github.com/digitl-cloud/interloper/commit/3fd2fcc29db71139217b48d234e64307e76e6e0b))

- **api**: Group the access routes under /api/auth and /api/oauth
  ([`74b1da2`](https://github.com/digitl-cloud/interloper/commit/74b1da2f1bbc2ba933c765d552edc78ba0f4e54f))

- **db**: Keep OAuth refresh tokens in the tokens table
  ([`58b57b6`](https://github.com/digitl-cloud/interloper/commit/58b57b66446163d4d0c7cb83a32325637e092087))


## v0.135.0 (2026-11-13)

### Bug Fixes

- **app**: Show a run's error above its header card
  ([`7380b04`](https://github.com/digitl-cloud/interloper/commit/7380b042708ff2f94a4ab4a531a1904866ea9ee3))

- **docs**: Bind the docs screenshot components by their current relations
  ([`08abb9c`](https://github.com/digitl-cloud/interloper/commit/08abb9c77bfd6b48de31a79958aab05ddc25b97e))

### Refactoring

- **db**: Connect through psycopg 3 and name the driver in the DSN
  ([`cad0887`](https://github.com/digitl-cloud/interloper/commit/cad08879a74a490994244b2af1dca6ed2e12ac34))


## v0.134.0 (2026-11-13)

### Bug Fixes

- **assets**: Snapshot-partition reports of lifetime totals
  ([`f07c688`](https://github.com/digitl-cloud/interloper/commit/f07c68858e2c25ffbcf8fd990e7e37c25d706e90))

- **core**: Collect relations from lazily evaluated class annotations
  ([`7aa376d`](https://github.com/digitl-cloud/interloper/commit/7aa376d86d9cf69eeaaa66a968e11c39c9c0c251))

- **db**: Hold SQLAlchemy below 2.1
  ([`ee8da3a`](https://github.com/digitl-cloud/interloper/commit/ee8da3a330e9c6d6995281c8df7edb6b217f9c0e))

- **db**: Reserve a quota slot against the row the upsert writes
  ([`1741867`](https://github.com/digitl-cloud/interloper/commit/17418670442ba25f2e4053b49f66091ea0089911))

### Build System

- Move the images to Python 3.14
  ([`cabfb04`](https://github.com/digitl-cloud/interloper/commit/cabfb0458a73e1eab80766edb17f78276bd61c8e))

- Stamp the chart version past semantic-release 10.7.0
  ([`d3405d2`](https://github.com/digitl-cloud/interloper/commit/d3405d2738392968cd3ec65b79a11747b4a0b124))

### Continuous Integration

- Package the chart at the release tag's version
  ([`4e3bef7`](https://github.com/digitl-cloud/interloper/commit/4e3bef73d4e19ac5c3c5478565faa6244a28ee14))

### Features

- **api**: Mount extension routes and list the installed extensions
  ([`e313237`](https://github.com/digitl-cloud/interloper/commit/e3132377866541eb332773b4ce0576dd6dbc335f))


## v0.133.0 (2026-11-13)

### Bug Fixes

- **api**: Close an open realtime socket once its caller loses access
  ([`6e857aa`](https://github.com/digitl-cloud/interloper/commit/6e857aa03b045597a900fd2c583431787a10f34c))

- **assets**: Facebook star schema clicks are link clicks
  ([`a9719c1`](https://github.com/digitl-cloud/interloper/commit/a9719c1936eae9e045fe52d52d00fc9bcc5605fe))

- **chart**: Route /mcp and the protected-resource metadata in the Ingress
  ([`d72ca4d`](https://github.com/digitl-cloud/interloper/commit/d72ca4d1bce2851d5ecace07d8d12c47e4470740))

- **core**: Read a relation's fallback through its attribute
  ([`472e56b`](https://github.com/digitl-cloud/interloper/commit/472e56bc241775b5a71fe5f67080e080327beac1))

- **core**: Read an asset class off a source as its own type
  ([`23ba3d6`](https://github.com/digitl-cloud/interloper/commit/23ba3d6b1b356457cb0f2ff1488f94ccb87917d6))

- **core**: Refuse unknown fields in model_validate too
  ([`d54f0bc`](https://github.com/digitl-cloud/interloper/commit/d54f0bcf98f8ed471e459bc0e26b6b795bc6d807))

- **core**: Store a component setting as its declared type
  ([`bcf231b`](https://github.com/digitl-cloud/interloper/commit/bcf231b2131a79e294a9fb1d0f01f7ca56d11327))

- **db**: Hold the provisioning lock outside a transaction
  ([`d18e406`](https://github.com/digitl-cloud/interloper/commit/d18e4067cf2d398a533c9d948143b6dff11f25c0))

- **db**: Keep the migration session settings out of the pool
  ([`ac76415`](https://github.com/digitl-cloud/interloper/commit/ac7641526aef023a27290c7874faa478ba7e05ce))

- **db**: Migrate the engine provision is given
  ([`94a0cfd`](https://github.com/digitl-cloud/interloper/commit/94a0cfd08f62ac1be4bed2423e6b72aee8618adb))

### Chores

- Report unused type ignores and scope the attribute-override exemption
  ([`8244f8d`](https://github.com/digitl-cloud/interloper/commit/8244f8dcf6756c890b89f94fda1dddb596c26f7a))

- Require Python 3.11
  ([`3a50d6f`](https://github.com/digitl-cloud/interloper/commit/3a50d6f2c544bf201e6138e87edbd9e3bf5013ce))

- **api**: Silence the RetryPromptPart deprecation on every Python
  ([`62f6066`](https://github.com/digitl-cloud/interloper/commit/62f6066deffcd256f578af56a95982471c19e1ee))

- **deps**: Upgrade every Python, frontend and tooling dependency
  ([`d1a82f9`](https://github.com/digitl-cloud/interloper/commit/d1a82f946e88d4c28ee2320891ffb35257758a0d))

### Continuous Integration

- Run semantic-release through its action again
  ([`1ee332d`](https://github.com/digitl-cloud/interloper/commit/1ee332dee47a61c215393d4b6dfac58919b31864))

### Features

- Packages register through an extension manifest
  ([`2730a43`](https://github.com/digitl-cloud/interloper/commit/2730a432eff848e94f6bc3f0ba8b69c385218941))

- **agent**: The agent is opt-in and names its model
  ([`61301ef`](https://github.com/digitl-cloud/interloper/commit/61301ef7daf649444284d751a958cc1ddc56500e))

- **api**: Accept OAuth clients identified by a client ID metadata document
  ([`b9639af`](https://github.com/digitl-cloud/interloper/commit/b9639af2cd505aacbdd83f8c91e3666c3de63165))

- **api**: Rotate an operator OAuth client's secret
  ([`f180f28`](https://github.com/digitl-cloud/interloper/commit/f180f28cc96a7e09d605117f0ab926b9a434337c))

- **app**: Consolidate the UI onto one design system
  ([`27d30b1`](https://github.com/digitl-cloud/interloper/commit/27d30b1ec22b7cbb80604c6e91990f9bc95b9434))

- **assets**: Facebook star schema publishes campaign and ad set budgets
  ([`3925a28`](https://github.com/digitl-cloud/interloper/commit/3925a282a326c127492396e0913ad98b3fb8b418))

- **core**: Let an empty il.Relation() take its target from its annotation
  ([`c067508`](https://github.com/digitl-cloud/interloper/commit/c067508c332b89c41ab4df9c05ff1267507e9ff1))

- **scheduler**: Delete OAuth clients nobody uses
  ([`ade3bec`](https://github.com/digitl-cloud/interloper/commit/ade3bec359bf31ac2e397479c7ed7125c399779f))

- **scheduler**: Purge credentials that ended past a retention window
  ([`7ffd90e`](https://github.com/digitl-cloud/interloper/commit/7ffd90e93cc424f58f0e8f778ce754781a00dbd8))

### Refactoring

- Each package declares its own settings sections
  ([`6de0543`](https://github.com/digitl-cloud/interloper/commit/6de0543f95371f7ca9abaefc88d7cf98e93ff9b7))

- Let the narrowing the code already does reach the type checker
  ([`97b6b09`](https://github.com/digitl-cloud/interloper/commit/97b6b09a514300745e62e62258e5a74c6fbdc0c1))

- **api**: Read partition row counts off an Asset, not a duck type
  ([`fb976de`](https://github.com/digitl-cloud/interloper/commit/fb976decf2463ad8abb7e1b235d408050c52339e))

- **api**: Require the email logo URL and freeze the email
  ([`ef606bb`](https://github.com/digitl-cloud/interloper/commit/ef606bb7d06202ff5447185150ed0010592bc701))

- **api**: Require the store, catalog and settings the app runs on
  ([`13fa867`](https://github.com/digitl-cloud/interloper/commit/13fa867a43c2a822171a96a17d2cab0661cab9ef))

- **core**: A many-valued relation takes a list
  ([`afc4c3a`](https://github.com/digitl-cloud/interloper/commit/afc4c3a726d7c2b7f7625c8448d71dedecb2b943))

- **core**: Freeze Partition and type each window's partitions
  ([`54cddd4`](https://github.com/digitl-cloud/interloper/commit/54cddd4ec1ea09fdb882f189ef6e320b3372331c))

- **db**: Address JSON paths through col()
  ([`9e097a5`](https://github.com/digitl-cloud/interloper/commit/9e097a51b4e48b69c658332fc9995f8bce38b127))

- **db**: Read a model's table through one typed helper
  ([`048aa7c`](https://github.com/digitl-cloud/interloper/commit/048aa7ca14b92fa4c3962a0ceff458f471623939))

- **db**: Run every statement through session.exec
  ([`8fed61c`](https://github.com/digitl-cloud/interloper/commit/8fed61ce09e1a07012f949e66149246600f6128d))

### Testing

- Type the fakes as what they stand in for
  ([`aa7d65e`](https://github.com/digitl-cloud/interloper/commit/aa7d65e28b9254ea91c92dc503ff3c5d0208b7b5))

- **k8s**: Cover a Job the API server returns without a uid
  ([`ba97f20`](https://github.com/digitl-cloud/interloper/commit/ba97f20a8c5a32927fd73a89eb363b2616affd22))


## v0.132.0 (2026-11-12)

### Bug Fixes

- **api**: Option lookups show a provider's curated error message
  ([`3ea8ac3`](https://github.com/digitl-cloud/interloper/commit/3ea8ac3d83433aef3c81edac841833f2915a827a))

- **assets**: Asset descriptions no longer carry a Raises section
  ([`56cb3d1`](https://github.com/digitl-cloud/interloper/commit/56cb3d17f83f52b7bb1d4593d108fb4009116240))

- **assets**: The TikTok Ads connection check shows TikTok's own error
  ([`b02dccc`](https://github.com/digitl-cloud/interloper/commit/b02dcccdcf49a5339e813c44b2dcf4a1daa3670f))

- **core**: Component settings live on Component, so a schema column can take any name
  ([`5119242`](https://github.com/digitl-cloud/interloper/commit/5119242546cdd2e58a6d170c72a18f8f0b006354))

### Refactoring

- Derive the MCP address from the app's public URL
  ([`41fcdd6`](https://github.com/digitl-cloud/interloper/commit/41fcdd6b3d1c2bc1f83bb38e753713d064b09f25))

- Every settings section is a block
  ([`9d432ea`](https://github.com/digitl-cloud/interloper/commit/9d432eaeb077932ae73675a02260508785f320ac))

- Only the API reads the auth settings
  ([`b1baa87`](https://github.com/digitl-cloud/interloper/commit/b1baa87d1c31056cc93d8b1a1abaf544fa32fcbf))

- Only the scheduler reads the reaper settings
  ([`e2667cd`](https://github.com/digitl-cloud/interloper/commit/e2667cd8ec6f32dc08c495769fa810c80efa8865))

### Breaking Changes

- Interloper.yaml writes the catalog as a block: `catalog: [pkg.sources.Shop]` becomes `catalog:
  {include: [pkg.sources.Shop]}`, and
  INTERLOPER_CATALOG='["pkg.sources.Shop","pkg.sources.Finance"]' becomes
  INTERLOPER_CATALOG_INCLUDE=pkg.sources.Shop,pkg.sources.Finance. A `secrets: {encryption_key:
  ...}` block becomes `encryption: {key: ...}`. The old shapes fail validation at startup.
  INTERLOPER_ENCRYPTION_KEY is unchanged, so a deployment that sets the key from its environment
  changes nothing, and the chart's values keep their shape. In code, AppSettings.catalog is a
  CatalogSettings (read .include), AppSettings.secrets.encryption_key is AppSettings.encryption.key,
  and SecretsSettings is EncryptionSettings.


## v0.131.0 (2026-11-12)

### Bug Fixes

- **assets**: Criteo reports no longer look up the marketplace advertiser
  ([`65b3860`](https://github.com/digitl-cloud/interloper/commit/65b38603538a4115450938c6064382bf26c78d44))

- **db**: A manual retry executes what its stack's first attempt did
  ([`897d604`](https://github.com/digitl-cloud/interloper/commit/897d6049056cea5a4c6c9c774b89c52ab53507bd))

### Refactoring

- Packages no longer carry extras that install an extension
  ([`b32be24`](https://github.com/digitl-cloud/interloper/commit/b32be24ef90b31f52657ae1346a71f1079b755a9))

- Platform packages no longer depend on extensions
  ([`2e6366c`](https://github.com/digitl-cloud/interloper/commit/2e6366ca2c7423b0ec7292f88e4be1bdaafeb85e))

### Breaking Changes

- Install an extension by name next to the package it extends. `pip install
  "interloper-core[duckdb]"` becomes `pip install interloper-core interloper-duckdb`,
  `interloper-core[sql]` becomes `"interloper-sql[postgres]"`, and `interloper-scheduler[k8s]`
  becomes `interloper-scheduler interloper-k8s`. The image build args CORE_EXTRAS and
  SCHEDULER_EXTRAS are replaced by COMPONENT_PACKAGES, which takes full package names.


## v0.130.2 (2026-11-11)

### Bug Fixes

- **assets**: Facebook entity snapshots read live objects only
  ([`b5d3576`](https://github.com/digitl-cloud/interloper/commit/b5d3576854def7ddd9d593f7993e024ff36eccd3))


## v0.130.1 (2026-11-10)

### Bug Fixes

- **assets**: Facebook entity snapshots no longer request deleted objects
  ([`2c856b1`](https://github.com/digitl-cloud/interloper/commit/2c856b12c2c357f43a64592f9edf3501e31e75d9))

### Chores

- Disable otel in main interloper.yaml
  ([`e931fd8`](https://github.com/digitl-cloud/interloper/commit/e931fd8ceb6f22ff1a8742821a0b62ab40b0ecf3))

### Refactoring

- Group the workspace into platform and extensions
  ([`287f8df`](https://github.com/digitl-cloud/interloper/commit/287f8df1ec869f5792fcbe2d8b26158667f36ec1))


## v0.130.0 (2026-11-10)

### Bug Fixes

- **assets**: An entity snapshot fails when its own partner or profile is missing
  ([`a527c51`](https://github.com/digitl-cloud/interloper/commit/a527c51b17da9d8bdc6203f72464406c17c0103b))

- **assets**: Criteo reports in each advertiser's own currency and time zone
  ([`9aa528a`](https://github.com/digitl-cloud/interloper/commit/9aa528a96316b884065db8b3128f2fed114e7946))

- **assets**: Facebook entity snapshots include archived and deleted objects
  ([`7464186`](https://github.com/digitl-cloud/interloper/commit/746418625d67835adca7d4c9dce125e0e207af9b))

- **assets**: Snapchat campaigns and ad squads keep their daily budget
  ([`18a3ee8`](https://github.com/digitl-cloud/interloper/commit/18a3ee88c433026b6a828ba5d5331fc0072c7519))

- **assets**: Star schema descriptions say where each attribute comes from
  ([`ba6f71d`](https://github.com/digitl-cloud/interloper/commit/ba6f71d45572162a080de62ece64c5e1dc5ae70a))

- **assets**: TikTok entity snapshots include deleted objects
  ([`da2d71f`](https://github.com/digitl-cloud/interloper/commit/da2d71fd327f4292fa700d678c77228be46dc3ac))

- **core**: An empty output still creates its table and clears its partitions
  ([`13ee88a`](https://github.com/digitl-cloud/interloper/commit/13ee88af4cbc85c366283dd4b286d866828b841c))

- **core**: REST clients retry throttling and transient failures, and time out
  ([`df24d62`](https://github.com/digitl-cloud/interloper/commit/df24d622c1c2768291ef580e078e570b5a1285c3))

- **duckdb,snowflake**: Instants are stored with their zone
  ([`138d64c`](https://github.com/digitl-cloud/interloper/commit/138d64ccb1fd52fb3de711f10bd8ee8032c0e366))

### Features

- **assets**: Criteo entity snapshots and the star schema's entity tiers
  ([`a9b8776`](https://github.com/digitl-cloud/interloper/commit/a9b87760e0b001f4f5c7cfea8a27b001dbf56ed8))


## v0.129.0 (2026-11-09)

### Features

- **assets**: The Bing Ads campaign dimension publishes its schedule
  ([`2723012`](https://github.com/digitl-cloud/interloper/commit/2723012e6bd760db32566aedf3c8b48be13723fb))


## v0.128.1 (2026-11-09)

### Bug Fixes

- **assets**: Bing campaign snapshots keep their scheduled days
  ([`1a5fd21`](https://github.com/digitl-cloud/interloper/commit/1a5fd2130727cea9d0f873836c4786de53228e7d))

- **assets**: Bing report days are each campaign's own, not Berlin's
  ([`2267448`](https://github.com/digitl-cloud/interloper/commit/2267448dca1731d3942927999028e56288c17ffa))

### Chores

- Tracked files no longer name internal tracker tickets
  ([`39b8915`](https://github.com/digitl-cloud/interloper/commit/39b891587d90498e94c62b911eb1e803b4646fc1))

### Testing

- Fixtures use a neutral organisation name
  ([`0770179`](https://github.com/digitl-cloud/interloper/commit/07701795d811a0588ed7eb5399d0cb008c0acfca))


## v0.128.0 (2026-11-06)

### Bug Fixes

- A fetched option's label is the vendor's name, without the id repeated
  ([`b9eaad9`](https://github.com/digitl-cloud/interloper/commit/b9eaad9dfe7e86a97123870b6f0351b40713006f))

### Features

- Super-admins manage operator OAuth clients from the admin portal
  ([`d08193b`](https://github.com/digitl-cloud/interloper/commit/d08193be78d2e5ecc8cdd1f2ba67486792dd81dd))

- **app**: A generated form's date field picks from Nuxt UI's calendar
  ([`2ba733e`](https://github.com/digitl-cloud/interloper/commit/2ba733e1d413a656c672a56d2ffd547ee7efacb0))

- **app**: The coverage source list counts partitions as badges, and day tooltips list only the
  states they have
  ([`71f9e62`](https://github.com/digitl-cloud/interloper/commit/71f9e6267aa62c10121add31923331c6eb274bc1))

### Testing

- **aws**: The AWS tests no longer shadow the Google Cloud connection tests
  ([`b603abc`](https://github.com/digitl-cloud/interloper/commit/b603abce70b21958d7cf9e35ad5b1b11590611ed))


## v0.127.0 (2026-11-06)

### Features

- **app**: A coverage day's tooltip breaks its partitions down by state
  ([`af11b32`](https://github.com/digitl-cloud/interloper/commit/af11b3299ca585d85406f3072f17651ed9c14ed8))

- **assets**: Bing Ads accounts, campaigns, ad groups and ads entities
  ([`de456c7`](https://github.com/digitl-cloud/interloper/commit/de456c750a89e629ba6cbb0a6661891d2bb9f006))

- **assets**: Bing Ads star schema dimensions take each entity's snapshot first
  ([`8323157`](https://github.com/digitl-cloud/interloper/commit/8323157ea3fce1f1468e3f50f736e15e4fc31f4a))

- **assets**: The Trade Desk collects its entities through GraphQL and publishes its star schema
  ([`56d4795`](https://github.com/digitl-cloud/interloper/commit/56d4795a838669803fb290732dde51e496a45752))

### Refactoring

- Coverage reads each asset's partitions once, and a partition is successful, failed, missing or
  missed
  ([`8a0cc5d`](https://github.com/digitl-cloud/interloper/commit/8a0cc5df427dda1a36a97fc29e9f8ef4e9d82156))

### Breaking Changes

- `GET /organisations/{id}/overview/coverage` sources carry `successful`, `failed`, `missing` and
  `missed` arrays instead of `expected`, `covered`, `failed` and `missed`. The `asset_coverage`
  tool's rows carry `successful`, `failed`, `missing`, `missed`, `unsuccessful` (failed and missing
  ranges) and `unsuccessful_ranges_total` instead of `covered`, `never_run`, `missing` and
  `missing_ranges_total`, and its rollup `all_successful`/`partly_successful`/`none_successful`. The
  `interloper_db.store.insights` exports are renamed as above, and `PartitionSpan` is gone. A dated
  asset's partitions before its history start no longer count as successful in a job's per-key
  coverage.


## v0.126.0 (2026-11-05)

### Features

- **app**: Coverage shades covered days with missed snapshots and shows cell tooltips instantly
  ([`63c12e7`](https://github.com/digitl-cloud/interloper/commit/63c12e745185986e222876319d94e5e1c00c8be2))


## v0.125.0 (2026-11-05)

### Features

- **core**: A source's history start says which partitions are owed
  ([`5080e3c`](https://github.com/digitl-cloud/interloper/commit/5080e3c338aefa3c5a811fe0ca56ea8b89055f77))

### Refactoring

- **core**: A run holds its operations' records, and a child executes its one operation without a
  walk
  ([`20960a9`](https://github.com/digitl-cloud/interloper/commit/20960a95c9c30702ec7c3da88a70c48fffe28c63))

### Breaking Changes

- **core**: `interloper.runner.RunState` is gone; a custom `Run` reads `self.executions`,
  `self.dag`, `self.window`, `self.metadata` and `self.run_id` and calls the verbs on itself.
  `RunState.operation_event_id` is `Run.operation_event_id`. The run's own `Run.start()` and
  `Run.finish(error)` are private steps of `Run.walk()`. `EventRecorder(component_id=)`,
  `init_telemetry(operation=)` and `OtelMetricsHandler.DESTINATION_EVENT_TYPES` are removed. A child
  executes in process whatever runner it is configured with.

- **core**: `TimePartitionConfig` takes no `start`, and the partitioning in definition JSON carries
  none; `TimePartitionWindow.lookback` takes no `start` and always returns a window. A source or
  asset's history start is its `start` setting.


## v0.124.0 (2026-11-03)

### Bug Fixes

- **api**: A chat turn is saved even when the client leaves, and the app sends only its last message
  ([`f8c8b80`](https://github.com/digitl-cloud/interloper/commit/f8c8b8046778447b6399790405dcaaf1edcdd390))

- **assets**: The Facebook engine waits only for a lockout Meta announces
  ([`59b90e7`](https://github.com/digitl-cloud/interloper/commit/59b90e7ed47951a50ee5d2854f2d0c8281fbdbba))

### Features

- **agent**: A client attaches its thread as context, framed as quoted data
  ([`67641b3`](https://github.com/digitl-cloud/interloper/commit/67641b33c37cb11511be277ea5ba1375a955a6f9))

- **agent**: A conversation an OAuth client starts is the client's, hidden from the app and deleted
  when the grant ends
  ([`1c86a6b`](https://github.com/digitl-cloud/interloper/commit/1c86a6b473dcba13b92e8994a081dafb752da864))

- **agent**: Clients list the agent's tools with their titles
  ([`d7d5cd4`](https://github.com/digitl-cloud/interloper/commit/d7d5cd47d415b58db67cf4dcf12caaafc593f535))

- **agent**: Viewers can chat; the toolkit still refuses their writes
  ([`96d1716`](https://github.com/digitl-cloud/interloper/commit/96d17163b9d7b6d240bbc800685c1473fa14985b))

- **core**: An entity is dated by the period it was observed in
  ([`d6e057a`](https://github.com/digitl-cloud/interloper/commit/d6e057acfa148be12b6ec581d582d28837a9fd15))

### Refactoring

- **agent**: The cards are deferred tools, and the connection link is MCP's own
  ([`19f192b`](https://github.com/digitl-cloud/interloper/commit/19f192be64672a9c2957658965f1099b22d21fdf))


## v0.123.1 (2026-10-31)

### Bug Fixes

- **assets**: Facebook usage headers are read by their measures, not every value
  ([`e64a9eb`](https://github.com/digitl-cloud/interloper/commit/e64a9ebe3f290309399c6f106a415f74a58d8d4c))


## v0.123.0 (2026-10-30)

### Features

- **mcp**: Every tool carries a human-readable title
  ([`55f4c3d`](https://github.com/digitl-cloud/interloper/commit/55f4c3de50eb2acfb3def6238b442cadd96d3686))

- **mcp**: The server introduces itself with its title, website and icon
  ([`e3b1b53`](https://github.com/digitl-cloud/interloper/commit/e3b1b53b76aea004b07420c360c541efa68c71f9))

### Refactoring

- A platform run executes by its id
  ([`cd23c04`](https://github.com/digitl-cloud/interloper/commit/cd23c043c6ce88253b53fb7efab5891fffebe2ee))

### Testing

- Cover a lost or broken in-process run, a target without a workload, and a lost container
  ([`9eafa96`](https://github.com/digitl-cloud/interloper/commit/9eafa9606bdcb16cfa1ad990ed3ad26afc2469bd))

### Breaking Changes

- A Run subclass implements `execute(operation)` instead of `attempt(operation)`;
  `OperationResult.from_attempt` is `from_execution` and the retry loop formerly named
  `from_execution` is `from_retries`. `Launcher.launch` takes `(run, token)` and `Launcher.command`
  only the run, which it executes with `interloper launch <run-id>`. `interloper run` loses
  `--run-id` and `--metadata`; INTERLOPER_RUN_OPERATION and `EventClient` are removed. Run pods of
  this version load their spec from the API, so the API rolls before the scheduler.


## v0.122.1 (2026-10-30)

### Refactoring

- **api**: Google login on Authlib's Starlette client
  ([`6013a22`](https://github.com/digitl-cloud/interloper/commit/6013a220ae06340c4bc2157f50f8d7cf23ebf01c))


## v0.122.0 (2026-10-30)

### Bug Fixes

- **app**: The overview says when an organisation has no data
  ([`01647e2`](https://github.com/digitl-cloud/interloper/commit/01647e20d2ecfa8f43cd3bb2590007f3aa08f113))

- **assets**: A raw row without a key reaches no star schema view
  ([`6d201df`](https://github.com/digitl-cloud/interloper/commit/6d201df919e1cae9ca2b4c3ea15ceaabf30671a3))

- **assets**: Every Facebook request goes through one engine that waits, retries and asks for less
  ([`7d9c9dd`](https://github.com/digitl-cloud/interloper/commit/7d9c9dd6ce1c1f5751bc759ed1010e2833130376))

### Refactoring

- A connector OAuth app's redirect URI is derived from the app's public URL
  ([`178d50b`](https://github.com/digitl-cloud/interloper/commit/178d50b864624146fe98a905cb319135af331f82))

- An organisation's slug is its key
  ([`2c053e3`](https://github.com/digitl-cloud/interloper/commit/2c053e3c8d42b33ed2a04da72afff04624219d60))

### Breaking Changes

- OAuthAppCredentials.from_env takes the server settings whose public URL the redirect URI defaults
  under: from_env(key, settings.server).


## v0.121.0 (2026-10-29)

### Bug Fixes

- **core**: A run ended elsewhere is lost even when its own ending is in flight
  ([`4c0ddb7`](https://github.com/digitl-cloud/interloper/commit/4c0ddb7ed0bdb97b96a0793d64721077cf3ef861))

- **db**: A refresh-token family is revoked once
  ([`f77f6aa`](https://github.com/digitl-cloud/interloper/commit/f77f6aad48b15c52f1a3f216ac7e01201ea67c98))

- **db**: An OAuth client id never starts with a dash
  ([`000174c`](https://github.com/digitl-cloud/interloper/commit/000174c3751a791f0c96b6d9bd4757686e2bf764))

- **docs**: The OAuth clients link names interloper oauth
  ([`4ea89b2`](https://github.com/digitl-cloud/interloper/commit/4ea89b2379998fee4390d6e3816fc589fc10866a))

- **mcp**: The MCP server advertises the resource the authorization server accepts
  ([`bbf8906`](https://github.com/digitl-cloud/interloper/commit/bbf89069427f23c944fa15c06578e1d63f875e26))

### Chores

- **docs**: Drop the checked-in plans and specs
  ([`788a370`](https://github.com/digitl-cloud/interloper/commit/788a3703fca61476369cb5441d84dd67be47472f))

- **mcp**: Move to the MCP SDK 2.x
  ([`c36ec44`](https://github.com/digitl-cloud/interloper/commit/c36ec44b446ed646d6364ee699dd88ce4399d28f))

### Documentation

- Design and plan for the OAuth authorization server
  ([`a49757c`](https://github.com/digitl-cloud/interloper/commit/a49757c957573464967e0d2166f1c43f296f446c))

- **chart**: Run pods report through the API; internal URL and spec Secret RBAC
  ([`a10be2b`](https://github.com/digitl-cloud/interloper/commit/a10be2b144b7b08f74257951cbbc149367ca5250))

### Features

- Operator OAuth clients and the authorization server in the chart
  ([`e4cb8eb`](https://github.com/digitl-cloud/interloper/commit/e4cb8ebac9f1a6a6bb91e3df554564ed8cd0a36e))

- **api**: An OAuth 2.1 authorization server
  ([`379306c`](https://github.com/digitl-cloud/interloper/commit/379306c1e561006cb9e86a08703583536340a55b))

- **api**: The run ingest route, authenticated by the run token
  ([`22f9c9b`](https://github.com/digitl-cloud/interloper/commit/22f9c9b7aed0269e84e38c75958dd3798dd530b3))

- **app**: Consent to an app and revoke it
  ([`c701239`](https://github.com/digitl-cloud/interloper/commit/c7012392f050b527407530ef504fbf39f9091aa0))

- **assets**: Bing Ads star schema on the contract, from the ad report
  ([`aa2ab8b`](https://github.com/digitl-cloud/interloper/commit/aa2ab8b30fd1efe71b4ae60b0f6082c82e4f7b59))

- **assets**: TikTok Ads ad groups entity
  ([`8dd8720`](https://github.com/digitl-cloud/interloper/commit/8dd872023631f9e12f85d2088f07d981d0213ed1))

- **assets**: TikTok Ads star schema on the contract
  ([`6ce02df`](https://github.com/digitl-cloud/interloper/commit/6ce02df050405538c32122bc18aa513359941296))

- **core**: EventClient and the API's internal URL
  ([`101ba78`](https://github.com/digitl-cloud/interloper/commit/101ba7858956d6bf8d24f66505961d2f130e8823))

- **core**: Interloper run records a platform run from a spec file, metadata and a run token
  ([`b633cbd`](https://github.com/digitl-cloud/interloper/commit/b633cbd6618ccf852d52e937b660e01a1abafdb1))

- **db**: A run token is the run's id encrypted with the platform key, alive while the run can
  report
  ([`9bfd55a`](https://github.com/digitl-cloud/interloper/commit/9bfd55aaca629efe1f546bbb3e963760e08a4a2b))

- **db**: Organisations carry a slug
  ([`40563c7`](https://github.com/digitl-cloud/interloper/commit/40563c78ea9418a5ee2f8a2cd45d6db01182b9df))

- **db**: Store OAuth clients, codes and refresh tokens
  ([`19a0b46`](https://github.com/digitl-cloud/interloper/commit/19a0b46698cb320efa28688d0b27d2aa66e4fb95))

- **scheduler**: Dispatch hands a run its spec and token; run pods hold no database
  ([`00251a6`](https://github.com/digitl-cloud/interloper/commit/00251a6d0561dd8c44e368306d2f96bfe3ae5fa7))

- **toolkit**: A surface binds keyword-only parameters after a tool's own
  ([`96c0277`](https://github.com/digitl-cloud/interloper/commit/96c0277d9ded2e1825de96be4e640ae0c8c738e2))

### Refactoring

- A personal access token stands for its user
  ([`4c89049`](https://github.com/digitl-cloud/interloper/commit/4c8904986068934d786610b006e75571d01e1e26))

- The request names its organisation
  ([`440f54f`](https://github.com/digitl-cloud/interloper/commit/440f54fbdc223c6f1e8ae517c79a76bb2fad1164))

- **api**: The app holds its state, and one rule says who acts as what
  ([`86099a6`](https://github.com/digitl-cloud/interloper/commit/86099a6033e1402217321a7fb1eec7eb7fb398b0))

- **assets**: Facebook entity fields are Airbyte's connector's
  ([`b485f8d`](https://github.com/digitl-cloud/interloper/commit/b485f8d2c13e93ecc4230d6e7e6b4affc3b17699))

- **assets**: Star schema views publish only the columns their platform fills
  ([`63aea7d`](https://github.com/digitl-cloud/interloper/commit/63aea7d58ef83f900220e765f872ac53cec6713b))

- **chart**: The release Secret is mounted whole, and nothing is required
  ([`b3ec51f`](https://github.com/digitl-cloud/interloper/commit/b3ec51f6ff441f53cb9a33522538f5515f1e67ad))

- **core**: A run's events are delivered as one EventBatch
  ([`c8daba1`](https://github.com/digitl-cloud/interloper/commit/c8daba144903cd49927bcc9410c0cff15312a765))

- **core**: One connection check contract
  ([`add647a`](https://github.com/digitl-cloud/interloper/commit/add647a51dda2476453ae351f0c1ea2c9b80cc08))

- **core**: RunRecorder is renamed EventRecorder
  ([`34a70bd`](https://github.com/digitl-cloud/interloper/commit/34a70bd1765025f93eec979ab472c8d8f0a37965))

- **db**: A run's open operations are closed from the executions table
  ([`5f3bc94`](https://github.com/digitl-cloud/interloper/commit/5f3bc94877bf6b7a1b1c03759e22b38ec4a127ad))

- **db**: Hydrate components straight from their rows
  ([`d1c25f0`](https://github.com/digitl-cloud/interloper/commit/d1c25f017e616a17bc472454252f1ab243c9e58e))

- **docker**: The launcher passes a run's spec as the container's argument
  ([`c0c2b5f`](https://github.com/digitl-cloud/interloper/commit/c0c2b5f6acbd3b529f722196bb8b200e53cf9920))

- **runners**: The host owns each operation's lifecycle, a child makes one attempt
  ([`87fe275`](https://github.com/digitl-cloud/interloper/commit/87fe275010c33963093cf0af75e35f46cce966e7))


## v0.120.0 (2026-10-27)

### Bug Fixes

- **api**: Bind Google login state to the browser and refuse off-site redirects
  ([`1e369bc`](https://github.com/digitl-cloud/interloper/commit/1e369bcc1b3552629a06dd340d1842f454285100))

- **assets**: A Facebook ad set's unused budget of 0 is not its budget type
  ([`e6d9003`](https://github.com/digitl-cloud/interloper/commit/e6d9003343ab9ed482082fc01875a6fb258a0224))

- **assets**: Facebook account and ad entities load on every account
  ([`1065263`](https://github.com/digitl-cloud/interloper/commit/1065263cc5570997aa761eb06e0cd04b1a9e095e))

### Features

- **assets**: Amazon Ads ad entities per ad product
  ([`2189a92`](https://github.com/digitl-cloud/interloper/commit/2189a92fded62ba66de24c5342d7dd4d4775efa8))

- **assets**: Amazon Ads star schema dim_ads
  ([`d57d984`](https://github.com/digitl-cloud/interloper/commit/d57d984d7215ceffe7d4e14304fe494659303d40))

- **assets**: Criteo star schema on the contract, from the reports
  ([`f32fa36`](https://github.com/digitl-cloud/interloper/commit/f32fa36342660ebccfe29ddddd39cd9d71eaf468))

- **assets**: Snapchat Ads star schema on the contract
  ([`ec0c71a`](https://github.com/digitl-cloud/interloper/commit/ec0c71a1222c8da8bb1f8929bd4ceb11366c85ef))

- **sql**: Local_date reads an instant as the day it falls on in a per-row timezone
  ([`5a072d3`](https://github.com/digitl-cloud/interloper/commit/5a072d3e6a98cf70302283ec6d347201551334bf))


## v0.119.0 (2026-10-27)

### Bug Fixes

- **assets**: Criteo calls API version 2026-07
  ([`2024f26`](https://github.com/digitl-cloud/interloper/commit/2024f260c4fda6b118abdf984b4911157eb5ea2f))

- **core**: The bus logs handler failures and a run's flush has no deadline
  ([`8b03b2d`](https://github.com/digitl-cloud/interloper/commit/8b03b2da48c20276567f6fea619a5a34b96ec9c5))

- **scheduler**: A run reports everything through the recorder and the ingest fold
  ([`9764404`](https://github.com/digitl-cloud/interloper/commit/97644043d5f2623199a8734331e939aa33dd443b))

### Documentation

- A run's events are recorded in batches with no deadline
  ([`0697594`](https://github.com/digitl-cloud/interloper/commit/0697594e24b3309f99504a52392f97bb753a9e06))

### Features

- **core**: RunRecorder delivers a run's events in batches with no deadline
  ([`5d34488`](https://github.com/digitl-cloud/interloper/commit/5d344884bab37858444af0d4bcd1ba82bb7a9676))

- **db**: A run ending records its reason on the run; complete is success-only
  ([`5ca312c`](https://github.com/digitl-cloud/interloper/commit/5ca312cf31f4695073fb1cfe852d3a19470f846f))

- **db**: Ingest a run's event batch and fold its state from it
  ([`939f1cc`](https://github.com/digitl-cloud/interloper/commit/939f1cc521758de886dd4804c1f80b5bd1c3e402))

- **db**: Save a batch of events in one upsert
  ([`91f4860`](https://github.com/digitl-cloud/interloper/commit/91f4860a237d44d76259c13d6913d696cb5ec816))


## v0.118.0 (2026-10-27)

### Bug Fixes

- **assets**: Facebook campaigns keep their objects whole, and campaign and ad times and amounts are
  typed
  ([`65c5248`](https://github.com/digitl-cloud/interloper/commit/65c524882c1e945f6b00ee93594be89708cfe1fe))

- **assets**: Ids, days, instants and partition columns of the unverified connectors are typed
  ([`0253fc0`](https://github.com/digitl-cloud/interloper/commit/0253fc0e398d80352c6b539898df0452dc89787b))

- **assets**: Raw ids are text, Snapchat times are instants and TikTok's '-' metrics are NULL
  ([`0e52119`](https://github.com/digitl-cloud/interloper/commit/0e52119e2c9b1ab991f83fd132f03932165e5239))

- **pandas**: Integers above 2^53 stay exact beside a null
  ([`1e7faf0`](https://github.com/digitl-cloud/interloper/commit/1e7faf02054c282c3260b305af661efd5f5e6de7))

### Features

- **app**: Asset panel as a stack of section cards
  ([`561dbc5`](https://github.com/digitl-cloud/interloper/commit/561dbc5e78f5340b9265201cd7ac69a2e865abe4))

- **app**: Graph edges drop their arrowheads and dim on hover
  ([`37e1b22`](https://github.com/digitl-cloud/interloper/commit/37e1b22c95a82fd0aadb1e00fa46eb1518c0d73f))

### Refactoring

- **assets**: Snapchat ad_accounts is the source's own account, ad_account is gone
  ([`e787eb8`](https://github.com/digitl-cloud/interloper/commit/e787eb8bb51b8b77196ad5b1cafdc0db40dc44f7))

### Testing

- **assets**: Field types and partition columns follow the catalog conventions
  ([`8da61c1`](https://github.com/digitl-cloud/interloper/commit/8da61c18878105e334562dac19612691f40332dd))

### Breaking Changes

- **assets**: The existing tables hold the old column types, and BigQuery cannot retype a column in
  place, so the next load into them fails until they are rewritten with interloper-data-migration
  retype. Release only inside that migration window.

- **assets**: The snapchat_ads.ad_account asset no longer exists; use ad_accounts. No organisation
  has it enabled.


## v0.117.0 (2026-10-26)

### Bug Fixes

- **app**: Graph edges run under cards and highlight on asset hover
  ([`e87bf15`](https://github.com/digitl-cloud/interloper/commit/e87bf154ed160e254e7286df861228182bd51860))

- **pandas**: ISO 8601 timestamps of varying precision conform
  ([`3d0791e`](https://github.com/digitl-cloud/interloper/commit/3d0791efdd69afa8a84d8d5be30d3a6e2b97cdca))

### Features

- **assets**: Amazon Brands and Display lifecycle times are UTC instants
  ([`6691df9`](https://github.com/digitl-cloud/interloper/commit/6691df9947206f282613d308cc77045c7631fedb))

- **assets**: Amazon Display ids are strings and dimension statuses upper-case
  ([`1d21c3b`](https://github.com/digitl-cloud/interloper/commit/1d21c3b75d53b8e037047be375f9e62335d8b1c6))

- **assets**: Facebook ad set and ad account instants and minor-unit amounts are typed
  ([`837ef02`](https://github.com/digitl-cloud/interloper/commit/837ef0240b0d492f36f816d0b781fd3182314395))

- **pandas**: Epoch timestamps declared on the normalizer, numbers refused for datetimes
  ([`7f13043`](https://github.com/digitl-cloud/interloper/commit/7f130439d46e0fcebc2dc21585a9051a95ece77c))

### Refactoring

- **assets**: LinkedIn and Pinterest declare their epoch columns on the shared normalizer
  ([`2c09310`](https://github.com/digitl-cloud/interloper/commit/2c093108ceac5ba20e876bc9cd000887e74bc935))


## v0.116.0 (2026-10-26)

### Bug Fixes

- **duckdb**: The session runs in UTC
  ([`6ce1ca3`](https://github.com/digitl-cloud/interloper/commit/6ce1ca330bd1947ea497d5901d8b82abcc68d5b2))

- **sql**: A declared datetime is a UTC instant in a view
  ([`55f15dc`](https://github.com/digitl-cloud/interloper/commit/55f15dcdd3f90ca5d5fc1e418ff4144f4f57afe3))

### Documentation

- The star schema contract every platform publishes
  ([`b214681`](https://github.com/digitl-cloud/interloper/commit/b214681ad48cb287794212c773e501a586d2f671))

### Features

- **app**: Status dot on the collection's type groups
  ([`97d16e3`](https://github.com/digitl-cloud/interloper/commit/97d16e37a5e17a5238e54047687d183b3464ed43))

- **assets**: Amazon Ads campaigns and ad groups per ad product, own profile only
  ([`a50e0ec`](https://github.com/digitl-cloud/interloper/commit/a50e0ec35046dc873241e587d0e23852f4c7b6bc))

- **assets**: Facebook ad accounts and ad sets entities, every ad read once
  ([`b1b774d`](https://github.com/digitl-cloud/interloper/commit/b1b774dd2468c85632e586bf396ffcc974f169dc))

- **assets**: Star schema dimensions read the new entities first
  ([`9a84377`](https://github.com/digitl-cloud/interloper/commit/9a843777a6b618d5ec257ac349343d10c3375ccf))

- **assets**: The Amazon Ads star schema on the contract
  ([`0471612`](https://github.com/digitl-cloud/interloper/commit/0471612e253c5701d0216da2c7e207f8a555f3be))

- **assets**: The Facebook Ads star schema on the contract
  ([`3904a1a`](https://github.com/digitl-cloud/interloper/commit/3904a1ab5cd938d43a3f85c23ef349775f609ddb))


## v0.115.0 (2026-10-15)

### Bug Fixes

- **app**: Collection rows expand, last run links to its run, asset panel reads the asset
  ([`e6a5df4`](https://github.com/digitl-cloud/interloper/commit/e6a5df49614cf3c205c411c92cc028db2e60be5f))

### Build System

- Run the test suite in parallel, on push
  ([`3368d44`](https://github.com/digitl-cloud/interloper/commit/3368d44c89d79cd345a141ac6978e63086b7d273))

### Features

- **app**: Lead an ungrouped source card with its type
  ([`69a33bb`](https://github.com/digitl-cloud/interloper/commit/69a33bb95c682e33a3fd879916731b41cc36a438))

- **assets**: A star schema lands in its platform's dataset by default
  ([`a14b713`](https://github.com/digitl-cloud/interloper/commit/a14b7137b3cfcf82567359b7a32d289bfa430ec4))

- **assets**: The Amazon Ads star schema as views, and a shared latest helper
  ([`15922fb`](https://github.com/digitl-cloud/interloper/commit/15922fb7277d38daedff6d71897def4609726f12))

### Performance Improvements

- **app**: Take the parent watchdog's poll interval as an argument
  ([`8bfcf88`](https://github.com/digitl-cloud/interloper/commit/8bfcf8844f9546601ace002eaef048d88c10dabf))

- **core**: Build each class's config schema once
  ([`770ca88`](https://github.com/digitl-cloud/interloper/commit/770ca88e69de243d515be92b2042c18ec70181d0))

- **core**: Stop the event bus worker without polling
  ([`2edcf2d`](https://github.com/digitl-cloud/interloper/commit/2edcf2dad52c4c0991eba18fd6362387141a57a8))


## v0.114.0 (2026-10-15)

### Bug Fixes

- **db**: Pre-ping pooled connections so a proxy restart doesn't 500
  ([`145d570`](https://github.com/digitl-cloud/interloper/commit/145d570471d3276578cfc3cfc62f935c76ca300d))

### Features

- A component declares the type it is shown under, the star schemas their platform
  ([`88d7059`](https://github.com/digitl-cloud/interloper/commit/88d7059c5807977e3c2839dbeca2bb7a857fecab))

### Refactoring

- **assets**: One container per platform, one folder per source
  ([`4ae11b4`](https://github.com/digitl-cloud/interloper/commit/4ae11b4ee39693cc9ce6203d80ec1c64310537cb))

- **catalog**: A group is a display fact, any name, nothing validates it
  ([`a71ca24`](https://github.com/digitl-cloud/interloper/commit/a71ca24bcc84dfad478cf5e77abcf3b6bec0cc24))

### Breaking Changes

- **assets**: Module paths of every interloper_assets source changed
  (interloper_assets.facebook_ads.source -> .facebook_ads.connector.source,
  .facebook_ads_star_schema.source -> .facebook_ads.star_schema.source, and so on); catalog lists
  naming paths must be updated with the image.


## v0.113.0 (2026-10-14)

### Bug Fixes

- **chart**: The scheduler image and pod name their services
  ([`c3a0b4b`](https://github.com/digitl-cloud/interloper/commit/c3a0b4b67e0a5aa2c46aa9c8af8a1e99a7cd79d4))

- **destination**: One hook direction per family, non-tabular windows read per partition, concat
  optional
  ([`f6efec4`](https://github.com/digitl-cloud/interloper/commit/f6efec43747da00105b47a8a9d68154ffb1a1f4c))

- **registry**: A broken plugin is skipped with a warning, a command loads only its own package
  ([`c32930d`](https://github.com/digitl-cloud/interloper/commit/c32930d3740b1572b7ed41b534a21501a3308509))

- **runner**: Runs open inside the walk, a canceled operation fails, child verdicts land on the last
  attempt
  ([`6754612`](https://github.com/digitl-cloud/interloper/commit/6754612bd2535e741457e77876cee3a6b5a3652f))

### Code Style

- Format the repository with ruff
  ([`668a35c`](https://github.com/digitl-cloud/interloper/commit/668a35cb5cffade44e316aaba7f1d31347036c8a))

### Continuous Integration

- Check formatting in pre-commit, make check-python and CI
  ([`694d1e7`](https://github.com/digitl-cloud/interloper/commit/694d1e75459c40344c81a73d617b50d82bd9b6b7))

### Documentation

- **runner**: A child process runs on its host's version
  ([`2ea828a`](https://github.com/digitl-cloud/interloper/commit/2ea828a835505015a19fb2a1ccd6003bc7a5abf6))

### Refactoring

- Platform commands and errors live in their packages, one command per role
  ([`6740ff7`](https://github.com/digitl-cloud/interloper/commit/6740ff76dfa0f80d6988db6856dfa03ec29d4dd7))

- **core**: Assets read through their source, one way to reach them, Asset by concern
  ([`c3006d5`](https://github.com/digitl-cloud/interloper/commit/c3006d5fb0b7b0e89b0650000dc9a4fbe71776e8))

- **core**: One decorator, one build path, no pushes into shared components
  ([`9379904`](https://github.com/digitl-cloud/interloper/commit/93799041286342a770e648134b4aa29c03bcddb9))

- **core**: One name per concept, one way in, backfills record their lifecycle
  ([`84ee308`](https://github.com/digitl-cloud/interloper/commit/84ee308c935778c18a2962dd9b77060d662f922b))

- **core**: One run scope, partitioning kinds and observed steps
  ([`bd36e6b`](https://github.com/digitl-cloud/interloper/commit/bd36e6b25b58919bd0874ea6308704f30a04bc3c))

- **core**: One walk, one attempt loop, runners as configuration
  ([`9cb4d10`](https://github.com/digitl-cloud/interloper/commit/9cb4d10f8592be5e1dd55d37de0d3f9fbe808d03))

### Breaking Changes

- The api and scheduler images run `interloper api` and `interloper scheduler` (move chart and
  images together); the platform errors import from interloper_db; `interloper app` needs
  interloper-app installed.


## v0.112.0 (2026-10-13)

### Bug Fixes

- **cli**: Keep console logging when telemetry exports logs
  ([`e78c261`](https://github.com/digitl-cloud/interloper/commit/e78c2611a31b0960439c92778eeea2b7dffcccfd))

### Refactoring

- **core**: Write logs to stderr only, as JSON with trace ids when asked
  ([`23d9597`](https://github.com/digitl-cloud/interloper/commit/23d95970669ad1e0611db9dc0c91166351f3c9fb))

### Breaking Changes

- **core**: The `otel.logs` setting (`INTERLOPER_OTEL_LOGS`) is removed; settings reject the unknown
  key.


## v0.111.0 (2026-10-13)

### Bug Fixes

- **assets**: Rank star schema dimension sources by tier before recency
  ([`327a3ca`](https://github.com/digitl-cloud/interloper/commit/327a3ca007a2ae4f8892c30120f73aef1348872c))

- **core**: A reference without a table name is named like any asset
  ([`6644066`](https://github.com/digitl-cloud/interloper/commit/664406667758c2f2d2fcb5930a58d81a0cec7541))

- **core**: Run a view's own validation at graph build, not at hydration
  ([`2bc0fc5`](https://github.com/digitl-cloud/interloper/commit/2bc0fc533729e8429689d1ca222d95c14a9b08ad))

- **core**: Tell empty-id destinations apart by identity and test reference preference
  ([`959f43a`](https://github.com/digitl-cloud/interloper/commit/959f43a15929dfb40ff8f4ecdc2a346ab8b5e471))

- **duckdb**: Reach in-memory databases only through one connection
  ([`29a36b2`](https://github.com/digitl-cloud/interloper/commit/29a36b2f4e225649d0f9f9a6874ab58805f46ce5))

- **sql**: Stamp an integer as int64 in union, and test every dialect and DuckDB
  ([`916e9c6`](https://github.com/digitl-cloud/interloper/commit/916e9c63776fcfff422607a22802782860cff110))

### Chores

- Restore the uv.lock revision to 5
  ([`47d7342`](https://github.com/digitl-cloud/interloper/commit/47d73427872f10aa2cfcf01e24371c48c41f4043))

### Documentation

- Keep the plan's quoted guide link literal so the strict docs build passes
  ([`7cd2cb6`](https://github.com/digitl-cloud/interloper/commit/7cd2cb6b77727d48147f29d4219a06f7992a1dfd))

- Views and references
  ([`1194236`](https://github.com/digitl-cloud/interloper/commit/1194236d8e4993412a1026a8186c419653504992))

- Views and references design spec and implementation plan
  ([`be98ed3`](https://github.com/digitl-cloud/interloper/commit/be98ed3d25564d7979257c3b902149dd2f4c3f58))

### Features

- Instrument the scheduler, agent and destinations, and export logs
  ([`b73a414`](https://github.com/digitl-cloud/interloper/commit/b73a41428e351ffaebb72356edbb0b3b66c10f37))

- **assets**: GA4 export source, a reference and a BigQuery view over it
  ([`505d4b7`](https://github.com/digitl-cloud/interloper/commit/505d4b79904894d713733ecdbbe0c0291c446775))

- **assets**: The Facebook Ads star schema as views
  ([`ba9566c`](https://github.com/digitl-cloud/interloper/commit/ba9566cdf6566e506b422a5531a90dae76c1d49e))

- **assets**: The Facebook star schema as sql_views
  ([`94003bf`](https://github.com/digitl-cloud/interloper/commit/94003bff36daaee993fe1e96ca0dcb858cd52f07))

- **assets**: The GA4 export binds BigQuery destinations only
  ([`566b903`](https://github.com/digitl-cloud/interloper/commit/566b90340e474641d2a8a280e50b7e2d38d85200))

- **bigquery**: Views
  ([`e842f26`](https://github.com/digitl-cloud/interloper/commit/e842f261c1001e4b3d83c806e44a851660455adf))

- **core**: A reference's table and dataset may name the source's fields
  ([`13d3e8c`](https://github.com/digitl-cloud/interloper/commit/13d3e8cec31ee8f5f236b577dd5cea5679fae772))

- **core**: Exempt nodes that read no upstream data from the partition rule
  ([`63d53b2`](https://github.com/digitl-cloud/interloper/commit/63d53b2d66a71310fa3f29f585a93b688d692e90))

- **core**: Format a reference's dataset with the source fields, like its table
  ([`ea1e49e`](https://github.com/digitl-cloud/interloper/commit/ea1e49e7241ba98f5ea1c071b9c4d34d53f83355))

- **core**: Give destinations the reference and create_view hooks
  ([`d8834a6`](https://github.com/digitl-cloud/interloper/commit/d8834a63472c733832cd4da8223b770b48a59086))

- **core**: References, assets over tables interloper never writes
  ([`f25c6a4`](https://github.com/digitl-cloud/interloper/commit/f25c6a419e866ed2664e4d9e6a390777e0f1a06d))

- **core**: Table references and view creation on database destinations
  ([`5a5c933`](https://github.com/digitl-cloud/interloper/commit/5a5c93392071e09337a2b1ffc46f40a94359a494))

- **core**: Views, assets whose definition is materialized
  ([`bcb2b1a`](https://github.com/digitl-cloud/interloper/commit/bcb2b1a5ff2e65934a508599bf7e96fa89d50773))

- **duckdb**: Views
  ([`6c94cc1`](https://github.com/digitl-cloud/interloper/commit/6c94cc16bfac9fb4a2279b005817444d272b9169))

- **sql**: Sql_view, portable views authored as Ibis expressions
  ([`a440f64`](https://github.com/digitl-cloud/interloper/commit/a440f64b8d5f4569870e521ce10190f7ccbd8cd1))

### Performance Improvements

- **bigquery**: Skip the view DDL when the view is unchanged
  ([`6f6d1e8`](https://github.com/digitl-cloud/interloper/commit/6f6d1e8e5d3cd8794b741992c6b2c5ee169c3e8b))

### Refactoring

- One seam per name, Source.table and the backend's table_parts
  ([`b4725cf`](https://github.com/digitl-cloud/interloper/commit/b4725cf452cba3c00c579d82ec48424003065949))

- Undo formatter churn and inline union's literal helper
  ([`ae1fe2a`](https://github.com/digitl-cloud/interloper/commit/ae1fe2a4b3f43375b91abbdce43e93d15ac7cbf8))

- **assets**: Name the star schema's dimension tiers after the asset categories
  ([`69f275d`](https://github.com/digitl-cloud/interloper/commit/69f275d14ab20685d1347a10634b439ba918ff57))

- **core**: A reference names its table verbatim, with no templating
  ([`0ac5a53`](https://github.com/digitl-cloud/interloper/commit/0ac5a5332a222978222caa65508bccb0b910c121))

- **core**: Il.reference declares, the source builds the class
  ([`74c6338`](https://github.com/digitl-cloud/interloper/commit/74c63384d2359e83c35494c4ca349657a6a8fc12))

- **core**: Il.reference decorates an empty function, like il.view
  ([`151437c`](https://github.com/digitl-cloud/interloper/commit/151437c3c4e84e3d9bd15595f169769b83a70d92))

- **core**: Let sources hold class attributes instead of stamping reference classes
  ([`c85a707`](https://github.com/digitl-cloud/interloper/commit/c85a70743583f293490fd2214e5e4a2d88535148))

- **scheduler**: Take the replica identity from the resource, not the loop
  ([`6d79c1f`](https://github.com/digitl-cloud/interloper/commit/6d79c1fa4994fdc0043ed9dff7642176b68c87bc))

- **sql**: Move SQLAlchemy and psycopg behind the postgres extra
  ([`85885ba`](https://github.com/digitl-cloud/interloper/commit/85885ba6c19dce8076b274035c8e7d30bc2c203d))

- **sql**: Rename SqlView and sql_view to IbisView and ibis_view
  ([`95f56e6`](https://github.com/digitl-cloud/interloper/commit/95f56e641248c4222d44bae76b87536e6bb17433))

### Testing

- Cover the view and reference error branches codecov flagged
  ([`99f4d9a`](https://github.com/digitl-cloud/interloper/commit/99f4d9a5512c73688f38472144203a56c6c67f5e))

- Measure coverage inside test subprocesses
  ([`f46865d`](https://github.com/digitl-cloud/interloper/commit/f46865d0a46c9925b70475f002c1cbd1a5dddf22))

- **assets**: Cover star schema dimension tiers, and fix product copy
  ([`e0c4810`](https://github.com/digitl-cloud/interloper/commit/e0c48105865114ecb618c1eccc19f8c191559840))

- **bigquery**: Prove reaches follows the location rule
  ([`f0b344b`](https://github.com/digitl-cloud/interloper/commit/f0b344be766a572edfecbc339865eff61a94d12b))

- **telemetry**: Cover the http log exporter path
  ([`e2376a3`](https://github.com/digitl-cloud/interloper/commit/e2376a35cf3da8c1dc3323917d66cc6dc0d108f0))


## v0.110.2 (2026-10-09)

### Bug Fixes

- **app**: Act on the highlighted day in the coverage list
  ([`049a442`](https://github.com/digitl-cloud/interloper/commit/049a44280a92621dae6dff30474fe0ffc8ed4e82))

- **app**: Rank admin quota pressure by each organisation's highest quota
  ([`76f3b6a`](https://github.com/digitl-cloud/interloper/commit/76f3b6ab8fea3f45164dc16f8aa5cbb57acbd278))


## v0.110.1 (2026-10-08)

### Bug Fixes

- **app**: Load the coverage list with every type collapsed
  ([`7b75839`](https://github.com/digitl-cloud/interloper/commit/7b7583900da66b87e8e0f098b33f33c8fcfc8ed9))

- **app**: Show a coverage row's days as covered, missing and failed counts
  ([`8a665c9`](https://github.com/digitl-cloud/interloper/commit/8a665c9204b7f07fc81fe602c51885e78c0ce316))


## v0.110.0 (2026-10-08)

### Features

- **app**: List coverage per type and source with a strip of the window's days
  ([`1e68062`](https://github.com/digitl-cloud/interloper/commit/1e680621cf0c451bd275a8becf4ba95be7b98f4e))

- **app**: Name each coverage row's type and filter the coverage card by type
  ([`cc2c7ec`](https://github.com/digitl-cloud/interloper/commit/cc2c7ec7bf3315fcee32efc8c271131133a49503))


## v0.109.0 (2026-10-08)

### Features

- **app**: Keep page filters in the URL and remember them per tab
  ([`526638c`](https://github.com/digitl-cloud/interloper/commit/526638c6151d47f3dc26279c7548fd60e27301ba))

- **app**: Link the overview to its pages already filtered
  ([`fb7fd97`](https://github.com/digitl-cloud/interloper/commit/fb7fd97fca326d705914b32b93b09b6fcbf01865))


## v0.108.0 (2026-10-08)

### Bug Fixes

- **scheduler**: Fire cron jobs a scheduler restart delayed, and record skipped firings
  ([`50df07f`](https://github.com/digitl-cloud/interloper/commit/50df07f8bc3380f5ce6815e426a28779c37c5789))

### Features

- **scheduler**: Run the scheduler as a multi-replica rolling deployment
  ([`7f026c6`](https://github.com/digitl-cloud/interloper/commit/7f026c63a3040566016a8b6df2afa5015cea89ee))

### Testing

- **scheduler**: Cover the hook sweep leaving a held backfill to its holder
  ([`869e2b5`](https://github.com/digitl-cloud/interloper/commit/869e2b54f0eeb4e28060d01ff96feba1ec75d971))


## v0.107.0 (2026-10-07)

### Features

- **toolkit**: Delete components over MCP and the agent
  ([`f71b622`](https://github.com/digitl-cloud/interloper/commit/f71b622c3b32873e436ba3e5ece94dbf9100684e))


## v0.106.0 (2026-10-07)

### Features

- **assets**: Wire campaign performance analysis downstream of the star schemas
  ([`2e9980d`](https://github.com/digitl-cloud/interloper/commit/2e9980de6ecc8794d0933dd9fd5fff392da4f576))


## v0.105.1 (2026-10-06)

### Bug Fixes

- **app**: Order graph layers by their neighbours to avoid edge crossings
  ([`a58bcf6`](https://github.com/digitl-cloud/interloper/commit/a58bcf6d9343097e61f36be451e407e7457a5840))

- **assets**: Mark the campaign matcher alpha
  ([`5399b06`](https://github.com/digitl-cloud/interloper/commit/5399b06087e59469e44eb33045c05753d98254cf))


## v0.105.0 (2026-10-06)

### Features

- **assets**: Add star schema placeholders and feed the campaign matcher from them
  ([`6af6457`](https://github.com/digitl-cloud/interloper/commit/6af6457d0b3df008e115865ed39bfa229dceb873))

### Refactoring

- **assets**: Name star schema facts after the performance they measure
  ([`c68d4bd`](https://github.com/digitl-cloud/interloper/commit/c68d4bd522386adfd4e3a56e9e9bf7206bd50715))

### Breaking Changes

- **assets**: CampaignMatcher fans in `*.dim_campaigns` instead of `*.campaigns`. Not every
  connector collects a campaigns entity, so a star schema's campaign dimension is the one key every
  platform can expose. Matcher bindings to raw `campaigns` assets no longer validate.


## v0.104.0 (2026-10-06)

### Bug Fixes

- **api**: Store each agent conversation message once
  ([`d5f6a3a`](https://github.com/digitl-cloud/interloper/commit/d5f6a3a8c0d077013cb420d47cee81287481ac8f))

- **app**: Draw agent cards once their call is ready, and failed ones as steps
  ([`77b2791`](https://github.com/digitl-cloud/interloper/commit/77b2791267b0f1724f3c52fb52c64b04a239ae50))

- **app**: Leave the agent panel's conversation on an organisation switch
  ([`9d6bda7`](https://github.com/digitl-cloud/interloper/commit/9d6bda76397733fe08bfab66731fe35afdb12995))

- **app**: Stop the run rail clipping its cards' side borders
  ([`4529a3e`](https://github.com/digitl-cloud/interloper/commit/4529a3e9cdc7a0e41f7b6e5d504e5b9077f4d548))

- **app**: Stop the timeline re-rendering every frame and leaking refresh timers
  ([`7dab88a`](https://github.com/digitl-cloud/interloper/commit/7dab88a6e8e598733d107603fdd4be0e8393d6df))

### Code Style

- **app**: Centre the agent's cards and set them on the page tone
  ([`9a2d063`](https://github.com/digitl-cloud/interloper/commit/9a2d06313b519dbfe50bcded7177f70baacb43d0))

### Features

- **agent**: Present the connection form whenever asked, offer reuse where a source needs one
  ([`00654fc`](https://github.com/digitl-cloud/interloper/commit/00654fce57d884193fd8aa49a241490b2efd104b))

### Performance Improvements

- **agent**: Answer the common questions in one call and think less per round
  ([`cf1e05f`](https://github.com/digitl-cloud/interloper/commit/cf1e05f34c0a095630f26bbdf7cfa11300678f9f))

### Testing

- **toolkit**: Cover the overview's attention rows and failed read
  ([`55978da`](https://github.com/digitl-cloud/interloper/commit/55978da555160897140a4d62d49d82271fe465cf))

### Breaking Changes

- **agent**: Request_connection_setup no longer takes force_new, and its result no longer carries
  existing; MCP clients passing or reading them must drop them.


## v0.103.0 (2026-10-06)

### Features

- **app**: Polish the app's surfaces, spacing and agent panel
  ([`2beb7ea`](https://github.com/digitl-cloud/interloper/commit/2beb7ea63691c8359c1fb1c3778839cd79f57605))


## v0.102.0 (2026-10-06)

### Features

- **app**: Draw the overview's sections from the first frame, with skeletons while they load
  ([`f7050f2`](https://github.com/digitl-cloud/interloper/commit/f7050f2e625b407d400ccc7164561023dc943c46))


## v0.101.1 (2026-10-06)

### Performance Improvements

- Fold executions from events into a table
  ([`e7c21f2`](https://github.com/digitl-cloud/interloper/commit/e7c21f2facae5037d8b612b35ff5e3ff2bbbc8df))

- Read coverage by window from a partition key on executions
  ([`76420c7`](https://github.com/digitl-cloud/interloper/commit/76420c752496068c5c0b52a21fe330a4a227202c))

### Testing

- Keep the suite to unit tests
  ([`4d82543`](https://github.com/digitl-cloud/interloper/commit/4d82543edc0b326725f8fea690af6196204888b9))

- **db**: Pin the latest executions read within one run
  ([`e6d62b6`](https://github.com/digitl-cloud/interloper/commit/e6d62b6c0cefe5f512d81c4f858f5f424f37d0e5))


## v0.101.0 (2026-10-05)

### Bug Fixes

- **api**: Answer a resolve with unusable credentials with a 400
  ([`cce82a5`](https://github.com/digitl-cloud/interloper/commit/cce82a53c9455c14211a9419148876341ddafd82))

- **app**: Hold collection table rows at the virtualized height
  ([`d43a451`](https://github.com/digitl-cloud/interloper/commit/d43a4514a2894a8b5b68182ad02c06835c7a074c))

- **app**: Show the row actions button whenever a table has row actions
  ([`478867a`](https://github.com/digitl-cloud/interloper/commit/478867ad155afd55d1c3d20778c5ba66cbe07c86))

- **db**: Keep a run stack a linear chain of attempts
  ([`73f3988`](https://github.com/digitl-cloud/interloper/commit/73f3988795fce4d74e81ceaaab40591fec9df901))

### Documentation

- Keep the reference to generated content only
  ([`e9516fc`](https://github.com/digitl-cloud/interloper/commit/e9516fcf74dd93ffd8277c09148709c0feb3e29b))

- Render the reference pages from the source
  ([`1bc06ef`](https://github.com/digitl-cloud/interloper/commit/1bc06ef760b7f4295e78c8813aa180ca124bd71a))

### Features

- Grant and revoke super-admin access from the admin portal
  ([`f706450`](https://github.com/digitl-cloud/interloper/commit/f7064505f5cb2cac8696b7153e0cc9c703c9bfdb))

### Refactoring

- Drop the unreachable branches the coverage report flagged
  ([`596d261`](https://github.com/digitl-cloud/interloper/commit/596d261971457f587e230b815755551855c97833))

- Drop the unreachable branches the coverage report flagged
  ([`8f75192`](https://github.com/digitl-cloud/interloper/commit/8f75192bb84db01715f7847c45ea66d22746844a))

- Give every store facet one way to read, lock, save and derive
  ([`246671a`](https://github.com/digitl-cloud/interloper/commit/246671a2b9cb5760f74b6ae00d5bba3eef732c5e))

- Heartbeat-driven run liveness, job timeouts and run cancel
  ([`8a13664`](https://github.com/digitl-cloud/interloper/commit/8a13664387669202c48a8388180708c503fa1f32))

- Map store errors once and tidy the db and api surfaces
  ([`f992717`](https://github.com/digitl-cloud/interloper/commit/f992717f99c86592d0364d89e8d97656e47fb833))

- Name the questions the scheduler, toolkit and overview ask the store
  ([`b0e9ca2`](https://github.com/digitl-cloud/interloper/commit/b0e9ca207b1333f178b59810f9e47df054255e14))

- One owner for derived reads in store.insights
  ([`f827b41`](https://github.com/digitl-cloud/interloper/commit/f827b41a2c435f1fb1d3425abdf335045f34a70f))

- One store facet per entity, paged listings, uniform HTTP conventions
  ([`1364299`](https://github.com/digitl-cloud/interloper/commit/136429971a3951f6626474e94b615dc9e6441954))

- Split the components store by concept and resolve by qualified key
  ([`539a026`](https://github.com/digitl-cloud/interloper/commit/539a0268139f213dc5934d8054afad8ced398d3b))

- The store owns every run state transition
  ([`d42fe81`](https://github.com/digitl-cloud/interloper/commit/d42fe81826b4dd3507dc1e1c99a96c0622ea742f))

### Testing

- Cover the launch-state mapping and the lifecycle edge cases the coverage report flagged
  ([`0200cc7`](https://github.com/digitl-cloud/interloper/commit/0200cc7ea0bc785e02ff04a88af14ae9b5c7640d))

- Read SQLite datetimes back aware from the test dialect, not a production type
  ([`f80fa50`](https://github.com/digitl-cloud/interloper/commit/f80fa50c6caeb7eef17f1d5276b4d8fcadeca9a0))

- **db**: Cover a retry whose head was superseded while it waited
  ([`14088a9`](https://github.com/digitl-cloud/interloper/commit/14088a9e39b9a9ad2c4d6903e6ee34009f08d7d5))

- **db**: Cover the insights edge cases the coverage report flagged
  ([`ab098ef`](https://github.com/digitl-cloud/interloper/commit/ab098efeb7fb27c7ca18ed700cf3000c3d825244))


## v0.100.0 (2026-10-03)

### Bug Fixes

- **app**: Restore solid status-coloured timeline bars
  ([`fd3e232`](https://github.com/digitl-cloud/interloper/commit/fd3e23201a805123fc628dcc4deca784bfd1ac2b))

- **db**: Count only billable runs when reconciling the usage ledger
  ([`32998f9`](https://github.com/digitl-cloud/interloper/commit/32998f94b0bc5a7d583266146c88a8d4ecf036b1))

### Features

- **app**: Restyle the wizard drawers on the two-tone card surfaces
  ([`65f8dae`](https://github.com/digitl-cloud/interloper/commit/65f8dae1dda66a3d9cd62ebce21fbb049ca15a46))


## v0.99.0 (2026-10-02)

### Bug Fixes

- **core**: Keep a class-body key when a decorator sets field defaults
  ([`1ae5ec4`](https://github.com/digitl-cloud/interloper/commit/1ae5ec48a1cce1e86d9a23a2a7e49f8564f462b0))

### Features

- **app**: Pin the maturity badge to the card's top-right corner
  ([`bfa5b1d`](https://github.com/digitl-cloud/interloper/commit/bfa5b1db47a7952a359e74801fb781c2516a9317))

- **app**: Put the run page on cards and make the overview KPI tiles links
  ([`4a9c35a`](https://github.com/digitl-cloud/interloper/commit/4a9c35ac0798b157a234bb29044767d55ac50327))

- **app**: Restyle to one dashboard skeleton on default Nuxt UI components
  ([`2c1df37`](https://github.com/digitl-cloud/interloper/commit/2c1df379336e8e85950d62a6259a8e904754ae03))

- **core**: Validate every class-level setting where it is written
  ([`c107e54`](https://github.com/digitl-cloud/interloper/commit/c107e54e0a3068e0c7617e0f3bebfbb00360899c))


## v0.98.0 (2026-10-02)

### Features

- Add a deprecated maturity level
  ([`8785c0c`](https://github.com/digitl-cloud/interloper/commit/8785c0ce8595fd848fecc8fa9bc16a52a8971eab))

- Make the overview fast for large organisations
  ([`1be35ff`](https://github.com/digitl-cloud/interloper/commit/1be35ffbcfc122c0dd335c2fcc79ccf946bd0603))

- Mark components as alpha or beta and badge them in the app
  ([`de894c5`](https://github.com/digitl-cloud/interloper/commit/de894c5505e5e39672d4c82a3e77e6c93a326663))

- Mark the recent destinations alpha and the sources not used in production beta
  ([`e677d38`](https://github.com/digitl-cloud/interloper/commit/e677d38a2c2b64b01106a68403b1aa45d1e04ab1))

### Refactoring

- Validate maturity through the definition, not at declaration
  ([`2f3edfc`](https://github.com/digitl-cloud/interloper/commit/2f3edfcf3af0c98b0372fa86b96aeb0801e08f33))


## v0.97.0 (2026-10-02)

### Bug Fixes

- **app**: Keep only the ClickHouse mark in its icon
  ([`7445f38`](https://github.com/digitl-cloud/interloper/commit/7445f38bf6b58e22914ee32bad85cc833e7091d3))

- **app**: Replace hand-drawn destination icons with the brands' official logos
  ([`62877a6`](https://github.com/digitl-cloud/interloper/commit/62877a6a1e81f5efcc2f0e2b713786b340175b7c))

- **app**: Use the chosen Google Sheets, AWS, ClickHouse and S3 logos
  ([`fffa014`](https://github.com/digitl-cloud/interloper/commit/fffa014e3c556804e25529cf6f12d74c25688539))

- **app**: Use the ClickHouse badge and put every icon on one canvas
  ([`47751fc`](https://github.com/digitl-cloud/interloper/commit/47751fc28473bd52daed0b4e5d2bfe999b4d9ed1))

- **app**: Use the official Azure and Fabric icons
  ([`bba0941`](https://github.com/digitl-cloud/interloper/commit/bba094185a6aed39e3e6994f73027993f06fdc84))

- **snowflake**: Make the destination deep-copyable
  ([`0ff5be0`](https://github.com/digitl-cloud/interloper/commit/0ff5be01e79ec68cb883e2123e27154527d9c762))

### Features

- Count overview coverage per asset and group it by source
  ([`c3d7d05`](https://github.com/digitl-cloud/interloper/commit/c3d7d05030b4f05291e333afe3d7b02a2074f72f))

- Overview landing page
  ([`7b49b2f`](https://github.com/digitl-cloud/interloper/commit/7b49b2fae7485e6bcbd504b1c4690695551703ef))

- **azure**: Add the Microsoft Fabric Warehouse destination
  ([`b4198fe`](https://github.com/digitl-cloud/interloper/commit/b4198fed78ff38a773efc26184516675d69f3c4a))

- **clickhouse**: Add the ClickHouse destination
  ([`f098bee`](https://github.com/digitl-cloud/interloper/commit/f098bee342ce88d780140fc66e37e380d2016241))

- **databricks**: Add the Databricks destination
  ([`9fdce46`](https://github.com/digitl-cloud/interloper/commit/9fdce46c74a8a8c08a9388bbdf6d6ecb7485491d))

- **docker**: Ship the Fabric driver's system libraries in the executing images
  ([`c762940`](https://github.com/digitl-cloud/interloper/commit/c7629406e49e23e4220ad9c9b056a0fed3478b51))


## v0.96.0 (2026-10-02)

### Bug Fixes

- **app**: Paginate the backfill page's runs
  ([`cd5ba22`](https://github.com/digitl-cloud/interloper/commit/cd5ba22dcd6c60c37742e10796474e9067b5713b))

- **assets**: Request only finalized Search Console data
  ([`dd9aad3`](https://github.com/digitl-cloud/interloper/commit/dd9aad3a136d2d103b2417536de1e32b5802a77b))

- **google-cloud**: Name the Google Sheets icon so the app can resolve it
  ([`33e3ed6`](https://github.com/digitl-cloud/interloper/commit/33e3ed6e528a4e9b073831bbcc3d19cad9ace79b))

### Features

- **api**: Sort the runs listing on a chosen field
  ([`71b190c`](https://github.com/digitl-cloud/interloper/commit/71b190c3a9da7eb2c2883d45ff7070c1fe0d217c))

- **scheduler**: Quota-check job firings like any backfill
  ([`5d31cbf`](https://github.com/digitl-cloud/interloper/commit/5d31cbf89b49e8aa73dc3753ab208848412ffbb5))

### Performance Improvements

- **app**: Virtualize the collection table
  ([`a45d533`](https://github.com/digitl-cloud/interloper/commit/a45d5337bd53ddd2b116f9cf9b2508b4ab9def0d))

### Refactoring

- **db**: Admit components and runs through the quota store
  ([`97684ab`](https://github.com/digitl-cloud/interloper/commit/97684ab518c4a212317eaa9fce2ff5404323a3bf))

- **db**: Drop QuotaStore.run_status
  ([`9c10418`](https://github.com/digitl-cloud/interloper/commit/9c1041891a37a8e5b70f70b6d9fbe59f99e66c19))

- **db**: Drop the save-time job lookback check
  ([`1af9316`](https://github.com/digitl-cloud/interloper/commit/1af9316ce0c97cdc6d3963d15263219bcebce8b2))


## v0.95.0 (2026-10-01)

### Chores

- **docker**: Pin the Python stages to Debian trixie
  ([`fc2d281`](https://github.com/digitl-cloud/interloper/commit/fc2d281e2bcbb6c59fa8143cd988d6f6c9b4e9c1))

### Features

- **docker**: Build the Python images on Debian and ship DuckDB and Snowflake
  ([`13b6629`](https://github.com/digitl-cloud/interloper/commit/13b662988450a3022aa712678f4e0e475564f637))


## v0.94.2 (2026-10-01)


## v0.94.1 (2026-10-01)


## v0.94.0 (2026-10-01)

### Bug Fixes

- **app**: Report each source's own last run in the collection table
  ([`d7253b5`](https://github.com/digitl-cloud/interloper/commit/d7253b5cf9db1b7b09e1a9f68af92f9736de14d1))

- **duckdb**: Compare VARCHAR partition bounds in ISO form and redraw the icon
  ([`df0846f`](https://github.com/digitl-cloud/interloper/commit/df0846f10667d7907b32f89669d428b85c43f233))

- **snowflake**: Make partition replaces atomic and scope the warehouse per destination
  ([`cfa548e`](https://github.com/digitl-cloud/interloper/commit/cfa548e39aea1956660102d9738a4cfd529cb22d))

### Features

- **aws**: Add the S3 destination
  ([`cd4f7ac`](https://github.com/digitl-cloud/interloper/commit/cd4f7aca597754d3e427f20599d02ad3b87246c4))

- **duckdb**: Add the DuckDB destination
  ([`1aa2132`](https://github.com/digitl-cloud/interloper/commit/1aa213208b7480285f0587fee33726d7008a4aa1))

- **google-cloud**: Add the Google Sheets destination
  ([`67e41b0`](https://github.com/digitl-cloud/interloper/commit/67e41b053edb2d712f17f135b5be9cd3de6e3626))

- **snowflake**: Add the Snowflake destination
  ([`ed17f84`](https://github.com/digitl-cloud/interloper/commit/ed17f84b23e9e43d46fe562b3c6cde6ac4752415))

- **sql**: Add the SQLAlchemy-backed SQL destination
  ([`66d2be0`](https://github.com/digitl-cloud/interloper/commit/66d2be07c319707be9f9bec9ed6d52a8d4e5bdd0))

### Refactoring

- **core**: Extract ObjectStoreDestination and the file formats from the GCS destination
  ([`4a0e355`](https://github.com/digitl-cloud/interloper/commit/4a0e3551f9c6e377942cd6d2d259a422d5a006d7))

### Testing

- **google-cloud**: Mirror the package layout in the test tree
  ([`d03db93`](https://github.com/digitl-cloud/interloper/commit/d03db934ad627a91cdaabea8c235c7aa6a4c4f9e))


## v0.93.0 (2026-09-30)

### Features

- **agent**: Compact the history natively where the provider can
  ([`9be6b72`](https://github.com/digitl-cloud/interloper/commit/9be6b727f67d1d4482619b0f365a3237cb889a20))

- **agent**: Summarise a conversation past a size, and show what was compacted
  ([`00d49f0`](https://github.com/digitl-cloud/interloper/commit/00d49f01e1a74aad7aa1376f4f744ae7ed998ade))


## v0.92.1 (2026-09-30)

### Bug Fixes

- **assets**: Build CM360 and DV360 discovery services per call
  ([`09bfc04`](https://github.com/digitl-cloud/interloper/commit/09bfc04b1f013ab17b917b5091086214ab318c6b))

### Testing

- **assets**: Cover the CM360 and DV360 report and audience service builds
  ([`e8ae816`](https://github.com/digitl-cloud/interloper/commit/e8ae816bb1a441e48c720dc0477cae163d57298b))


## v0.92.0 (2026-09-30)

### Bug Fixes

- Parse TikTok's OAuth exchange envelope so the token reaches the form
  ([`791e92a`](https://github.com/digitl-cloud/interloper/commit/791e92aea065d00f2559af4986991d1c7adb3d52))

- **assets**: Keep the cursor when paging Instagram accounts
  ([`d4d0e14`](https://github.com/digitl-cloud/interloper/commit/d4d0e14e22a202024678a07983a3e24d1475173f))

### Features

- **agent**: Elide older tool returns from the conversation history
  ([`9f16997`](https://github.com/digitl-cloud/interloper/commit/9f169973811d17ac5df10a9a885fdf4e1d7bf9ea))

- **assets**: Implement the ten shell sources ported from cloud-connectors
  ([`0295614`](https://github.com/digitl-cloud/interloper/commit/029561467075655369995cbee428ecc14b825a3a))

### Testing

- **assets**: Cover the ported sources' lookups and request paths
  ([`5baac6e`](https://github.com/digitl-cloud/interloper/commit/5baac6ee7c5500dd3bf0e2e471223d2ca6cea9e5))

- **assets**: Mirror the source layout in the test tree
  ([`7075c05`](https://github.com/digitl-cloud/interloper/commit/7075c0578805f3812a20fa5f81e36df990267469))


## v0.91.0 (2026-09-30)

### Bug Fixes

- **agent**: Refuse a model without a provider up front, and log failed turns
  ([`c6a44d9`](https://github.com/digitl-cloud/interloper/commit/c6a44d9164e9510dea7d26f7e242b9aefe80ec74))

- **api**: Restore a turn as one assistant message
  ([`4269715`](https://github.com/digitl-cloud/interloper/commit/4269715ea95573480cf4bfc8da910b09f8454112))

- **api**: Speak the AI SDK version the app installs
  ([`22e88df`](https://github.com/digitl-cloud/interloper/commit/22e88dfa41be3bc2c43398cf5ef1bc88fc20199a))

- **app**: Keep the source discriminator on the name's line
  ([`0938512`](https://github.com/digitl-cloud/interloper/commit/09385124cb7af17965500039eae010647105fffe))

- **app**: Keep the thinking indicator up for the whole turn
  ([`2f00f6e`](https://github.com/digitl-cloud/interloper/commit/2f00f6e49518cd55c9596912b044a2cd0404334e))

- **app**: Let the indicator's parent set its size
  ([`ada7bed`](https://github.com/digitl-cloud/interloper/commit/ada7bedfa8796523792e11b267142ac8df5f70fd))

- **app**: One dot matrix per live message
  ([`c4b8d29`](https://github.com/digitl-cloud/interloper/commit/c4b8d29c6461d9477b3c82bce58280172190fb0d))

- **app**: Size and align the assistant's mark
  ([`1c0a6c9`](https://github.com/digitl-cloud/interloper/commit/1c0a6c9d7207247efe38462a8d716268d0b73cad))

- **app**: The panel creates a conversation on the first message
  ([`098060f`](https://github.com/digitl-cloud/interloper/commit/098060f9c3435db06f24a090466b6c67873276c7))

- **db**: Number the conversations migration after hook_cursors
  ([`b159f30`](https://github.com/digitl-cloud/interloper/commit/b159f30c5e4cddcf8decca6ecd3aca9802f3dcd7))

- **db**: Retry a run stack from its latest attempt
  ([`e8f8a9e`](https://github.com/digitl-cloud/interloper/commit/e8f8a9e1961853aeb6659f953cfc0dc437ed7c06))

### Documentation

- Record the pydantic-ai agent design
  ([`89fd4ad`](https://github.com/digitl-cloud/interloper/commit/89fd4ad949ca33b20806aa4938fafa7e608fa9c9))

### Features

- **agent**: Run the assistant on pydantic-ai, served as conversations
  ([`2fb0cf3`](https://github.com/digitl-cloud/interloper/commit/2fb0cf3036e8623ab9b9c65b84ff2eb672e2f693))

- **app**: Chat with the assistant over the AI SDK
  ([`977e686`](https://github.com/digitl-cloud/interloper/commit/977e6865c995a651fb5045836d10b9464b54e5fb))

- **app**: Fold a turn's steps behind one row
  ([`81dd04a`](https://github.com/digitl-cloud/interloper/commit/81dd04ac15d0c65edab864015954fcd5eb0c4a5b))

- **app**: The dot matrix marks a turn at work
  ([`aae4e74`](https://github.com/digitl-cloud/interloper/commit/aae4e74a7b0e425a30fe72c17b602a8a9dfd916e))

- **app**: The panel resumes the latest conversation
  ([`c2c29e4`](https://github.com/digitl-cloud/interloper/commit/c2c29e4a6c5b203969a7928ccbe66aa50aaf090e))

- **db**: Add conversations
  ([`1cca015`](https://github.com/digitl-cloud/interloper/commit/1cca015cd420e25b590590de08e69ff6411e2964))

### Refactoring

- Move from httpx to httpx2
  ([`58f20da`](https://github.com/digitl-cloud/interloper/commit/58f20daea149d79539b05126437beaf199d9c75e))

- **toolkit**: One tool table for the agent and the MCP server
  ([`4d7141e`](https://github.com/digitl-cloud/interloper/commit/4d7141e57a38c866f8a927be7e5ad5989acdbdb5))

### Breaking Changes

- RESTClient and AsyncRESTClient subclass httpx2 clients. Pass httpx2 Auth and transport objects
  (httpx ones raise TypeError), and catch httpx2 exceptions: `except httpx.HTTPStatusError` no
  longer matches.


## v0.90.0 (2026-09-30)

### Features

- Link hook notifications back to the run or backfill in the app
  ([`3d2d0ae`](https://github.com/digitl-cloud/interloper/commit/3d2d0ae40aee8b8af4d40e66e82ad568dcde3d5a))


## v0.89.0 (2026-09-29)

### Bug Fixes

- **db**: Keep component listings in creation order
  ([`9f8c688`](https://github.com/digitl-cloud/interloper/commit/9f8c688fd8138243b6ad03baa681a539ee71e0ef))

- **db**: Require a component's non-optional relations at save time
  ([`9fb9cc5`](https://github.com/digitl-cloud/interloper/commit/9fb9cc5ba0312afc9f6089b73a2c4245bdf42ced))

- **toolkit**: Read failure events in the database and drop the hidden caps
  ([`b55ebfe`](https://github.com/digitl-cloud/interloper/commit/b55ebfe15c2beca77d9ff7480cc371c7f6ef77f3))

- **toolkit**: Scope id lookups and write paths to the caller's org
  ([`40351f9`](https://github.com/digitl-cloud/interloper/commit/40351f9ff01de01c5d9e97cd2ac641610c3f6c68))

### Documentation

- Spec backfill hook events
  ([`46b2e96`](https://github.com/digitl-cloud/interloper/commit/46b2e966a7f028d300a67f8867a53c69905af5cb))

### Features

- **api**: Add the app's public URL as server.external_url
  ([`5a20a90`](https://github.com/digitl-cloud/interloper/commit/5a20a905228fb7ff684013964171fae6c149a633))

- **app**: Open the connection wizard from a deep link
  ([`13535e0`](https://github.com/digitl-cloud/interloper/commit/13535e03a94757139ad25ef1f7ca7c54b24c05cd))

- **core**: Let hooks observe a backfill's verdict
  ([`dd0ed9a`](https://github.com/digitl-cloud/interloper/commit/dd0ed9a94445e671c178e335081a89e6a96d59d4))

- **db**: A delivery cursor for the hook evaluator, and a terminal guard on completion
  ([`84351d1`](https://github.com/digitl-cloud/interloper/commit/84351d14aac05479d66103a2ea1c631e56ef7a89))

- **db**: Add error, interval and coverage queries and the events error index
  ([`a993b97`](https://github.com/digitl-cloud/interloper/commit/a993b97c870e6d8535d56554904d891a4a5df8c0))

- **mcp**: Register the write tools behind the editor role, with annotations
  ([`ec9365b`](https://github.com/digitl-cloud/interloper/commit/ec9365b09e0d37ade32de303c0422182a3432e65))

- **scheduler**: Fire hooks on backfill verdicts, swept by the delivery cursor
  ([`1501fab`](https://github.com/digitl-cloud/interloper/commit/1501fab88576d6474fd60af9bd72c0de2bb0264d))

- **toolkit**: Add error_breakdown, run_stats, asset_coverage and backfill_timeline
  ([`2d1534f`](https://github.com/digitl-cloud/interloper/commit/2d1534f8de79f606a3444343a82dbcef18bee5df))

- **toolkit**: Add retry_run and cancel_backfill
  ([`d889562`](https://github.com/digitl-cloud/interloper/commit/d8895621d6d8b5af9b3076e8915c6c0d511a976e))

- **toolkit**: Carry the caller's role and gate writes on it
  ([`bf7c3ec`](https://github.com/digitl-cloud/interloper/commit/bf7c3ec444179c4ecd6313e05e6b3722d0e3ef6d))

- **toolkit**: Return the app's setup link from request_connection_setup
  ([`629a975`](https://github.com/digitl-cloud/interloper/commit/629a975b6171584bccabed9be680457b2a374acd))

### Refactoring

- Scope id lookups in the store getters, not on ToolkitContext
  ([`5b7f7fb`](https://github.com/digitl-cloud/interloper/commit/5b7f7fb13235afd4388b4df3379283cefa4e0e2d))

- **db**: Fold run intervals into the run listing
  ([`2f7d04c`](https://github.com/digitl-cloud/interloper/commit/2f7d04c5f05e718d3f24eb43070bd79781e3c27c))

- **toolkit**: Mirror the tests to the module layout
  ([`da14152`](https://github.com/digitl-cloud/interloper/commit/da14152c4d03f259072066146e845cd28dfe48c9))

- **toolkit**: Move clip into a utils module
  ([`d05dc5d`](https://github.com/digitl-cloud/interloper/commit/d05dc5d6ac6aec08fe0ea36f1e3a84f9bbf39622))

- **toolkit**: Move the write tools out of the agent
  ([`ddacbad`](https://github.com/digitl-cloud/interloper/commit/ddacbad9480145699add873c100a065009eb9594))

### Testing

- **db**: Cover the investigation store queries
  ([`6d9f285`](https://github.com/digitl-cloud/interloper/commit/6d9f285c7ee3c09635af8882584315e1b465aab7))

- **scheduler**: Cover the evaluator's claim check and backfill guards
  ([`a59c4ad`](https://github.com/digitl-cloud/interloper/commit/a59c4adf9f8788a85add4406cdf80b4e669f5976))

### Breaking Changes

- **mcp**: The server is no longer read-only. A personal access token minted for an editor or admin
  can change the organisation's collection and schedule through MCP.


## v0.88.0 (2026-09-29)

### Features

- **api**: Report each backfill's partitions by status
  ([`5d77b27`](https://github.com/digitl-cloud/interloper/commit/5d77b27f95e03a28a1db7048ebc23ca0eb44eadb))

- **app**: Draw backfill progress, filter runs and backfills by status, spin an executing badge
  ([`e9cc55c`](https://github.com/digitl-cloud/interloper/commit/e9cc55c64cd9b88f4b17af784e186438dee6bcfa))


## v0.87.0 (2026-09-29)

### Documentation

- Spec and plan backfill concurrency
  ([`066dbf0`](https://github.com/digitl-cloud/interloper/commit/066dbf0d7dd96ab500a88cc91139d0cd3a3de3ef))

### Features

- **core**: Declare a cron job's backfill concurrency
  ([`050c834`](https://github.com/digitl-cloud/interloper/commit/050c83486b07240dfd8219d8cede8901cc7d4ffd))

- **db**: Fan a backfill's runs out through one function, counting dispatched runs as in flight
  ([`a142423`](https://github.com/digitl-cloud/interloper/commit/a142423146f42f3318272ac032217acd4fd1a54e))

- **scheduler**: Gate a cron job's firing by its concurrency
  ([`19e7371`](https://github.com/digitl-cloud/interloper/commit/19e7371a47d30d9c1b0890f228c3b30f6632c724))


## v0.86.0 (2026-09-29)

### Bug Fixes

- **app**: Label source type group members as sources, not accounts
  ([`98c0b11`](https://github.com/digitl-cloud/interloper/commit/98c0b11f540b0b066b2a3861108e29228739c93b))

### Features

- Order component forms, group them into sections, and edit retry policies
  ([`3541135`](https://github.com/digitl-cloud/interloper/commit/35411351d665ce935093430f03d35aef9e711cb5))


## v0.85.0 (2026-09-28)

### Code Style

- **app**: Drop attribute-level comments from the run type
  ([`e8dde36`](https://github.com/digitl-cloud/interloper/commit/e8dde3632ce3e66b6f503ff3cce2bd9d0a44a8a8))

### Documentation

- Spec the retry system and its prerequisite
  ([`15ceb2c`](https://github.com/digitl-cloud/interloper/commit/15ceb2c27f9f1267e69f1beda11393a73a3a6075))

### Features

- **api**: List runs by stack
  ([`4e95e46`](https://github.com/digitl-cloud/interloper/commit/4e95e46a8bed0d15ec84348aed567255504edb10))

- **api**: Report each run's execution counts by status
  ([`559b1c1`](https://github.com/digitl-cloud/interloper/commit/559b1c146938ccf9549f2002e7a7ad2edde534a2))

- **app**: Lift a graph node on hover
  ([`a07ed96`](https://github.com/digitl-cloud/interloper/commit/a07ed96a5efb009783af2ec73cb0e5748270af12))

- **app**: Show run attempts as stacks and redesign the run page
  ([`c6b1bd9`](https://github.com/digitl-cloud/interloper/commit/c6b1bd96e0a50a5d5e7988d4b85fb4b0084d7e2d))

- **core**: Retry a failed operation in place
  ([`0df4cb9`](https://github.com/digitl-cloud/interloper/commit/0df4cb97c503e2c3f127e2dfbe2fec0beb0e6c30))

- **db**: Retry a failed run, and report the stack's verdict
  ([`a9d4061`](https://github.com/digitl-cloud/interloper/commit/a9d406182f019bab8f1d95ad97b22b675931b24d))

### Refactoring

- An operation is enabled, not materializable
  ([`2bf1c64`](https://github.com/digitl-cloud/interloper/commit/2bf1c6462ea023fa01e798d75ef2da28c2b45454))

- **core**: Make an operation a component
  ([`bee28c8`](https://github.com/digitl-cloud/interloper/commit/bee28c8969814c8bfea95d61766ef6f0116d4426))

- **core**: Name the owner's id parent_id in the event stream
  ([`f15fe03`](https://github.com/digitl-cloud/interloper/commit/f15fe0355540d182a0ddae367628f8fc8f1abcbf))

- **core**: Read a node's owner as its parent, not its source
  ([`5470695`](https://github.com/digitl-cloud/interloper/commit/547069537293855a9abf7fa13c7a6f53a348c64b))

### Testing

- **core**: Cover replaying retried attempts on the flush path
  ([`44ba034`](https://github.com/digitl-cloud/interloper/commit/44ba034aa8d42e02f115ff30e1d41439fa381330))

- **core**: Make the cross-process retry test start-method agnostic
  ([`5b2ffc5`](https://github.com/digitl-cloud/interloper/commit/5b2ffc5d06892ab536b80255b2a5fbc13bbec0b3))


## v0.84.1 (2026-09-17)

### Code Style

- **app**: Name and discriminator share a line in component tables
  ([`ee953d3`](https://github.com/digitl-cloud/interloper/commit/ee953d3845808e49381c3afcd02f47ba7bf098bb))


## v0.84.0 (2026-09-17)

### Bug Fixes

- **app**: Sort run timeline assets by start time
  ([`9462ec3`](https://github.com/digitl-cloud/interloper/commit/9462ec30c1e549b978f2f09996ef646d76d885a9))

### Features

- Ship every image in a loaded and a slim variant
  ([`2264b7c`](https://github.com/digitl-cloud/interloper/commit/2264b7c75a843f92ee326ecc762ece10010b4aab))

### Breaking Changes

- The interloper-worker image is now interloper-core, and the


## v0.83.0 (2026-09-16)

### Bug Fixes

- **assets**: Partition the TikTok reports on TikTok's own stat_time_day
  ([`b9fb088`](https://github.com/digitl-cloud/interloper/commit/b9fb08825b2fccd272cd17255b790fe3189b57b1))

### Chores

- **core**: Todo comment
  ([`65888b8`](https://github.com/digitl-cloud/interloper/commit/65888b8283ca2f12ed1b0eafa4f76304b27a5dc0))

### Documentation

- **assets**: Write down how an asset mirrors its vendor response
  ([`714e53a`](https://github.com/digitl-cloud/interloper/commit/714e53ab1a16417233e85085bbec7ebbd9e191fe))

### Features

- List the components collection by owner
  ([`e63cff8`](https://github.com/digitl-cloud/interloper/commit/e63cff80e1ef75b3c8cc7193416dabaa63d9e76b))

### Breaking Changes

- `GET /components` lists root components only. Owned assets arrive under their owner's `children`
  instead of also appearing as top-level rows, and `?kind=asset` returns standalone assets alone.
  The embedded `relations` entries gain `dst_key` and `dst_name`.

- **assets**: The report tables' partition column changes from date to stat_time_day and the date
  column is gone. BigQuery cannot repartition a table in place: drop and recreate the tiktok_ads
  report tables (or migrate them) before the first load with this version.


## v0.82.1 (2026-09-16)

### Bug Fixes

- **app**: Cap the graph's card stacks at three
  ([`31579d5`](https://github.com/digitl-cloud/interloper/commit/31579d5661f42c37277aa285582cd0ee892e87b8))

### Code Style

- **app**: One identifier chip for discriminators everywhere
  ([`84e68e4`](https://github.com/digitl-cloud/interloper/commit/84e68e4892e42630a632d953a296910b00f4885e))

- **app**: Tighter data table rows
  ([`af51b63`](https://github.com/digitl-cloud/interloper/commit/af51b6393fe474c3533481ab409fde42ff43eec3))


## v0.82.0 (2026-09-16)

### Features

- Badge execution status on the jobs table and the timeline
  ([`66ec8d6`](https://github.com/digitl-cloud/interloper/commit/66ec8d6aae06ef80a20f2c24e5c54319d6aabb8f))

- **assets**: Partition the Amazon vendor forecast by generation date
  ([`853e54a`](https://github.com/digitl-cloud/interloper/commit/853e54a5b8d4084e7202c8721e7169fdc440f82e))


## v0.81.1 (2026-09-16)


## v0.81.0 (2026-09-16)

### Features

- Surface source identifiers and redesign the graph
  ([`e3ed286`](https://github.com/digitl-cloud/Interloper/commit/e3ed286fd5b2f586753a8b1efcaa912bdaae91af))


## v0.80.0 (2026-09-16)

### Bug Fixes

- **assets**: Type Amazon Ads count metrics as integers
  ([`f7a46ee`](https://github.com/digitl-cloud/Interloper/commit/f7a46ee0d74866d1d0811fe8e98ab6ffa7a35183))

### Chores

- **ci**: Drop the inline comment on keep_files
  ([`e6a14c2`](https://github.com/digitl-cloud/Interloper/commit/e6a14c2d970191a9a75e0d4f3d0aa0fdf7ad2f6e))

- **ci**: Prune stale files from the published docs site
  ([`c4553fb`](https://github.com/digitl-cloud/Interloper/commit/c4553fbbfb500bc5c3daca2bd6feaca9b0fc9430))

### Documentation

- The Helm chart index is gone, stop describing it as live
  ([`9d5a641`](https://github.com/digitl-cloud/Interloper/commit/9d5a641219969e9d9d026a22e6df824ca711c6ef))

### Breaking Changes

- **assets**: Existing BigQuery `amazon_ads` tables carry FLOAT64 columns for these metrics and
  BigQuery cannot change a column type in place. Drop and recreate those tables (or migrate them)
  before the first load with this version.


## v0.79.2 (2026-09-15)

### Chores

- **app**: Settle the work trail on "Thought for" alone
  ([`ba16e63`](https://github.com/digitl-cloud/Interloper/commit/ba16e63eefc92386fe8f2d41cd1ca92f21947048))

- **ci**: Publish the Helm chart to GHCR as an OCI artifact
  ([`9d5e184`](https://github.com/digitl-cloud/Interloper/commit/9d5e184bf1cb952fab8db30f4a318cdfc82bc47f))

### Documentation

- Keep deployment tooling out of the release guide
  ([`b3bd967`](https://github.com/digitl-cloud/Interloper/commit/b3bd967634e93f50b9bff0ffb63ddecc6400a69a))

- **mcp**: Describe the deployment gap without naming our tooling
  ([`76925cd`](https://github.com/digitl-cloud/Interloper/commit/76925cd3ac5488e388a445ef7a486c32a5f91dbd))

### Features

- **agent**: Show the model's thought summary while a turn runs
  ([`4501ec6`](https://github.com/digitl-cloud/Interloper/commit/4501ec66794c19c43671aadb9961fc6d21040633))

- **app**: Adopt the Nuxt UI chat template's thinking indicator
  ([`6693942`](https://github.com/digitl-cloud/Interloper/commit/6693942d5d9167382e42c8a5e1630bc93401c17b))

- **app**: Collapse the whole work trail behind one row
  ([`2a93f20`](https://github.com/digitl-cloud/Interloper/commit/2a93f20a73bf2df44f050289ae218cd94668d570))

- **app**: Fold the agent's work trail into a summary row
  ([`f0e033e`](https://github.com/digitl-cloud/Interloper/commit/f0e033e9439ff486ed920ded0504515e8cf31dae))

- **app**: Fold the steps into the thought summary
  ([`cb1973f`](https://github.com/digitl-cloud/Interloper/commit/cb1973f8cc45763ea63a3d244c4762b5a8940670))

- **app**: Make the agent's work trail its own progress indicator
  ([`4b962d9`](https://github.com/digitl-cloud/Interloper/commit/4b962d9e148a3d2cba093bdb3634f13b85d2ecc3))

- **app**: Name the running step on the folded work trail
  ([`91a55a4`](https://github.com/digitl-cloud/Interloper/commit/91a55a440861701abbdd932603c0f03cf424e2df))

- **app**: Show the agent's tool calls and handovers while it works
  ([`ff92c13`](https://github.com/digitl-cloud/Interloper/commit/ff92c13f659ad8f5504c221b0410c4943baef09e))

### Refactoring

- **app**: Let the chat components do the work they were built for
  ([`3320866`](https://github.com/digitl-cloud/Interloper/commit/3320866d6ebf377a88e21790d8571543e0414ce3))


## v0.79.1 (2026-09-15)

### Bug Fixes

- **app**: Sort table columns on the values they display
  ([`7c879b4`](https://github.com/digitl-cloud/Interloper/commit/7c879b455b531e9486ab582c2625f3f5a850f399))

### Chores

- **app**: Increase datatable page size to 50
  ([`8244719`](https://github.com/digitl-cloud/Interloper/commit/82447196d41ff65ce1a276c39bcc52f36d73c164))

- **app**: Jobs table shows the enabled switch last
  ([`c315395`](https://github.com/digitl-cloud/Interloper/commit/c315395a2ddf041b0e52c6ddbccd35c6bab87de0))


## v0.79.0 (2026-09-15)

### Bug Fixes

- **google-cloud**: BigQuery loads may add the columns a declared schema gained
  ([`6603a49`](https://github.com/digitl-cloud/interloper/commit/6603a490b760a8c13439142ad835b492eb2d1f37))

### Chores

- **db**: Fold the migration chain to the fresh-provisioning bootstrap
  ([`8d9852c`](https://github.com/digitl-cloud/interloper/commit/8d9852cb351323f13c8acf9b2e4ce90a24b759ee))

### Features

- **app**: Backfills table filters by target and hides single partitions
  ([`047380d`](https://github.com/digitl-cloud/interloper/commit/047380deec54704fe2dc317c7c43bdb353b55375))

- **app**: List tables fill the panel with a ruled footer; filters sit right
  ([`68ad098`](https://github.com/digitl-cloud/interloper/commit/68ad0984ef89e7200588f34f1d4d4093975b88be))

- **assets**: Align Facebook AdsStats action columns with CampaignsStats
  ([`e650928`](https://github.com/digitl-cloud/interloper/commit/e650928bc01bdeb0148fe6c25d5b15fd61273050))

### Breaking Changes

- **db**: Interloper db upgrade no longer carries a database forward from a release before this one.
  Every live database is stamped past the new head and must be re-stamped before the new image
  rolls: UPDATE alembic_version SET version_num = '003'.


## v0.78.0 (2026-09-14)

### Bug Fixes

- **app**: Delete preview follows on_delete alone, matching the store
  ([`38bfbde`](https://github.com/digitl-cloud/interloper/commit/38bfbde0aeaa4e024257c5a0161192184808a5f2))

- **app**: Section the connection details form
  ([`963c714`](https://github.com/digitl-cloud/interloper/commit/963c714e1065c4e48b9da012c2566dac614c1859))

- **app**: The graph repoints a single-valued upstream; cross-source wiring reports failures
  ([`b1b43d6`](https://github.com/digitl-cloud/interloper/commit/b1b43d6c23b24d83b9d570b9da5589e19ceeef25))

- **assets**: The matcher manifest no longer redeclares the job's destination; a test loads it
  ([`803a45f`](https://github.com/digitl-cloud/interloper/commit/803a45f82882973ccb144c6452e627ed746b13f0))

- **assets**: The matcher reads campaign id and name across connector schemas
  ([`48c5c5d`](https://github.com/digitl-cloud/interloper/commit/48c5c5dbc53747d1cb9bfcc50a67204026ac33a3))

- **core**: A missing CSV scope is DataNotFoundError, so upstream legs arrive as None
  ([`a836275`](https://github.com/digitl-cloud/interloper/commit/a83627553a8ce1256c70586f386189b696473fc5))

- **core**: A missing file-destination scope is DataNotFoundError
  ([`2b0eacc`](https://github.com/digitl-cloud/interloper/commit/2b0eacce144c0c649db69298c1db4fa5332ad75a))

- **core**: An optional inferred upstream detaches when its target is deleted
  ([`08cd0e5`](https://github.com/digitl-cloud/interloper/commit/08cd0e54f8004a5fcff9fbf55e1eb0129ad22477))

- **core**: Fetch-provider validation handles kind-declared relations; name replaces slot
  ([`398137d`](https://github.com/digitl-cloud/interloper/commit/398137df654dbf43bf81ab97fc06c9d3fe90124e))

- **core**: Id-based trickle detection on copies; forbid unknown Relation kwargs; reject uncollected
  Component annotations
  ([`3620dd8`](https://github.com/digitl-cloud/interloper/commit/3620dd82c0a42728d6521f0277b572cae9f329cd))

- **core**: One write path for bindings; assignment trickles and single relations repoint
  ([`8144955`](https://github.com/digitl-cloud/interloper/commit/81449555940f70cbadf2a5132f6209b5102bc22e))

- **core**: Read upstream data from the configured default destination
  ([`9a06d08`](https://github.com/digitl-cloud/interloper/commit/9a06d086c6ad4c3c30fe6b48dfd9925579e1ac96))

- **core**: Reject several upstreams on a single-valued slot
  ([`b35e46f`](https://github.com/digitl-cloud/interloper/commit/b35e46f19179ca6266deecb31befc20a926bc732))

- **core**: Skip an optional upstream that is absent from the DAG instead of raising KeyError
  ([`a750f73`](https://github.com/digitl-cloud/interloper/commit/a750f7337f1b6d9302dd5d79d2d6f2a58f576328))

- **db**: A drifted child surfaces as ComponentDriftError; single-relation duplicates and drift are
  tested
  ([`a126762`](https://github.com/digitl-cloud/interloper/commit/a126762110eb65302ff92ae37bad75150d12132d))

- **db**: On_delete alone decides whether a referrer blocks a delete
  ([`cd07cbb`](https://github.com/digitl-cloud/interloper/commit/cd07cbb8492c71107c7dbbddbb6504df0ce8c33d))

- **db**: Sibling rows come from Source.sibling_bindings; locks on every write; self-edge and
  cross-instance guards
  ([`b9284e7`](https://github.com/digitl-cloud/interloper/commit/b9284e77a5582596b743f766128655584f2bdda0))

- **db**: The relation store reads kinds, keys and local as properties
  ([`ec52ed4`](https://github.com/digitl-cloud/interloper/commit/ec52ed4adb85c4f25fc2bf15e062df00244f494f))

- **dev**: The seed binds the demo job target by relation name
  ([`01a1291`](https://github.com/digitl-cloud/interloper/commit/01a12916ad05ed2f6760189eca6ba5dc05d21661))

- **google-cloud**: A BigQuery table created by a concurrent run is not an error
  ([`e517712`](https://github.com/digitl-cloud/interloper/commit/e517712a963359c3275b242730075cbf516a559d))

- **realtime**: Run and backfill notifications carry the target's identity
  ([`15ce631`](https://github.com/digitl-cloud/interloper/commit/15ce63157453d33cc475b400e125cdd744cfb560))

### Chores

- **core**: Remove the unraised DependencyContractError and sweep retired names
  ([`d51fad6`](https://github.com/digitl-cloud/interloper/commit/d51fad648d69a364c59a8f228386d98e9c5096e3))

- **deps**: Upgrade every Python, frontend and tooling dependency
  ([`46a2ce1`](https://github.com/digitl-cloud/interloper/commit/46a2ce16a209acc66a9a6695362f133d5daddf15))

- **dev**: Add the campaign matcher to the dev catalog
  ([`e213fd6`](https://github.com/digitl-cloud/interloper/commit/e213fd6c863116c40752749fe761f33a496b2950))

- **platform**: Migration round trip verified; sweep retired names and em-dashes
  ([`e5fbf21`](https://github.com/digitl-cloud/interloper/commit/e5fbf21e1967b35320ae034f2354a160ea52fa09))

### Code Style

- **agent**: Drop the em-dashes from the collection agent's description
  ([`73e3a3d`](https://github.com/digitl-cloud/interloper/commit/73e3a3dba25a7ea5707b1952c98590e606ae8930))

- **core**: Drop the em-dash from the AssetIdentity docstring
  ([`f96ae5e`](https://github.com/digitl-cloud/interloper/commit/f96ae5e233729b691ac2de50be8d38fe0f3bdd83))

- **db**: Sort the relation store imports after the identity rename
  ([`c492386`](https://github.com/digitl-cloud/interloper/commit/c492386efe1d112d03a2bd66c80a079fb0432052))

### Documentation

- Assets read self.connection; upstreams are il.Upstream everywhere the docs show one
  ([`750c4fd`](https://github.com/digitl-cloud/interloper/commit/750c4fd0f8969012dd694b323973662f60af843a))

- Campaign matcher manifest and fan-in guide section
  ([`dc21e3e`](https://github.com/digitl-cloud/interloper/commit/dc21e3ef038c8f9f1c1c05d780610d183f7debc9))

- Describe the Relation model, annotation and explicit forms, and spec references
  ([`cb99538`](https://github.com/digitl-cloud/interloper/commit/cb995381a2335f3cc1b17fe9d00e4248c53bed56))

- Document depends_on, il.Dependency, upstreams and DAG resolution of declared keys
  ([`996b511`](https://github.com/digitl-cloud/interloper/commit/996b5110b702290d8ce2a920c522dbc8103516a9))

- Drop an em-dash and complete the DependencyContractError docstring
  ([`a9e709b`](https://github.com/digitl-cloud/interloper/commit/a9e709b92cd8bb60083e6d3d3681e7efcb6d6755))

- Manifest examples stop redeclaring what cascades; the specs example is valid YAML
  ([`cf9776f`](https://github.com/digitl-cloud/interloper/commit/cf9776f256dddc05b6005727cc9ab6ee2167c6ca))

- State that missing upstream data yields None for every slot and name the ambiguity error
  ([`119473a`](https://github.com/digitl-cloud/interloper/commit/119473ad5280c217aa574f1e6f78ba49213bb89d))

- State when an upstream leg is None and refresh stale dependency names
  ([`427d5c5`](https://github.com/digitl-cloud/interloper/commit/427d5c5a14b16c10adc587825fd1048c2a59531e))

- The spec guide manifest parses; fan-in section without the duplicate block
  ([`c4f3632`](https://github.com/digitl-cloud/interloper/commit/c4f3632cc31f38ac0d7e83e29e0603c223862b54))

- Writing a kind, step by step; the decorator section follows the engine
  ([`5143bb0`](https://github.com/digitl-cloud/interloper/commit/5143bb022ff546575fd3f87e3bf5879c8043df58))

- **core**: Docstring corrections parked from the phase 1 review
  ([`3a9dca3`](https://github.com/digitl-cloud/interloper/commit/3a9dca3c459648eadf2b509257b43a71c7305374))

### Features

- Filter runs by their target's kind, type and name
  ([`6497839`](https://github.com/digitl-cloud/interloper/commit/64978398124a58d69d2611968118751dd51d102d))

- Rename the asset-to-asset relation to upstream and its wiring field to upstreams
  ([`7117432`](https://github.com/digitl-cloud/interloper/commit/71174326d723f3f441a363b3ae34210bbdcd777c))

- **agent**: Bind source connections and destinations by relation name
  ([`ceb04a6`](https://github.com/digitl-cloud/interloper/commit/ceb04a6867aa6c005f74ee0645add8ccc1a4a64e))

- **agent**: Expose bind_relation and unbind_relation on the collection agent
  ([`8722d78`](https://github.com/digitl-cloud/interloper/commit/8722d78339d55af9421c1c28bf997544d1c96a2c))

- **api**: Relations are addressed by name; org-wide list filters by kinds
  ([`71c0fe6`](https://github.com/digitl-cloud/interloper/commit/71c0fe6a082d2fe1187aaaef2b6a72db1aaab14f))

- **app**: Components and executions hubs with routed views
  ([`9a43d73`](https://github.com/digitl-cloud/interloper/commit/9a43d73c09964ced42b22c7c8363c3573492f513))

- **app**: Components store addresses relations by name
  ([`0461492`](https://github.com/digitl-cloud/interloper/commit/046149281967840fef00e8718e649d3df5c26e79))

- **app**: Graph pairs assets by relation name and key list
  ([`b52d06d`](https://github.com/digitl-cloud/interloper/commit/b52d06d8f943f12d102cc60cded8344abd011719))

- **app**: Relation types keyed by name; resource and upstream views derived by kind
  ([`06770af`](https://github.com/digitl-cloud/interloper/commit/06770afd798ea236e49e73c2325bf4044d7034bd))

- **app**: Tab strip flush under the navbar on tabbed pages
  ([`5b7efe1`](https://github.com/digitl-cloud/interloper/commit/5b7efe120938d63ca69a949e032bd3b6249d48da))

- **app**: Type and enabled filters on the entity pages
  ([`abe46ab`](https://github.com/digitl-cloud/interloper/commit/abe46ab12c22e4fd4364277543528c204ceac002))

- **app**: Wizard, asset select and pages bind relations by name; many-valued upstream picker
  ([`a5998dd`](https://github.com/digitl-cloud/interloper/commit/a5998ddaa9a873fdaca00d9b45f1368d42dd80ea))

- **assets**: Campaign matcher source with a many-valued wildcard upstream over every campaigns
  asset
  ([`f8dbeb7`](https://github.com/digitl-cloud/interloper/commit/f8dbeb7f861daacbe4aeed4c1cbd247f97bf349d))

- **assets**: Describe the campaign matcher's columns
  ([`38fabf3`](https://github.com/digitl-cloud/interloper/commit/38fabf37633f228e11733138c64596ffa2781fe6))

- **assets**: The campaign matcher matches: normalised keys, stable match ids, platform and account
  ([`f15de6c`](https://github.com/digitl-cloud/interloper/commit/f15de6c83c4303625252700072285e71443b7d96))

- **core**: Add the Relation primitive, ComponentIdentity and the Bound descriptor
  ([`43da1d8`](https://github.com/digitl-cloud/interloper/commit/43da1d8d30542c087eaa82ee2a5d9508ee9ec208))

- **core**: Assets infer relations from data() and inject bound instances and Upstream legs
  ([`9f9cdc4`](https://github.com/digitl-cloud/interloper/commit/9f9cdc4b019e48a00372d52f4c03ef760c7d540b))

- **core**: Component declares and binds relations through one Relation map
  ([`977cf22`](https://github.com/digitl-cloud/interloper/commit/977cf2200e048414df73f6c060196d8c7670f214))

- **core**: DAG edges from bound relations; bound upstreams outside the run join read-only
  ([`dc0808f`](https://github.com/digitl-cloud/interloper/commit/dc0808f57f54754b0d05c42d00036a88e178417b))

- **core**: Declare upstreams with depends_on and wire them as lists
  ([`090de31`](https://github.com/digitl-cloud/interloper/commit/090de311105e0a43477dcf392f759ab41960a5c7))

- **core**: Kinds declare anchor relations; sources bind siblings and trickle
  ([`cacb052`](https://github.com/digitl-cloud/interloper/commit/cacb0520569dfad0a5336982cd9fb3ca578dde41))

- **core**: Manifests are to_spec() output; parented targets serialise as references
  ([`f0ab20d`](https://github.com/digitl-cloud/interloper/commit/f0ab20df49880d6b964750dfd6f7a639f91377a7))

- **core**: Match upstream keys through AssetIdentity.satisfies with a source wildcard
  ([`d8b234f`](https://github.com/digitl-cloud/interloper/commit/d8b234f8599411d21b782b12576f4174a9217b66))

- **core**: On_rebind is the public hook for a binding change; unbind shares the write path
  ([`d94b142`](https://github.com/digitl-cloud/interloper/commit/d94b142be8751eea74b9d9dff1f9e5c8ba62c1ac))

- **core**: One decorator engine with three channels; destinations= becomes relations=
  ([`5a772ea`](https://github.com/digitl-cloud/interloper/commit/5a772ea55c72b6f433c67426f37dc02cd3911b07))

- **core**: Read every upstream slot through one path, missing legs as None
  ([`90fa530`](https://github.com/digitl-cloud/interloper/commit/90fa530ecc4cc0dcc13cfa8d768d6128de58881e))

- **core**: Rename RelationSlot to Dependency with optional and many flags
  ([`b88a3f7`](https://github.com/digitl-cloud/interloper/commit/b88a3f7340897c714fec25471d595dbb15f5262a))

- **core**: Require equal partition granularity across upstream edges
  ([`3de8acb`](https://github.com/digitl-cloud/interloper/commit/3de8acb4e0d6d26ba578523ac7c22dc91303e659))

- **core**: Resolve declared upstreams in the DAG and check the whole contract at build
  ([`f1a8085`](https://github.com/digitl-cloud/interloper/commit/f1a808598a60dc2f214755884cb2bc4658841676))

- **core**: Trickle, defaults, relation validation and definition on Component
  ([`9226b81`](https://github.com/digitl-cloud/interloper/commit/9226b8153b53f2a38a15c89743830138523f1996))

- **db**: Component store reads relations by name; guards through on_delete
  ([`8c297c0`](https://github.com/digitl-cloud/interloper/commit/8c297c00004b70ea489be66eadacb1fc3582db13))

- **db**: Hydrate relations by name; parented targets become references resolved through the store
  ([`2b242b0`](https://github.com/digitl-cloud/interloper/commit/2b242b072d1dbd8e6be8318a5c55ac5f3fd7c00a))

- **db**: Key component relations by name; rewrite migration 017
  ([`867e3e1`](https://github.com/digitl-cloud/interloper/commit/867e3e1811a6fd947e96e33eefaca2447a5942aa))

- **db**: RelationStore binds by name through Relation.accepts
  ([`815d84f`](https://github.com/digitl-cloud/interloper/commit/815d84fa7bf6e44cc1d4282635054fb5f224e37f))

- **toolkit**: Lineage by asset kinds; generic bind_relation and unbind_relation tools
  ([`961b904`](https://github.com/digitl-cloud/interloper/commit/961b904fb03599c0d946da9ab831e854b95e1740))

### Refactoring

- **app**: Name the resource wizard steps and fetch providers after relations
  ([`f31172a`](https://github.com/digitl-cloud/interloper/commit/f31172ad320c83a256be1bed3d49d4c956ab27fd))

- **app**: Resource refs by dst_kind; clean the relation type comments and dead fields
  ([`fa3b8de`](https://github.com/digitl-cloud/interloper/commit/fa3b8dedab17690923b55974ea79313c1eb64487))

- **assets**: Campaign_matches drops source_key and source_id; descriptions read as product copy
  ([`8cd2f09`](https://github.com/digitl-cloud/interloper/commit/8cd2f0953bc82f64128132940ec2b88f99f7ebbb))

- **assets**: Declare connections by annotation and upstreams as il.Upstream
  ([`d11f609`](https://github.com/digitl-cloud/interloper/commit/d11f6095f473ea13e2399ea60aedd5b6ad42f1b7))

- **assets**: Source-owned assets read self.connection instead of redeclaring it
  ([`d4476dc`](https://github.com/digitl-cloud/interloper/commit/d4476dc8bac2b0c1b38480fd0256b841ea19edcb))

- **core**: A database backend writes insert, delete, select and count in its dialect; reads are
  native
  ([`fc74b95`](https://github.com/digitl-cloud/interloper/commit/fc74b95960bbf1dbc773c4d613ddd30892f66083))

- **core**: A table type is one class; Conformer folds into Representation
  ([`9f1bffb`](https://github.com/digitl-cloud/interloper/commit/9f1bffb7a6ce3dfd015f3279042aace28d49a008))

- **core**: Assets unwrap their return shapes once; Representation.of raises for unmatched data
  ([`07f7dc9`](https://github.com/digitl-cloud/interloper/commit/07f7dc997d7dcae216b771a8d85778905d80f2f0))

- **core**: Component reads top-down
  ([`aaea169`](https://github.com/digitl-cloud/interloper/commit/aaea169b95dbb11b6447487e753e84798a59a8fb))

- **core**: Definitions are built once, in Component.definition
  ([`885cd4a`](https://github.com/digitl-cloud/interloper/commit/885cd4a2c653b00fac843c790c0748ef75bc00da))

- **core**: Destination stores one partition at a time; PartitionedDestination folds into it
  ([`11c8427`](https://github.com/digitl-cloud/interloper/commit/11c84272669f6d67b0c87c16f4bcd42f08f799a7))

- **core**: Drop _data_fn and _defer_validation from the component surface
  ([`ce2a43e`](https://github.com/digitl-cloud/interloper/commit/ce2a43eb55cc4ea7169b36217f0d2a0fae7c8bad))

- **core**: Drop the unused public methods from the component surface
  ([`f733a72`](https://github.com/digitl-cloud/interloper/commit/f733a72b34f6edead283fa9459a41a42ca3ef139))

- **core**: One conform pass; strategies are RECONCILE and STRICT
  ([`0d38be5`](https://github.com/digitl-cloud/interloper/commit/0d38be5d6bce7217bddd76a8d032ff3102e22630))

- **core**: One SerializationContext for writing and reading a manifest; kinds own no serialisation
  ([`7b482e2`](https://github.com/digitl-cloud/interloper/commit/7b482e2714e3021052236d1e28c3405d92c80319))

- **core**: Reconstruction keeps its own state in a Document; Component drops the reference helpers
  ([`9f88818`](https://github.com/digitl-cloud/interloper/commit/9f888185715192b1dad4385697617895459aa7ca))

- **core**: Relation completeness is checked where the graph is whole, not in __init__
  ([`9f81dd5`](https://github.com/digitl-cloud/interloper/commit/9f81dd5f432cdbc36c54b1337901650cfe56835a))

- **core**: Relation reads as a declaration: kinds and keys are properties, local, has_fallback
  ([`de6d687`](https://github.com/digitl-cloud/interloper/commit/de6d6873112c11798b31d1743b7ce05f4bcdddec))

- **core**: Relation.name and Relation.target are derived, not declared
  ([`67cc0fd`](https://github.com/digitl-cloud/interloper/commit/67cc0fd6e18cfdff67a68b285daf29c99e6998cd))

- **core**: Representation.of(data) returns a View bound to the data, with to(key) conversion
  ([`bb8bb60`](https://github.com/digitl-cloud/interloper/commit/bb8bb606236be4e66f96f19cb0b580dbfb9692aa))

- **core**: Source reads top-down; the hook body is the hook
  ([`c28576d`](https://github.com/digitl-cloud/interloper/commit/c28576d82489ce7575485ec91095fc71c0e93ee5))

- **core**: The relation collector is a class-creation internal, not API
  ([`078d062`](https://github.com/digitl-cloud/interloper/commit/078d06211141dbaad84fa7b85b9794323859cc4a))

- **core**: The three destination hooks are abstract
  ([`ffe4bdc`](https://github.com/digitl-cloud/interloper/commit/ffe4bdc87848dd8c827ad6b9f7ca99a3a1f0c591))

- **google-cloud**: BigQuery loads every representation through one DataFrame path
  ([`fc6aa88`](https://github.com/digitl-cloud/interloper/commit/fc6aa8844d9a4b27005f35bdce74390768c312fc))

- **google-cloud**: Drop dispose() from the BigQuery and GCS destinations
  ([`5d4ebbb`](https://github.com/digitl-cloud/interloper/commit/5d4ebbbb9daa3deddcc1355d727d7a0fc73b2c80))

- **google-cloud**: One type table for BigQuery, in standard SQL names
  ([`1ac036f`](https://github.com/digitl-cloud/interloper/commit/1ac036f05db4e4e0454af0e18011e333be65385a))

- **scheduler**: Hooks match on the watches relation; the DAG joins read-only upstreams
  ([`e5b6f7d`](https://github.com/digitl-cloud/interloper/commit/e5b6f7d32f9996101efb747bbd9e9fab53078f33))

### Testing

- **agent**: A source without connection relations rejects a connection
  ([`21b7631`](https://github.com/digitl-cloud/interloper/commit/21b7631866d29cb57305252d8dfa21b1de21afbd))

- **core**: Pin sibling wiring and optional inference under depends_on
  ([`308bd72`](https://github.com/digitl-cloud/interloper/commit/308bd7299ef97adf115af4a63a4efaa9155afd92))

- **db**: Hydration tests read bindings through the relation attributes
  ([`e0b0efc`](https://github.com/digitl-cloud/interloper/commit/e0b0efcbc4f32c32489c1567e90a68f8a4926680))


## v0.77.0 (2026-09-09)

### Features

- **chart**: Roll api, frontend and mcp without dropping requests
  ([`ff070d4`](https://github.com/digitl-cloud/interloper/commit/ff070d4483d021c917858615cc69770e82174ce8))

### Refactoring

- **chart**: Leave the drain duration to the ingress implementation
  ([`ea4150c`](https://github.com/digitl-cloud/interloper/commit/ea4150cbcef4783c1d3e3da1414ab6f25a1b41ef))

- **chart**: Leave the replica count to the deployment
  ([`dcee671`](https://github.com/digitl-cloud/interloper/commit/dcee671328001ce77f55c7dba32bffdcd22456d0))


## v0.76.0 (2026-09-07)

### Bug Fixes

- **app**: Colour canceled timeline placeholders amber
  ([`b2b651f`](https://github.com/digitl-cloud/interloper/commit/b2b651ffa1134e6921ce1b2385f660ca8dccb355))

- **core**: Make FileDestination partition-aware
  ([`0266d74`](https://github.com/digitl-cloud/interloper/commit/0266d74a8884f5838fae8b6ae5cdcde0cce84caa))

### Testing

- **api**: Raise interloper-api coverage from 74% to 99%
  ([`ddffe4b`](https://github.com/digitl-cloud/interloper/commit/ddffe4bf51518acba9fa9c5b305c69af1f0c4e00))

- **app**: Cover the static and source asset lookups
  ([`2bc6a8a`](https://github.com/digitl-cloud/interloper/commit/2bc6a8adef37c836d96f4ad2ae43079c8a8de431))

- **core**: Exercise the source decorator's normalizer parameter
  ([`3263f14`](https://github.com/digitl-cloud/interloper/commit/3263f143d0065e0c773a96c79e77074e7dc671b1))

- **core**: Raise interloper-core coverage from 82% to 99%
  ([`deb04d4`](https://github.com/digitl-cloud/interloper/commit/deb04d43e5df6c3a2fe77ab950ec37a7b39ed93a))

- **db**: Raise interloper-db coverage from 87% to 98%
  ([`dd529e0`](https://github.com/digitl-cloud/interloper/commit/dd529e0fbb8a7e8f735a37f54a735c25a6156bc1))

- **scheduler**: Raise interloper-scheduler coverage from 90% to 100%
  ([`5260b5b`](https://github.com/digitl-cloud/interloper/commit/5260b5b1dbbf47d7ff26b500b6f1ac1d3692395a))


## v0.75.0 (2026-09-04)

### Bug Fixes

- **app**: Render the timeline clock axis in the user's display timezone
  ([`6faf6e8`](https://github.com/digitl-cloud/interloper/commit/6faf6e8a6a6650e708b07b1c14daae9fcf496e30))

- **db**: Reschedule a job when its spec changes
  ([`562db49`](https://github.com/digitl-cloud/interloper/commit/562db499129339865c430d18268646aca770f61a))

### Chores

- Publish the documentation to GitHub Pages instead of a cluster image
  ([`f58a9f4`](https://github.com/digitl-cloud/interloper/commit/f58a9f48e0abcac12474c4c7d9b4d29abfbb0c85))

### Features

- Ship a Claude Code plugin with the interloper-source and interloper-run skills
  ([`c916200`](https://github.com/digitl-cloud/interloper/commit/c916200a6815b5eb36212607f3d6c0c3c75e0496))

- Show the httpx import the connection check needs
  ([`d0ddd0a`](https://github.com/digitl-cloud/interloper/commit/d0ddd0a43f5fcd5cebc5b581165dd2c79682ea93))

- **plugin**: Add the remaining user skills and correct the docs they exposed
  ([`193d211`](https://github.com/digitl-cloud/interloper/commit/193d2113abeccb672e8af3293c3726d86a7a436f))

### Breaking Changes

- The ghcr.io/digitl-cloud/interloper-docs image is no longer published. The Helm repository URL
  becomes https://docs.interloper.dev; the github.io URL keeps working through GitHub's redirect.


## v0.74.0 (2026-09-03)

### Bug Fixes

- **core**: Cancel never-submitted operations when a run ends early
  ([`b204f6c`](https://github.com/digitl-cloud/interloper/commit/b204f6c01c818af8a106448f8766fb699e7c0060))

- **core**: Exit cleanly when the runner preflight rejects the partition
  ([`455f969`](https://github.com/digitl-cloud/interloper/commit/455f96993bd6fac9c1230c6fd6de2da59dda4027))

- **core**: Give the operation duration histogram second-scaled buckets
  ([`33f14de`](https://github.com/digitl-cloud/interloper/commit/33f14de0cf627c627a63ade77f25733b59c3a1a7))

- **core**: Send the Bearer header from AsyncRESTClient
  ([`d94429a`](https://github.com/digitl-cloud/interloper/commit/d94429ac9e2011cc6c8b01f79b3d780de96505d0))

### Documentation

- Add the light/dark palette toggle, defaulting to the system preference
  ([`2f47d29`](https://github.com/digitl-cloud/interloper/commit/2f47d29c64e63764bfdbae97dac54a23298c63a0))

- Add the Web UI section with a screenshot tour and the definition pipeline
  ([`7cce1f0`](https://github.com/digitl-cloud/interloper/commit/7cce1f08f386bbe858d7e3c5fbcff98a0d35a7cc))

- Drop the FAQ page
  ([`2de722f`](https://github.com/digitl-cloud/interloper/commit/2de722f0f3d9971649276e59fc4cbc1f9c4edf72))

- Drop the landing page, Getting started is the site root
  ([`c356074`](https://github.com/digitl-cloud/interloper/commit/c3560742006da24861b290848811068902f45158))

- Make the README quick start a condensed, code-first walk through the framework
  ([`9f1c8fe`](https://github.com/digitl-cloud/interloper/commit/9f1c8fe79261f0b1c7eb61d4e22d3c587ffe339e))

- Rework the documentation site around interloper-core
  ([`5f4163c`](https://github.com/digitl-cloud/interloper/commit/5f4163c8e4fff60e3daff7d3e3b546b6c2d66e14))

- Rework the repository README
  ([`d1d59a0`](https://github.com/digitl-cloud/interloper/commit/d1d59a0b75b57ef250007a1efefdc17da2e6c323))

- Section the README quick start
  ([`2baaa27`](https://github.com/digitl-cloud/interloper/commit/2baaa2755173c0a1dbc59c59d8024ce4ed15bc2e))

- Switch the brand accent from emerald to the logo blue
  ([`3c55b91`](https://github.com/digitl-cloud/interloper/commit/3c55b91915aadbb6067ebf9d524f814e61cf401b))

- Use the node-tree icon as the site logo and favicon
  ([`7582566`](https://github.com/digitl-cloud/interloper/commit/7582566f9a62ca03d7fef8d288c32cb75e765c64))

- Use the theme's default colours for code blocks and inline code
  ([`edbc038`](https://github.com/digitl-cloud/interloper/commit/edbc0388b6af785728200c3a3a1c1a551bfeee9f))

### Features

- **core**: Let in-flight work finish on a fail-fast break
  ([`ee2f84e`](https://github.com/digitl-cloud/interloper/commit/ee2f84e96870519b6887c34652119a1b4ca63a8b))

### Refactoring

- **core**: Drop the unused method-asset marker
  ([`2ba46d0`](https://github.com/digitl-cloud/interloper/commit/2ba46d058015d61591a166d71dd8e95301d2d6b2))

### Breaking Changes

- **core**: A fail-fast break no longer interrupts running operations; they complete (or fail) on
  their own and are recorded as such.


## v0.73.0 (2026-09-02)

### Bug Fixes

- **app**: Make the drawer's gutter part of the scroll area
  ([`4b65628`](https://github.com/digitl-cloud/interloper/commit/4b656282805c895ccdc29a9d7c25de6e1d342f28))

- **core**: Make a configured catalog narrow to the enabled components
  ([`99816b9`](https://github.com/digitl-cloud/interloper/commit/99816b9910be2ff0ea0d0f9afac7cca6362f76e7))

### Chores

- Hold every package to the same ruff rules
  ([`5dfd5f3`](https://github.com/digitl-cloud/interloper/commit/5dfd5f37d2fa35a397f293024feedbe7d27eff84))


## v0.72.0 (2026-09-02)

### Bug Fixes

- **api**: Report an unreadable payload as a component status
  ([`ba361c2`](https://github.com/digitl-cloud/interloper/commit/ba361c292ab8dd340c5bca1b2667a662e7cc590e))

- **app**: Pin the drawer header and footer while the body scrolls
  ([`b502c4f`](https://github.com/digitl-cloud/interloper/commit/b502c4f90387e499b97b9578332c549b173b42ee))

- **app**: Surface unreadable components and failed collection fetches
  ([`fea01ee`](https://github.com/digitl-cloud/interloper/commit/fea01eeccb3c86cc60bad04db533a7b6e51bfcff))

### Features

- **app**: Enable and disable a job from the table
  ([`98b3d87`](https://github.com/digitl-cloud/interloper/commit/98b3d87c3ff2dd90c11dac140147998115cbcf80))

- **app**: Filter the wizard's component and asset lists
  ([`c53d3c7`](https://github.com/digitl-cloud/interloper/commit/c53d3c7973949af87b583d82e063f9a72bbb98aa))

### Refactoring

- **api**: Schema-declared config disclosure replaces the auto_renew field
  ([`9fc89e6`](https://github.com/digitl-cloud/interloper/commit/9fc89e60f905bca80957802a54e0a45d6ca62e93))

- **scheduler**: Hold the package to the python style rules
  ([`db33227`](https://github.com/digitl-cloud/interloper/commit/db33227a8539f902e9bef90c08789140c425f3ad))


## v0.71.0 (2026-09-01)

### Features

- **app**: Renewal controls on the connection table
  ([`bb437a4`](https://github.com/digitl-cloud/interloper/commit/bb437a41a557029061fbae09344fc0cd250ee78c))

- **app**: Type icons on run and backfill target badges
  ([`eb07a82`](https://github.com/digitl-cloud/interloper/commit/eb07a824f707f5aee326f1fca1a10cc569768f36))


## v0.70.0 (2026-09-01)

### Bug Fixes

- **core**: Send the OAuth scope on Microsoft refresh grants
  ([`b25173f`](https://github.com/digitl-cloud/interloper/commit/b25173f291af8562b6f437eac56afc3a2fb830e9))

### Refactoring

- **core**: Providers own their OAuth token flows
  ([`38a2949`](https://github.com/digitl-cloud/interloper/commit/38a29494ab022926db2dbf720616532437cc8d8b))

### Breaking Changes

- **core**: OAuthProvider drops token_method, token_params, and token_basic_auth (with
  DEFAULT_TOKEN_PARAMS and the token_params helper); third-party providers express those as
  request-builder overrides. OAuthConnection.renewable() derives from the provider and field mapping
  instead of requiring a renew override.


## v0.69.1 (2026-09-01)

### Bug Fixes

- **db**: Keep the run target join out of locking queries
  ([`f9ed48f`](https://github.com/digitl-cloud/interloper/commit/f9ed48f5c064ad4f62a004a701e8b7a3bf4a5ece))


## v0.69.0 (2026-09-01)

### Bug Fixes

- **core**: Abort fail-fast walks through state, not exceptions
  ([`ab07112`](https://github.com/digitl-cloud/interloper/commit/ab07112ac594b4731cfcc086b3579038f7c4cb93))

- **core**: Criteo's token endpoint is form-encoded
  ([`5cf8e98`](https://github.com/digitl-cloud/interloper/commit/5cf8e984303eea1a90743ebff371922c234fb0cf))

### Features

- **api**: Resolve run and backfill targets server-side
  ([`7145b3b`](https://github.com/digitl-cloud/interloper/commit/7145b3beffc015e950b7b892660d0135ffa4698f))


## v0.68.0 (2026-09-01)

### Bug Fixes

- **core**: Stop dropping state_schema from resource definitions
  ([`11be46f`](https://github.com/digitl-cloud/interloper/commit/11be46f77084a85962babc566404cf0f64497bec))

### Features

- Renew connection credentials on a schedule
  ([`79d81c5`](https://github.com/digitl-cloud/interloper/commit/79d81c5a7c54c0f3a6a76d41aca3583503a2888e))

- Speak operations end to end
  ([`7397fe4`](https://github.com/digitl-cloud/interloper/commit/7397fe4e9b5cccfc60f0b00a9ea5e98543e35d05))

- **core**: Model runs as workloads of operations
  ([`efdc60f`](https://github.com/digitl-cloud/interloper/commit/efdc60fa5afddd5ad4a6b3e65205d3a3b95e1598))

### Breaking Changes

- `RunResult.asset_executions`/`AssetExecutionInfo`, `RunState.mark_asset_*`, the `ASSET_*`
  lifecycle and `ASSET_EXEC_*` event types, the `asset_executions` view and the
  `/runs/{id}/asset-executions` endpoint are gone; historical events are rewritten to the new
  vocabulary.


## v0.67.0 (2026-08-29)

### Bug Fixes

- **core**: Drop the broken materializable parameter from @source
  ([`d7b0348`](https://github.com/digitl-cloud/interloper/commit/d7b0348689f4cdea8f6fabca29a605e7e01538bd))

- **core**: Make Registry iterable
  ([`357cca7`](https://github.com/digitl-cloud/interloper/commit/357cca7cd9b1e178a59f07bc4b2a49f3f6575deb))

### Chores

- Add python style rules for agent sessions
  ([`340d159`](https://github.com/digitl-cloud/interloper/commit/340d159e657b0800117d2bb84f8e6f5a991d3703))

- Require complete docstrings in the python style rules
  ([`b545f68`](https://github.com/digitl-cloud/interloper/commit/b545f683e7818ac77cda2b080e734354535ace90))

### Documentation

- **core**: Document every parameter and package
  ([`5e26e5e`](https://github.com/digitl-cloud/interloper/commit/5e26e5ece8743ea4ad801b040d19461dd92db41a))

### Refactoring

- **api**: Apply the python style rules
  ([`edd255d`](https://github.com/digitl-cloud/interloper/commit/edd255d306033800c0ad0b0a9f61f845868b3d86))

- **api**: Give the package root a shape
  ([`b5ccf30`](https://github.com/digitl-cloud/interloper/commit/b5ccf30818aedad90aada9aef22074036b8294c6))

- **catalog**: Resolve source-owned assets through their parent
  ([`0659956`](https://github.com/digitl-cloud/interloper/commit/0659956e6ed12b60c933a1330a8d0a2c777ea9b9))

- **core**: Give module-level logic owners
  ([`70651e8`](https://github.com/digitl-cloud/interloper/commit/70651e8cce34d20e50f0195c4303d64d567d20cd))

- **core**: Prune comments to the style rules
  ([`f71401d`](https://github.com/digitl-cloud/interloper/commit/f71401d65cc9e9cda1a6b83dbfc3024997279ed3))

- **core**: Spell out abbreviated names
  ([`c5cd52c`](https://github.com/digitl-cloud/interloper/commit/c5cd52c92806fb71017cb5a10efb51f6d7c0662a))

- **db**: Apply the python style rules
  ([`e9d5df4`](https://github.com/digitl-cloud/interloper/commit/e9d5df465f113b108c33221a1a1b69efc4c95112))

- **db**: Compose the Store from facets instead of mixins
  ([`213d2b5`](https://github.com/digitl-cloud/interloper/commit/213d2b56e9fe5470c716702742d09d92202dc22e))

- **db**: Fold component status into the component facet
  ([`209a356`](https://github.com/digitl-cloud/interloper/commit/209a356b76dad58ccbdf020dcade22826d32cee3))

- **db**: Give every keyed lookup the same answer for a missing row
  ([`9ef1030`](https://github.com/digitl-cloud/interloper/commit/9ef1030e60ada91ba90b3f68b30c7b340d7505df))

- **db**: Make the store facets read the same way
  ([`7fe0905`](https://github.com/digitl-cloud/interloper/commit/7fe0905599be3e80ded8374acb311dd2435c36ec))

- **db**: Name modules for what they own, not who needed them first
  ([`fa9ed92`](https://github.com/digitl-cloud/interloper/commit/fa9ed921c5dfb9db86abea14740065bd00c90d01))

- **db**: Split events out of the run store
  ([`cdbd930`](https://github.com/digitl-cloud/interloper/commit/cdbd930f81b63330e12f9661791346ab53afb20a))

- **db**: Split organisations out of the auth store
  ([`0685612`](https://github.com/digitl-cloud/interloper/commit/0685612bd1b3aed46a2219675077280dff569ade))

- **db**: Split the god modules into packages
  ([`7efd0db`](https://github.com/digitl-cloud/interloper/commit/7efd0db44aef63c1ea1ff22cbd9fbd28479a3930))

### Breaking Changes

- **db**: `store.organisations.get`, `store.tokens.get` and `store.auth.get_profile` raise
  `NotFoundError` instead of returning `None`.


## v0.66.0 (2026-08-28)

### Bug Fixes

- Never echo pydantic input values into persisted error messages
  ([`e87d0cb`](https://github.com/digitl-cloud/interloper/commit/e87d0cbfb57e8a6c9093de24a5005412d89bf730))

### Features

- **scheduler**: Runs root their own traces, linked to the dispatch span
  ([`cacfd96`](https://github.com/digitl-cloud/interloper/commit/cacfd96fc770f2078e505e682bbcc727f2f91ef9))


## v0.65.1 (2026-08-27)

### Bug Fixes

- **app**: Collapse the settings authentication menu by default
  ([`539ee43`](https://github.com/digitl-cloud/interloper/commit/539ee430b70610dba0a1cb2d6b5cc88c0c5ff4f6))

- **mcp**: Route the MCP under /mcp on the app host
  ([`2f30108`](https://github.com/digitl-cloud/interloper/commit/2f30108ba0bc221c94652845e0ca1b0970159eba))


## v0.65.0 (2026-08-27)

### Bug Fixes

- Deliver runtime credential env to run pods
  ([`759fe5e`](https://github.com/digitl-cloud/interloper/commit/759fe5e602310c5b8e052e7b01eaf356cba0fcb7))

### Continuous Integration

- Run semantic-release directly with GitPython pinned
  ([`8774c13`](https://github.com/digitl-cloud/interloper/commit/8774c13ecfe7fdecb62515648659e4dbbb5adcc0))

### Features

- Schedule jobs in their own timezone
  ([`2c52df5`](https://github.com/digitl-cloud/interloper/commit/2c52df565a58ccfac1c7bf5f63fb9ecfc9cec567))

- **app**: User settings area with profile and token management
  ([`20a1704`](https://github.com/digitl-cloud/interloper/commit/20a1704d2f9517ad18f1dc588d3fea3f21701ca1))

- **mcp**: Wire the MCP server for deployment
  ([`8492660`](https://github.com/digitl-cloud/interloper/commit/8492660a346a044b9b3d358c40c7a223b86b88a0))


## v0.64.1 (2026-08-25)

### Bug Fixes

- **app**: Restore the run page's events table gutter
  ([`a42cc77`](https://github.com/digitl-cloud/interloper/commit/a42cc77a236adba69a4a76929abc6cc6d5bf7092))


## v0.64.0 (2026-08-25)

### Bug Fixes

- **app**: Brighten the dark-mode text tokens
  ([`cf336aa`](https://github.com/digitl-cloud/interloper/commit/cf336aa05cc5be0ba9a0a72cd108380ec1c932f8))

- **app**: Move canvas pages' primary action into the navbar
  ([`3149d26`](https://github.com/digitl-cloud/interloper/commit/3149d26647cf1c36c2bb908fc0d68a39c47cec0d))

### Features

- Migrate every component wizard onto the definition-driven stepper
  ([`5118c16`](https://github.com/digitl-cloud/interloper/commit/5118c164fe636fec901ba550b4bad09038a70520))

- **app**: Pilot the definition-driven wizard on jobs
  ([`f2c93ec`](https://github.com/digitl-cloud/interloper/commit/f2c93ecac463d268974956ed131a54c0ca21466c))

### Breaking Changes

- Hook.events rejects unknown event names and empty lists at the model level (previously any
  list[str]).


## v0.63.0 (2026-08-25)

### Features

- Derive whether a job is partitioned from its targets
  ([`421034d`](https://github.com/digitl-cloud/interloper/commit/421034d46f1902867c82abbfd17358f8f4a7bae0))

- Generate the job form's enabled field from its definition
  ([`7be171d`](https://github.com/digitl-cloud/interloper/commit/7be171dd2e40248e1866d353c26c8b6ac907753e))

- Render the cron field from its definition via a cron widget
  ([`262c7df`](https://github.com/digitl-cloud/interloper/commit/262c7df24eca488c2232546d235d63aa995bba14))

- **app**: Derive the job target picker from the relation vocabulary
  ([`3d6b500`](https://github.com/digitl-cloud/interloper/commit/3d6b500152cb749dc96ca13b351b748d316e7bf3))

- **app**: Render list fields in schema-driven forms
  ([`1a52cba`](https://github.com/digitl-cloud/interloper/commit/1a52cba10716c2082855d23d75d8c690f4445db1))

### Breaking Changes

- CronJob no longer has a partitioned field; job configs must not carry the key (migration 013
  strips it) and the agent create_job tool no longer accepts a partitioned argument.


## v0.62.0 (2026-08-24)

### Features

- **core**: Support hourly, monthly, and yearly time partitioning
  ([`160a04c`](https://github.com/digitl-cloud/interloper/commit/160a04c1fe24c1bdb51dac272735e709cd150e33))

- **db**: Schedule non-daily assets as platform jobs
  ([`b8aff04`](https://github.com/digitl-cloud/interloper/commit/b8aff04eb07c1cb0badecc59f8c208d4db9eb9fe))

### Breaking Changes

- **db**: `Run.partition_date` → `partition_key` and `Backfill.start_date`/`end_date` →
  `start_key`/`end_key` across the DB (migration 012), store API, HTTP API and frontend;
  `HookContext.partition_date` → `partition_key` (webhook payloads included);
  `Store.create_run`/`create_backfill` take keys. Run `interloper db upgrade`.


## v0.61.0 (2026-08-21)

### Chores

- **core**: Drop the legacy backfill_days shims
  ([`720ec71`](https://github.com/digitl-cloud/interloper/commit/720ec71800f0b151462fe5b3298380cf12c305df))

### Features

- **app**: Add a Timeline page over job runs
  ([`0c63534`](https://github.com/digitl-cloud/interloper/commit/0c635342920604443d255243e621c685103323fc))

- **app**: Sync the app to the redesigned Claude Design project
  ([`0c2a187`](https://github.com/digitl-cloud/interloper/commit/0c2a187f14291c64332148542b664674035dd642))

### Refactoring

- **api**: Derive the admin quota payload from the registry
  ([`ec20f5a`](https://github.com/digitl-cloud/interloper/commit/ec20f5ae145e1f52424c1a29aab77df437e3d0b1))

- **db**: Count the backfill span quota in partitions
  ([`991ead6`](https://github.com/digitl-cloud/interloper/commit/991ead6693afbcb83fe321d40b356cd931384d05))

### Breaking Changes

- **core**: `CronJob` no longer accepts the `backfill_days` keyword; use `lookback` and `offset`.
  Persisted configs were rewritten by migration 010 in 0.60.0.

- **db**: The `max_backfill_days` quota is renamed to `max_backfill_partitions`, and its env var to
  `INTERLOPER_QUOTA_MAX_BACKFILL_PARTITIONS`. Per-org override rows are migrated by 011; any
  deployment setting the old env var must rename it.


## v0.60.0 (2026-08-19)

### Bug Fixes

- **app**: Svg icon
  ([`22d9108`](https://github.com/digitl-cloud/interloper/commit/22d910849c929a326407845f20dd5e021a0048d1))

- **core**: Require a time partition for a time-partitioned asset
  ([`0dc060a`](https://github.com/digitl-cloud/interloper/commit/0dc060ae7edace1f2dd7e8491ce21c943b8b3369))

- **db**: Dispatch backfill runs newest partition first
  ([`c82ffd9`](https://github.com/digitl-cloud/interloper/commit/c82ffd99e0e33872f1c1d1f17896547de23113ab))

### Chores

- Drop one-line field comments in the quota surfaces
  ([`5d37c32`](https://github.com/digitl-cloud/interloper/commit/5d37c32b2b61483ea063715cb642a86aa5e20aa4))

### Features

- Make the backfill span a per-organisation quota
  ([`cf9305e`](https://github.com/digitl-cloud/interloper/commit/cf9305ee6ace849ec9b671b453bce273212814b6))

- **core**: Route time partitioning through an explicit granularity
  ([`8862731`](https://github.com/digitl-cloud/interloper/commit/88627315f2657b52775d0542c1e94813b566b3a9))

- **scheduler**: Count cron job windows in partitions with an offset
  ([`af1157b`](https://github.com/digitl-cloud/interloper/commit/af1157b3a4e378489a9495723c03d5cca818d098))

### Refactoring

- Harden quota definitions and derive admin surfaces from them
  ([`c185a0a`](https://github.com/digitl-cloud/interloper/commit/c185a0af1be33583a4bd8e8a44eea1196eb34894))

- **app**: Render the job form's partition fields from the definition
  ([`00f669d`](https://github.com/digitl-cloud/interloper/commit/00f669d8669c485ac999223ec489bbd66867dae7))

### Breaking Changes

- **scheduler**: `CronJob.backfill_days` is replaced by `lookback` and `offset`. Run `interloper db
  upgrade` to rewrite persisted job configs.


## v0.59.0 (2026-08-14)

### Bug Fixes

- **app**: Keep the quota pencil from triggering row navigation
  ([`0c9cd3a`](https://github.com/digitl-cloud/interloper/commit/0c9cd3a3562ffd8553b8291b0a2278d96f5f0161))

### Features

- Administer per-organisation quota limits
  ([`b0135c0`](https://github.com/digitl-cloud/interloper/commit/b0135c0bd5f329240e42bcdf60b9418f4b124104))

- Soft-delete organisations, keeping the billing ledger
  ([`b7f1182`](https://github.com/digitl-cloud/interloper/commit/b7f1182f691fe0e89994fc17cd5a6e1c486f0c98))

- **app**: Admin overview dashboard
  ([`1048933`](https://github.com/digitl-cloud/interloper/commit/1048933aac7052911d0df9d6535c1c14d1ce87bb))

- **app**: Organisation detail page
  ([`d86837c`](https://github.com/digitl-cloud/interloper/commit/d86837cc626980ce285bca97bf1d84138f433f1b))

### Refactoring

- Store quota limits as one row per quota key
  ([`17082de`](https://github.com/digitl-cloud/interloper/commit/17082de748707253143b92bb84a5b479d871e02f))

- **app**: Align the config page with the admin design
  ([`c81b77b`](https://github.com/digitl-cloud/interloper/commit/c81b77bc1713bda295cf994b9b9bed586add437d))

- **app**: Center the org detail panels at the content measure
  ([`1720409`](https://github.com/digitl-cloud/interloper/commit/17204097f3fc888dd509701faeaa7e797d955a3e))

- **app**: Drop the Overrides column from the quotas overview
  ([`4552027`](https://github.com/digitl-cloud/interloper/commit/45520279ffcbcef0f8ad3a8388ac0ddedc79ca07))

- **app**: Edit quotas in a side drawer
  ([`a45588f`](https://github.com/digitl-cloud/interloper/commit/a45588f7c22de50c11d349095ac057d49aea4e9f))

- **app**: Fix the admin content column at 1040px everywhere
  ([`161ae9e`](https://github.com/digitl-cloud/interloper/commit/161ae9e7e0bd2a197bf66e54a26ce66506a22b44))

- **app**: Flatten table, drawer, and badge chrome
  ([`ebc330c`](https://github.com/digitl-cloud/interloper/commit/ebc330cfa7f40f5d04c20e4a7bb1c075ceb0d118))

- **app**: Fold the quotas overview into the organisations page
  ([`5dec1de`](https://github.com/digitl-cloud/interloper/commit/5dec1de90bd99cbe016c5139e23d82fce4e39667))

- **app**: Open the quota drawer from the quotas overview
  ([`6a87126`](https://github.com/digitl-cloud/interloper/commit/6a871267b43bb40ed34790d8a3af546d6fd6cf4c))

- **app**: Redesign the admin list pages
  ([`2c3ed8c`](https://github.com/digitl-cloud/interloper/commit/2c3ed8cc85357990f34cfb5e95daad674f51feb6))

- **app**: Trim jobs and hooks empty states
  ([`2badb57`](https://github.com/digitl-cloud/interloper/commit/2badb57fc920d94cee08f42295c1a25a56a50dfd))

- **db**: Declare quotas in a registry behind a QuotaService
  ([`58b0d9a`](https://github.com/digitl-cloud/interloper/commit/58b0d9afa735dfee2b357ac097cdd0e7a49da420))

- **db**: Delegate quota checks to their definitions
  ([`1024979`](https://github.com/digitl-cloud/interloper/commit/1024979212a76b1cf2dce00489c5374943a87589))

- **db**: Update quota error message
  ([`4f50730`](https://github.com/digitl-cloud/interloper/commit/4f507304cb9054159cc5a4142b86a1603bdf887c))


## v0.58.0 (2026-08-10)

### Bug Fixes

- Never top up a source's assets implicitly on update
  ([`efde999`](https://github.com/digitl-cloud/interloper/commit/efde99942e4dc8989c148b185454e490ca407192))

### Features

- Cancel a backfill
  ([`ab93a9f`](https://github.com/digitl-cloud/interloper/commit/ab93a9f179cd515afa4c381256b7676f527ab4f0))

- Enforce organisation quotas
  ([`c3ad20f`](https://github.com/digitl-cloud/interloper/commit/c3ad20fdffa881ec229df08972f371abbfca49e4))

- Organisation quota schema and usage metering
  ([`cf19400`](https://github.com/digitl-cloud/interloper/commit/cf1940054440363f7a90891b181d0fbcab4fa0ff))

- **scheduler**: Per-loop liveness gauge
  ([`abe14ec`](https://github.com/digitl-cloud/interloper/commit/abe14ecb4acf3e5db24143223b5a68f5599b946f))

### Breaking Changes

- PUT /components/{id} without children no longer adds newly available catalog assets to a source.


## v0.57.0 (2026-08-07)

### Features

- **telemetry**: Emit stable HTTP semantic conventions
  ([`69ae3d7`](https://github.com/digitl-cloud/interloper/commit/69ae3d7a1383e71de08e370298aadeb4f7468a7f))


## v0.56.1 (2026-08-06)

### Bug Fixes

- Span names lose route templates on nested routers
  ([`dd66483`](https://github.com/digitl-cloud/interloper/commit/dd66483b3cc7867e68d1985b7b9b30f6e8a415d4))


## v0.56.0 (2026-08-05)

### Chores

- Update interloper.yaml
  ([`14e19d6`](https://github.com/digitl-cloud/interloper/commit/14e19d6b7297da70f2688380a5c2a5b287f644ff))

### Features

- **docker**: Ship the otel extras in published images
  ([`5841ba9`](https://github.com/digitl-cloud/interloper/commit/5841ba96c46b0cdee03f494897c770d5084d5d24))

### Refactoring

- **db**: Demote backfill_id and partition_or_window on events to data
  ([`0223d8f`](https://github.com/digitl-cloud/interloper/commit/0223d8fc9e384c50a3ef1ae05a0afae8aabb11bd))

### Breaking Changes

- **db**: The events table drops the backfill_id and partition_or_window columns (values move into
  data), and EventResponse no longer carries partition_or_window.


## v0.55.0 (2026-08-05)

### Bug Fixes

- **core**: Carry destination_key on destination read events
  ([`66d1fd6`](https://github.com/digitl-cloud/interloper/commit/66d1fd6600d3b348dd8634fe37603bc904aac495))

- **core**: Make metrics usable for short-lived runs
  ([`9140cf0`](https://github.com/digitl-cloud/interloper/commit/9140cf0069892e811c98ae0f45f9d80217a85e65))

- **examples**: Count runs with max_over_time, not increase
  ([`ed4fe4b`](https://github.com/digitl-cloud/interloper/commit/ed4fe4bd75a5cb9ddee770b476d4e2f174c0f38a))

- **examples**: Disjoint bar buckets and non-expiring counters
  ([`40c5e59`](https://github.com/digitl-cloud/interloper/commit/40c5e5996ae8dd461bcf23dbb7e0acc4fbc4a7fd))

- **examples**: Scrape the collector so counters start at zero
  ([`aadb0da`](https://github.com/digitl-cloud/interloper/commit/aadb0da393f4eb35cdd1f48b1140c02a9739af3d))

### Documentation

- **examples**: Local Grafana telemetry demo
  ([`8e8f477`](https://github.com/digitl-cloud/interloper/commit/8e8f477dc413f3e0cf5fd543ecbda55aca38b820))

### Features

- Service instrumentation, helm otel wiring, docs
  ([`2b51c42`](https://github.com/digitl-cloud/interloper/commit/2b51c42b17b5f1de68dbb4921d83add127ad9287))

- **core**: Export metrics with delta temporality
  ([`885d4ea`](https://github.com/digitl-cloud/interloper/commit/885d4eafc045895a8ddaec0ad9a84f35f851b9f0))

- **core**: Otel metrics from the event bus
  ([`77e4c6a`](https://github.com/digitl-cloud/interloper/commit/77e4c6a753fe3290a2b116eedd7f46e9c38300fb))

- **core**: Platform identity on run metrics and spans
  ([`3f7f2be`](https://github.com/digitl-cloud/interloper/commit/3f7f2beec5da65489a73109f440be6ba85b5d826))

- **core**: Service.name is deployment configuration, not inference
  ([`d60b830`](https://github.com/digitl-cloud/interloper/commit/d60b83086aae2c1e0098bc3a22ebf0367e951f2f))

- **core**: Telemetry foundation with run/asset spans
  ([`6c7f126`](https://github.com/digitl-cloud/interloper/commit/6c7f1260148cd324f289226d7a0e1c1bd2a5d7ba))

- **core**: Trace resource resolution, schema work, and DAG spec round-trip
  ([`3d6a4af`](https://github.com/digitl-cloud/interloper/commit/3d6a4af0e69619e517969d947eec0a5f41d58654))

- **scheduler**: Trace propagation across launch boundaries
  ([`180b0ab`](https://github.com/digitl-cloud/interloper/commit/180b0ab25ca9f7ace155d94cecf65e14706a3acd))

### Refactoring

- **core**: Instrumentation extras live with their satellites
  ([`797241c`](https://github.com/digitl-cloud/interloper/commit/797241c6ea2132fffe8f1fe7e53c58a489de251d))

- **core**: Name spans after the methods they wrap
  ([`1ef38fd`](https://github.com/digitl-cloud/interloper/commit/1ef38fdd52b97cdc11402206bccb1629b9b089ff))

- **core**: Trace normalize and conform as separate spans
  ([`1ac89eb`](https://github.com/digitl-cloud/interloper/commit/1ac89eb916af304a407631a25245bd5e3165a385))


## v0.54.0 (2026-08-05)

### Continuous Integration

- Allow the slack scope in PR title validation
  ([`02128bd`](https://github.com/digitl-cloud/interloper/commit/02128bdc94d687d93de8ba9043e92a613269d1d8))

### Features

- **scheduler**: Thread run target context into event metadata
  ([`9c4ec3c`](https://github.com/digitl-cloud/interloper/commit/9c4ec3cc526eba6130d3aad5d9ecf99077bec7d1))

- **slack**: Add Slack notification hook satellite package
  ([`c673248`](https://github.com/digitl-cloud/interloper/commit/c67324874b89b1cd1f4e2a9bde309cc5230efc28))

### Refactoring

- **db**: Generalize the events table to components
  ([`b3fc1ad`](https://github.com/digitl-cloud/interloper/commit/b3fc1ad7b7aa27652c0739dc9fee768dc942c53e))

- **slack**: Check Slack's ok flag inline, drop api.py
  ([`6d3db3b`](https://github.com/digitl-cloud/interloper/commit/6d3db3b704515176306074fcf361185357ab4f1a))

- **slack**: Give the Slack API one call shape
  ([`2a49aed`](https://github.com/digitl-cloud/interloper/commit/2a49aed6558146b8f43b92bcc334f0a5a4cc4338))

- **slack**: Use the framework REST client on the connection
  ([`bbaf500`](https://github.com/digitl-cloud/interloper/commit/bbaf5005de542ac481fb2240fb67f56366aed36b))

### Breaking Changes

- **db**: Events API/store surface renames — EventResponse asset_id/asset_key →
  component_id/component_kind/component_key (+ data), the ?asset_id= filter on /runs/{id}/events →
  ?component_id=, and list_events/count_events asset_ids → component_ids.


## v0.53.1 (2026-07-31)

### Bug Fixes

- **app**: Stop losing the login error query to trailing-slash redirects
  ([`f90603c`](https://github.com/digitl-cloud/interloper/commit/f90603c8340c9d0a816749e690f40243965bbd86))

- **assets**: Give each Bing Ads reporting manager its own working directory
  ([`5b1fb39`](https://github.com/digitl-cloud/interloper/commit/5b1fb39f829037cf0b0de37e14389b8e37d83b5a))


## v0.53.0 (2026-07-31)

### Refactoring

- **auth**: Rename signup_allowed_domains to allowed_domains
  ([`617e165`](https://github.com/digitl-cloud/interloper/commit/617e16542aa6c01265aa4edf411fa334bd7a4d3f))

### Breaking Changes

- **auth**: The auth.signup_allowed_domains YAML key and the INTERLOPER_AUTH_SIGNUP_ALLOWED_DOMAINS
  env var are renamed to auth.allowed_domains / INTERLOPER_AUTH_ALLOWED_DOMAINS; deployments
  configuring the old name must update it.


## v0.52.0 (2026-07-31)

### Features

- **app**: Organisation deletion with name confirmation
  ([`acf94fb`](https://github.com/digitl-cloud/interloper/commit/acf94fb057dd4fb1947378bd81c890e71c3c22f2))


## v0.51.0 (2026-07-31)

### Features

- **api**: Gate signup behind an email-domain allowlist
  ([`3bfe2d4`](https://github.com/digitl-cloud/interloper/commit/3bfe2d465444e3334e58b96d3077874d5eecb09a))

- **app**: Admin config page, unified breadcrumbs, and table polish
  ([`3f7d893`](https://github.com/digitl-cloud/interloper/commit/3f7d8930767dbf4d7e7e46714f2dce0e43a51012))

- **app**: Collapse type groups by default and drop collection pagination
  ([`cae9e06`](https://github.com/digitl-cloud/interloper/commit/cae9e0611eafea8a1e6a1f2d49ed155284d98fa6))

- **app**: Give the admin portal its own dashboard and sidebar
  ([`cacbbd7`](https://github.com/digitl-cloud/interloper/commit/cacbbd7ff949ce8dfd46196a0bd2ddc1240140b2))

- **app**: User deletion from the admin users table
  ([`546bdff`](https://github.com/digitl-cloud/interloper/commit/546bdff4a6e6c06873a16d395af007ee6b4cad8c))

### Refactoring

- **api**: Pass create_app the full settings only
  ([`786c19b`](https://github.com/digitl-cloud/interloper/commit/786c19bbdca542ecd41e7b37b08ddd2621e56547))


## v0.50.1 (2026-07-31)

### Bug Fixes

- **scheduler**: Match retry skip statuses by asset id, not key
  ([`547d74b`](https://github.com/digitl-cloud/interloper/commit/547d74b80a06936c3b1238e244ac57b68eb4ae8d))


## v0.50.0 (2026-07-30)

### Features

- **api**: Redesign the invitation email
  ([`733b98d`](https://github.com/digitl-cloud/interloper/commit/733b98d07cc47095ce36b084cccd89a09268934c))

- **app**: Apply Interloper design branding and dashboard layout
  ([`ae7073b`](https://github.com/digitl-cloud/interloper/commit/ae7073ba847ff177c5ce5d599d20d9e2e3553146))

- **app**: Group collection table rows by source type
  ([`d942848`](https://github.com/digitl-cloud/interloper/commit/d942848e95b94434b130cef333dfcb813fd86aa5))


## v0.49.1 (2026-07-30)

### Bug Fixes

- **db**: Enforce dependency contracts at the relation write path
  ([`b48fb6f`](https://github.com/digitl-cloud/interloper/commit/b48fb6f54390cd062a4c424cd2b13919f15581f8))

### Refactoring

- **core,db**: Consolidate dependency-key and unbind policy
  ([`5f2d8e8`](https://github.com/digitl-cloud/interloper/commit/5f2d8e8fa39fa17d0305584b574317a7a0ec2277))

- **core,db**: Read component ClassVars through the instance
  ([`380ddf6`](https://github.com/digitl-cloud/interloper/commit/380ddf644a58ecac591fedbcc7cce66548e4dfc0))

- **core,db**: Reify AssetIdentity as the dependency-key value type
  ([`16bfd8a`](https://github.com/digitl-cloud/interloper/commit/16bfd8a804215507f2a9b92bae3e5895a36875e5))


## v0.49.0 (2026-07-30)

### Bug Fixes

- Surface error details for message-less exceptions
  ([`606cadb`](https://github.com/digitl-cloud/interloper/commit/606cadb813c10073532369497e79989fd40a16a8))

- **api**: Require viewer auth on catalog routes
  ([`952b16c`](https://github.com/digitl-cloud/interloper/commit/952b16ce5b1102816498a8ffe2dff4f14d8446a8))

- **app**: Scope asset dependency warnings to the owning source instance
  ([`df62662`](https://github.com/digitl-cloud/interloper/commit/df626629427b28efc1fc10eb1a2432e4fbe57b52))

### Features

- Reconcile schema-declared assets by default
  ([`fec06b9`](https://github.com/digitl-cloud/interloper/commit/fec06b9883fab8744e8cb8cc5c29157bb12fc588))

- **app**: Surface asset warnings in the asset panel and refresh its layout
  ([`58e7345`](https://github.com/digitl-cloud/interloper/commit/58e734580bc304fadbe3a834a33a69656ba09ad3))

- **chart**: App config moves from the config block to root-level values
  ([`5187cb6`](https://github.com/digitl-cloud/interloper/commit/5187cb696db340e769602afe95f1b69d56135865))

### Refactoring

- **core**: Dispatch reconcile pre-coercions via a type-keyed table
  ([`e5bc2da`](https://github.com/digitl-cloud/interloper/commit/e5bc2daf33a7b7ce7deaa3e0113893a1e31e3cfd))

- **core**: Reconcile rows via per-field TypeAdapters
  ([`133c498`](https://github.com/digitl-cloud/interloper/commit/133c4983d997f34961769d6a3af04eec97e25028))

### Breaking Changes

- Assets with a declared schema and the default AUTO strategy now coerce data to the schema instead
  of validating it. Extra columns are dropped (previously passed through) and coercible type
  mismatches no longer raise SchemaError. Declare STRICT to keep the old rejecting behavior.


## v0.48.0 (2026-07-28)

### Bug Fixes

- **app**: Remove dead Settings link from the user menu
  ([`681cc1b`](https://github.com/digitl-cloud/interloper/commit/681cc1baa1626443c545f3ad9cf6d9f6e7b51439))

- **app**: Wire up the command palette shortcut, close-on-select, and full page coverage
  ([`3fb500e`](https://github.com/digitl-cloud/interloper/commit/3fb500ed31c273ab492c28b3e78623884919da92))

### Features

- **app**: Entity search and actions in the command palette
  ([`04494c6`](https://github.com/digitl-cloud/interloper/commit/04494c65b271a4b838f84b3b52d56aaba01313b3))

- **app**: Recent runs, keyword aliases, and org switching in the command palette
  ([`3be2be7`](https://github.com/digitl-cloud/interloper/commit/3be2be701917eb9905b19258c74e1614c6323410))


## v0.47.0 (2026-07-28)

### Bug Fixes

- **app**: Stop clipping card borders in asset panel sections
  ([`8a97bf7`](https://github.com/digitl-cloud/interloper/commit/8a97bf7a1a6296dbaf9cae1c9c290f1f214d3bca))

### Features

- **app**: Three-way group-by tabs and flat asset view on the graph
  ([`5b6cffe`](https://github.com/digitl-cloud/interloper/commit/5b6cffec501526360394adc44f6574b6e13f99d1))


## v0.46.0 (2026-07-28)

### Bug Fixes

- **app**: Drop gray node rings, thicken card borders, colorize tag badges
  ([`39c31a1`](https://github.com/digitl-cloud/interloper/commit/39c31a1b6312d427eaa8931c900fb4b52b4df2ad))

### Features

- **app**: Remove config section from asset info panel
  ([`728ebb8`](https://github.com/digitl-cloud/interloper/commit/728ebb839f04133f0fa6f6ed3738c53a9c2fd37e))


## v0.45.1 (2026-07-28)

### Bug Fixes

- **app**: Polish graph node status rings and badges
  ([`1893057`](https://github.com/digitl-cloud/interloper/commit/18930572f96212b95ea921c7a76754fb9b10ad92))

### Performance Improvements

- **agent**: Increase max results count to 100 for resolve_source_field_options tool
  ([`25e45c3`](https://github.com/digitl-cloud/interloper/commit/25e45c38215875b896bf5b6d013c45703d20275d))


## v0.45.0 (2026-07-28)

### Features

- **app**: Group graph sources by type and redesign graph nodes
  ([`c5ff050`](https://github.com/digitl-cloud/interloper/commit/c5ff0504c4be9d4af7886e7b1f06dabdee196df8))


## v0.44.1 (2026-07-28)

### Bug Fixes

- **app**: Surface backend error detail in failure toasts
  ([`587893d`](https://github.com/digitl-cloud/interloper/commit/587893d1168545f456e1acd4419aab9ba004bb3b))

- **core**: Default the source materialization strategy to AUTO
  ([`18ce993`](https://github.com/digitl-cloud/interloper/commit/18ce993b00d31142ff40cb4e5e2be08c35432bc0))


## v0.44.0 (2026-07-27)

### Features

- **agent**: Add component editing via update_component tool
  ([`f4fe18e`](https://github.com/digitl-cloud/interloper/commit/f4fe18ed831ca856c85a8280c588060064371097))


## v0.43.3 (2026-07-27)


## v0.43.2 (2026-07-27)


## v0.43.1 (2026-07-27)


## v0.43.0 (2026-07-27)

### Bug Fixes

- **toolkit**: Inline JSON-Schema refs in schemas leaving the toolkit
  ([`dab956f`](https://github.com/digitl-cloud/interloper/commit/dab956fd794785107466d911a6352f5860c8d2f2))

### Continuous Integration

- Allow toolkit and mcp PR title scopes
  ([`4742ab5`](https://github.com/digitl-cloud/interloper/commit/4742ab511fce95e816c1e237e8b735eb47616520))

### Features

- **chart**: Service annotations + streaming-timeout docs
  ([`6fc1cba`](https://github.com/digitl-cloud/interloper/commit/6fc1cba566f32e053744d16243567c5b804c46d1))


## v0.42.0 (2026-07-17)

### Bug Fixes

- **app**: Instant info tooltip with hover effect
  ([`ebf204d`](https://github.com/digitl-cloud/interloper/commit/ebf204d92e5e9526af7ae0f35d3f5b8bb0ccb982))

- **core**: Keep field metadata through decorator default overrides
  ([`f188204`](https://github.com/digitl-cloud/interloper/commit/f18820464bbaf86d8c4364564239976bc9d8db1b))

### Features

- **api**: Personal access token management routes
  ([`5fb8c1a`](https://github.com/digitl-cloud/interloper/commit/5fb8c1a9ca6474c0a059365b25813be502041488))

- **app**: Show the app version in the sidebar footer
  ([`e7e45b9`](https://github.com/digitl-cloud/interloper/commit/e7e45b9b29c8e00a8b4c414ca9b3cafa97d2eaa7))

- **core**: Destination-level materialization strategy
  ([`9d35fde`](https://github.com/digitl-cloud/interloper/commit/9d35fdea0ed51614131f5af00ed94a3b347e8c3c))

- **core**: Label/description/info field presentation with info tooltips
  ([`a621c8b`](https://github.com/digitl-cloud/interloper/commit/a621c8b5cb84843d46fe4f8c734b072d6d6e91bf))

- **core**: Materialization strategy as user-facing config with enum selects
  ([`23d5553`](https://github.com/digitl-cloud/interloper/commit/23d5553c8b503eca1555ae8cd488ee4d90392fcb))

- **db**: Personal access tokens and a shared read-only toolkit
  ([`8af606d`](https://github.com/digitl-cloud/interloper/commit/8af606d0488064a91c66444ec5d1880524a052e9))

- **mcp**: Read-only MCP server package with PAT bearer auth
  ([`da3b67f`](https://github.com/digitl-cloud/interloper/commit/da3b67f83d231900a65dceb6bb16c45f063c8a4e))

### Refactoring

- **agent**: Delegate read-only tools to the shared toolkit
  ([`8b5dc29`](https://github.com/digitl-cloud/interloper/commit/8b5dc29d8db322dd388c3995e37a0b90e452ac8e))

- **api**: Let every router own its prefix and tags
  ([`909be35`](https://github.com/digitl-cloud/interloper/commit/909be350f677596ad6654cdd5b037c3b2e48150d))

- **assets**: Migrate field factories from title= to label=
  ([`3395432`](https://github.com/digitl-cloud/interloper/commit/3395432f838041e311029eaa71b51da68b634fba))

- **toolkit**: Promote the shared toolkit to its own package
  ([`c6524d0`](https://github.com/digitl-cloud/interloper/commit/c6524d00ae58891eff04769024fc086c41a003a7))

- **toolkit**: Type the tool surface with pydantic result models
  ([`e775d2e`](https://github.com/digitl-cloud/interloper/commit/e775d2e0d51080612746ade2a341b93302ce543b))


## v0.41.0 (2026-07-16)

### Bug Fixes

- **core**: Make lazy Registry loading thread-safe
  ([`f82118a`](https://github.com/digitl-cloud/interloper/commit/f82118abae341e1e2b188ecffd407da314b9527f))

### Features

- **app**: Split the events table asset column into source and asset
  ([`984dc88`](https://github.com/digitl-cloud/interloper/commit/984dc882ce83c544ad43170f4d98d0dda1729a50))

### Testing

- **core**: Add missing __init__.py to oauth and connection test dirs
  ([`d1e838b`](https://github.com/digitl-cloud/interloper/commit/d1e838b9f2d3981491bab54024f869effb11de90))


## v0.40.0 (2026-07-16)

### Features

- **runner**: Fail partition-less runs of partitioned assets at preflight
  ([`ea1a4e0`](https://github.com/digitl-cloud/interloper/commit/ea1a4e0f2c655c475942ca5977df7f8630560bcd))


## v0.39.0 (2026-07-16)

### Bug Fixes

- **app**: Pass the partition date when running a job from the UI
  ([`92040a9`](https://github.com/digitl-cloud/interloper/commit/92040a9ac8e0d3b514bb15b1d9eec035ca8dceea))

### Features

- **app**: Tag filter tabs on the wizard asset list
  ([`728f332`](https://github.com/digitl-cloud/interloper/commit/728f332569c8d83fe3d310f94b24204dd497071d))


## v0.38.0 (2026-07-16)

### Bug Fixes

- Keep declared field order when a field shadows a Serializable ClassVar
  ([`c617cd6`](https://github.com/digitl-cloud/interloper/commit/c617cd6b665375740c732cf5f94648af058d5341))

### Documentation

- Entity assets are now time-partitioned on a stamped date
  ([`cb4fd81`](https://github.com/digitl-cloud/interloper/commit/cb4fd8130aa755e359eb36ae36c70904403a4f7a))

### Features

- **app**: Polish the source wizard asset list
  ([`6d08ab1`](https://github.com/digitl-cloud/interloper/commit/6d08ab134ef31e25157205375f0cc95e9f5988cc))

- **assets**: Time-partition every entity asset
  ([`03813aa`](https://github.com/digitl-cloud/interloper/commit/03813aafe57c49d0df9fe3f0a82f9452f573f364))

### Refactoring

- **assets**: Declare the stamped date first on entity schemas
  ([`bb87ec8`](https://github.com/digitl-cloud/interloper/commit/bb87ec8796599edccf3859eb0cd868b3b4f64883))


## v0.37.0 (2026-07-16)

### Features

- **assets**: Add The Trade Desk source
  ([`d72d968`](https://github.com/digitl-cloud/interloper/commit/d72d968d5629f6b7f8105d2d65f7fbd455d78307))


## v0.36.0 (2026-07-15)

### Features

- **app**: Agent panel UX polish
  ([`ae673d0`](https://github.com/digitl-cloud/interloper/commit/ae673d078f3bae66d951fcacb727115ee0a74278))


## v0.35.0 (2026-07-15)

### Bug Fixes

- **app**: Cap the agent composer at six rows
  ([`b13dd79`](https://github.com/digitl-cloud/interloper/commit/b13dd7911ab73e3638c5053f2c59d50669d86dd3))

- **db**: Stop the ORM orphaning child assets on source deletion
  ([`47d6410`](https://github.com/digitl-cloud/interloper/commit/47d6410540629c94c3a38fec2e5c5336750e744e))

### Chores

- **app**: Update the agent's default suggested prompts
  ([`55caed8`](https://github.com/digitl-cloud/interloper/commit/55caed80772150f8965a78c43cb99b56f4d6ea8a))

### Features

- Relation-aware deletion semantics via on_delete vocabulary
  ([`8877b15`](https://github.com/digitl-cloud/interloper/commit/8877b155e04c9ce71dc21c868b0a33de2394b675))

- **agent**: React-only bulk connection creation from volunteered credentials
  ([`d9720f4`](https://github.com/digitl-cloud/interloper/commit/d9720f41c1dfd71be78f3c56b6d362482ebf243b))

- **app**: Badge the subject entity in delete confirmations
  ([`e073f96`](https://github.com/digitl-cloud/interloper/commit/e073f96eb7d356bc3e316d5582ce6538e70c7891))

- **app**: Preview "used by" in delete confirmations
  ([`f1f7e80`](https://github.com/digitl-cloud/interloper/commit/f1f7e80ed08e52031cb7360416da8dedd4003423))

- **app**: Render delete-dialog referrers as a compact table
  ([`8b297e0`](https://github.com/digitl-cloud/interloper/commit/8b297e0d2f99a4a23381af315ef7b0e1bfc6399d))

- **app**: Unify delete confirmations on the shared ConfirmModal
  ([`4166cc9`](https://github.com/digitl-cloud/interloper/commit/4166cc9c362f106379698bd552c097e0614541ef))

- **assets**: Add Brandwatch source
  ([`16d71ca`](https://github.com/digitl-cloud/interloper/commit/16d71ca92d74e7dc42d5c9e18c3a03d7fc282e7f))

- **assets**: Add Campaign Manager 360 source
  ([`05b3fef`](https://github.com/digitl-cloud/interloper/commit/05b3fefeca2b0a775fcfb760aa5be3fd68f23627))

- **assets**: Add Display & Video 360 source
  ([`64ac1b5`](https://github.com/digitl-cloud/interloper/commit/64ac1b5330185354990cca698f92a1d0e89b592c))

- **assets**: Fold Bid Manager reports into the DV360 source
  ([`488c5e8`](https://github.com/digitl-cloud/interloper/commit/488c5e8e4f21f2bc44e539722a28b30e166bc962))

### Refactoring

- **assets**: Name the DV360 clients by their API
  ([`1f997df`](https://github.com/digitl-cloud/interloper/commit/1f997dfd4bc13e9bde27e5d6b5f5b6cc04c64c86))


## v0.34.0 (2026-07-15)

### Bug Fixes

- **app**: Align agent panel header and composer with the app chrome
  ([`91e490b`](https://github.com/digitl-cloud/interloper/commit/91e490bd7accec2e7caaf1fdbd09d0fa70a55ee7))

- **core**: Detect IPv6-only listeners in the dev-up port fail-fast
  ([`2de136f`](https://github.com/digitl-cloud/interloper/commit/2de136f5dba4e5f5ec351c525866c6d88737203d))

### Features

- **assets**: Add Amazon Selling Partner source
  ([`1c5bc93`](https://github.com/digitl-cloud/interloper/commit/1c5bc93fad635aeb8f793fcc6e2886fa90e3b557))

### Refactoring

- **app**: Drop encrypted column from resources table
  ([`8a10625`](https://github.com/digitl-cloud/interloper/commit/8a106257e8868f18ca4bdbcd8cb3d7b690fcc1a9))


## v0.33.0 (2026-07-14)

### Bug Fixes

- **agent**: Asset selection card, no field guessing, no error bleed
  ([`1eb0df9`](https://github.com/digitl-cloud/interloper/commit/1eb0df9707607c70775071da8ce07498ae79e42f))

- **agent**: Contain google-adk's BaseAgentConfig deprecation at the import site
  ([`995dc72`](https://github.com/digitl-cloud/interloper/commit/995dc72316d237527b864d2a94145b65c5214dbf))

- **agent**: Inject the current time into agent instructions
  ([`26f5537`](https://github.com/digitl-cloud/interloper/commit/26f5537794ff01aa5b19cb45f7dded5d287a4d30))

- **agent**: Never auto-attach a destination — ask, don't reuse silently
  ([`cd58c6d`](https://github.com/digitl-cloud/interloper/commit/cd58c6d27abc5e6b5ea4c816125155320b664e3b))

- **agent**: Scope source listing to the organisation
  ([`ef55226`](https://github.com/digitl-cloud/interloper/commit/ef5522636483a8c5f0d5d8b7b01b2e108b15a4a0))

- **app**: Hide the test button while the OAuth sign-in tab is active
  ([`fe853bd`](https://github.com/digitl-cloud/interloper/commit/fe853bd71500848e9d50ce8dceb8b64e32c0e553))

### Chores

- Allow force-with-lease pushes in agent sessions
  ([`ba39ffe`](https://github.com/digitl-cloud/interloper/commit/ba39ffe860fce77524f676448c7df2245a4636e5))

- **test**: Silence google-adk's self-inflicted BaseAgentConfig warning
  ([`82c6dbf`](https://github.com/digitl-cloud/interloper/commit/82c6dbf1f62b58b00c5f6b07148b9bbf6f792e65))

### Features

- Connection validation with a wizard test step
  ([`288de15`](https://github.com/digitl-cloud/interloper/commit/288de159e141e8cfd7b777917e640f95b11aca9a))

- Discriminator markers for remaining multi-instance components
  ([`f93e47c`](https://github.com/digitl-cloud/interloper/commit/f93e47c7f3bf3abb1e7a41b0d06460f24ebacb62))

- Instance names derive from the discriminator alone
  ([`3d33b4d`](https://github.com/digitl-cloud/interloper/commit/3d33b4d86d08ce418b491538fe62284727f07c70))

- Refuse deleting components that are still in use
  ([`63b317f`](https://github.com/digitl-cloud/interloper/commit/63b317f6c0bb47b84902b0992547b7603d7263ec))

- **agent**: Bulk multi-account sources and the job that schedules them
  ([`3a42e93`](https://github.com/digitl-cloud/interloper/commit/3a42e93c2d24955344e2218cf5e92dbb3fffca1c))

- **agent**: Collection agent consults the catalog specialist as a tool
  ([`0330824`](https://github.com/digitl-cloud/interloper/commit/033082495fdc22edee672391ad9c9e1b5bbdc054))

- **agent**: Confirmation summary card for creations
  ([`12d15dd`](https://github.com/digitl-cloud/interloper/commit/12d15dd62296ec8541d057ba9872c8571202c7bf))

- **agent**: Connection setup through the chat
  ([`8f0a73f`](https://github.com/digitl-cloud/interloper/commit/8f0a73fd4d37fed4b7e694f8fe11f355f4f88a29))

- **agent**: Conversational source setup
  ([`db35a78`](https://github.com/digitl-cloud/interloper/commit/db35a78d0342025a62137296b08fbc065c55f93c))

- **agent**: One source-setup flow — the account selection decides plurality
  ([`7a6fa91`](https://github.com/digitl-cloud/interloper/commit/7a6fa91169d39bee54fc5065187a6aa3df828cc3))

- **agent**: Scheduling agent creates jobs too
  ([`b5d5272`](https://github.com/digitl-cloud/interloper/commit/b5d527292dc344acefebd2826cb449b71b489770))

- **agent**: Shared presentation rules for all sub-agents
  ([`d642b82`](https://github.com/digitl-cloud/interloper/commit/d642b82142958539c26b92d49c221ca78a4f3c21))

- **agent**: The agent validates connections with the check hook
  ([`9fa3f8f`](https://github.com/digitl-cloud/interloper/commit/9fa3f8f75ad59fdbb368c31adebe98bc088e7dd5))

- **app**: Connect card gates creation on the candidate check
  ([`8e10ca5`](https://github.com/digitl-cloud/interloper/commit/8e10ca5d1aa4c8d4a4e50369c23e86d3c4a2079d))

- **google-cloud**: Google Cloud Storage destination
  ([`db5e78c`](https://github.com/digitl-cloud/interloper/commit/db5e78c5bb22d9f5dad78a702cfe2f20c38b05ee))

### Refactoring

- **agent**: Agents split by space, tool names drop the prefixes
  ([`07dc4a2`](https://github.com/digitl-cloud/interloper/commit/07dc4a29921631e239210de615df10a08cd681ea))

- **agent**: Compact COLLECTION_INSTRUCTION, same behavior
  ([`a83004c`](https://github.com/digitl-cloud/interloper/commit/a83004c5325d346bfe9abdb792686eb7593d9516))

- **agent**: Compact the remaining agent instructions, same behavior
  ([`571e0ea`](https://github.com/digitl-cloud/interloper/commit/571e0ea6bf03a56ed8cb49b735938ec0cf704471))

- **agent**: Connection check hydrates through the store
  ([`53e4912`](https://github.com/digitl-cloud/interloper/commit/53e491244bf5a057ed4e70796142f1652361b0a4))

- **agent**: Generic component tools in flat catalog/collection modules
  ([`427937d`](https://github.com/digitl-cloud/interloper/commit/427937d2b1f6de1ddad5f99774129361467b36f9))

- **agent**: Merge actions and operations tools into scheduling
  ([`a247e7a`](https://github.com/digitl-cloud/interloper/commit/a247e7aa63a61fc72dcec926b242b19556474913))

- **agent**: Tools organized into catalog and collection subpackages
  ([`b31671e`](https://github.com/digitl-cloud/interloper/commit/b31671ec0b203283e697b63d98303eb65d8ac72d))

- **agent**: Tools split by component kind, catalog/collection taxonomy
  ([`aff8da9`](https://github.com/digitl-cloud/interloper/commit/aff8da9a658e53c7d39cca433a97e73da8a646a9))

- **api**: Fold resolve and check into routes/components.py
  ([`59a251b`](https://github.com/digitl-cloud/interloper/commit/59a251b33a0c068fedc311a3d26cd826ff4d09ac))

- **api**: Serve resolve and check under /components
  ([`922b955`](https://github.com/digitl-cloud/interloper/commit/922b95534ab833b43f33ab56c36124032dc3051c))

- **app**: Agent cards adopt the wizard's design language, compacted
  ([`81b0741`](https://github.com/digitl-cloud/interloper/commit/81b0741b39de316538bed32447818cf8911d4ba9))

- **app**: Consolidate table column badges
  ([`8f54787`](https://github.com/digitl-cloud/interloper/commit/8f5478736fc02ca59de2a8335b93b63ed1cd307f))

- **app**: Full-width test button directly under the credentials
  ([`5945a21`](https://github.com/digitl-cloud/interloper/commit/5945a21016f2e605e28d2c5ac6e8524fe9818e5f))

- **app**: Namespace root components
  ([`46f2f54`](https://github.com/digitl-cloud/interloper/commit/46f2f54a810ad668e9bd231e8507e6951447872d))

- **app**: Regorganize stepper details step sections
  ([`21a4a32`](https://github.com/digitl-cloud/interloper/commit/21a4a32132ef4b72c7586159b298aa96a490b8e8))

- **app**: Rename the catalog page to collection
  ([`97f3696`](https://github.com/digitl-cloud/interloper/commit/97f369628f0b2cc341f28dce8a2c9d1c123f7398))

- **app**: Surface config errors via Nuxt UI form validation
  ([`9787f54`](https://github.com/digitl-cloud/interloper/commit/9787f545547e816a015bfa1fe34157c87c1113af))

- **app**: Test connection via a button on the details step
  ([`7e9cfbf`](https://github.com/digitl-cloud/interloper/commit/7e9cfbf0088195c1341966c04da865ef0dabe407))

- **oauth**: One owner for the provider env convention
  ([`5e0d47b`](https://github.com/digitl-cloud/interloper/commit/5e0d47b4508ebc405aa6824cbe17ba173735fbf3))


## v0.32.0 (2026-07-10)

### Bug Fixes

- **api**: Warn when an invitation email is skipped because SMTP is unconfigured
  ([`e97d4eb`](https://github.com/digitl-cloud/interloper/commit/e97d4eb5f7498322efed56e31faba8b5dca4afb1))

- **app**: Bump vue-router to v5 to match nuxt 4.4
  ([`bbb5abd`](https://github.com/digitl-cloud/interloper/commit/bbb5abde5733e3445e892a6062f3c92d00bd1e0a))

- **app**: Keep the table empty state stable during background refetches
  ([`53387fd`](https://github.com/digitl-cloud/interloper/commit/53387fdd5de9e67ea8162a67d00a589c1aed7332))

- **core**: DAG.from_spec follows the construction grammar
  ([`df4adb7`](https://github.com/digitl-cloud/interloper/commit/df4adb7b7e1fae40b2becb8e271b63316587f6a8))

- **core**: Scope runner on_event delivery to its own run
  ([`2740e7b`](https://github.com/digitl-cloud/interloper/commit/2740e7bb8588f73c2a01191986b8d28b639a4c05))

- **core**: Tear down the full dev process tree on shutdown
  ([`57b636f`](https://github.com/digitl-cloud/interloper/commit/57b636f79d8190cb54ffbffcec80b1c9773b15f0))

- **db**: Refresh organisation before expunge in accept_invitation
  ([`3285515`](https://github.com/digitl-cloud/interloper/commit/3285515c40f9d198152d28b95c78dddd485a0c2a))

- **db**: Stamp the job's last_run_at when a run completes
  ([`2e70c8e`](https://github.com/digitl-cloud/interloper/commit/2e70c8e6becfffcae9651340b221ae4dd0760175))

- **dev**: Make host-harness runs executable
  ([`0ad9af2`](https://github.com/digitl-cloud/interloper/commit/0ad9af26b70b2702b14ef924a1d72bb19962d075))

- **k8s**: Exclude kubernetes client 36.0.0 with broken in-cluster auth
  ([`0fd4435`](https://github.com/digitl-cloud/interloper/commit/0fd4435c4d6740cd689ce05b46f1dd065d5cdad7))

### Chores

- **db**: Drop alteration migrations, keep only fresh-provisioning bootstrap
  ([`deebf40`](https://github.com/digitl-cloud/interloper/commit/deebf4055de7bf41753da1725adbce9f982bcdd5))

### Code Style

- Collapse 3-line section comments into one-line headers
  ([`54fcfde`](https://github.com/digitl-cloud/interloper/commit/54fcfde2f0e678f73d8dc51bddce4dbff713a5eb))

- Organize interloper-core modules with comment sections
  ([`79064db`](https://github.com/digitl-cloud/interloper/commit/79064db49b54489e6710a60a67e213586760d695))

### Documentation

- Hooks feature page
  ([`891c16f`](https://github.com/digitl-cloud/interloper/commit/891c16f2cb96b4e3ffebfa2a5ddddbacc539aab0))

### Features

- Component-model consistency debts
  ([`6b3661a`](https://github.com/digitl-cloud/interloper/commit/6b3661ac89c7ba8597fa13147b2a9897149de693))

- Discriminator fields drive per-instance table names and display names
  ([`f696d27`](https://github.com/digitl-cloud/interloper/commit/f696d27a42ba4998559324cf4c9dc7eb2c7ddaae))

- Generic component store and /components API
  ([`97dcfbd`](https://github.com/digitl-cloud/interloper/commit/97dcfbd5ff1a086456453d4d704807377f70414d))

- Hook evaluator in the scheduler
  ([`18cad23`](https://github.com/digitl-cloud/interloper/commit/18cad2307a321187e904f7334a1b2b3cc5490e3e))

- Hooks page and definition-driven state columns
  ([`37d9eff`](https://github.com/digitl-cloud/interloper/commit/37d9eff3cd2f9240e317788ad894411883501c5f))

- New icon
  ([`3b29578`](https://github.com/digitl-cloud/interloper/commit/3b29578bf01d69948d5ba6a2d68a9487ab4a4386))

- One registry primitive and the Serializable/Component split
  ([`376407d`](https://github.com/digitl-cloud/interloper/commit/376407d6f5ebf64a704445eb2d54d3c0630d8a37))

- Per-instance asset table names via Source.asset_table
  ([`5e144af`](https://github.com/digitl-cloud/interloper/commit/5e144af4018de2bc75bd1181dbb7914c2c662db1))

- Realtime updates for components
  ([`dd2cfb5`](https://github.com/digitl-cloud/interloper/commit/dd2cfb5c76eebb2a0f7e1653e13cffe304f070f3))

- Registration is two entry-point groups
  ([`deface2`](https://github.com/digitl-cloud/interloper/commit/deface20d46c4199c5779bae9021f1182bcb0ba2))

- Relation fields follow the kind vocabulary
  ([`198da51`](https://github.com/digitl-cloud/interloper/commit/198da515a093940ff506063636dcf3a370c49380))

- Runs target any runnable component
  ([`a07c9f9`](https://github.com/digitl-cloud/interloper/commit/a07c9f9814f71094a4c9c53166eed5e61c31faa3))

- Super-admins join organisations without an invitation
  ([`42e0c75`](https://github.com/digitl-cloud/interloper/commit/42e0c754fe5c26d81e6790f51c0dc9507edb8808))

- Unify component persistence into components + component_relations
  ([`7a45639`](https://github.com/digitl-cloud/interloper/commit/7a45639c4f7291889b0b330b91f5c9c1dc0dbb00))

- Unify the run manifest with ComponentSpec and Job
  ([`65d2400`](https://github.com/digitl-cloud/interloper/commit/65d240024813295bad8768c87abcf76f630cd2fc))

- **app**: Consume the generic /components API
  ([`df711b3`](https://github.com/digitl-cloud/interloper/commit/df711b3c212b2968e928684eed29f158990d1c75))

- **app**: Render relation pickers and asset config from definitions
  ([`aabaa08`](https://github.com/digitl-cloud/interloper/commit/aabaa082a39edeec2c7e472824e60dd76c79fb10))

- **app**: Run any component from the UI
  ([`86afe7b`](https://github.com/digitl-cloud/interloper/commit/86afe7b98ad27fe31b23d50770476c5b6ed54804))

- **app**: Source form derives the instance name from the discriminator
  ([`1b9dbe4`](https://github.com/digitl-cloud/interloper/commit/1b9dbe43fe9e75442b8b9ee38af30e24db8ce099))

- **core**: Add Job component and catalog built-ins
  ([`4c8003f`](https://github.com/digitl-cloud/interloper/commit/4c8003f54dff6a97bef5df4218bf945fe2dfcb35))

- **core**: Assets self-describe; relation vocabularies carry declared slots
  ([`47298ad`](https://github.com/digitl-cloud/interloper/commit/47298adf9b27495f1ddc1b0a1b8ff9d3ae127ab7))

- **core**: Hook component kind
  ([`543990c`](https://github.com/digitl-cloud/interloper/commit/543990c96cc3f61e998bec43d5e809b170ca285b))

- **core**: Kind registry as the single authority on component kinds
  ([`0ff2bf6`](https://github.com/digitl-cloud/interloper/commit/0ff2bf6b95b0cc3a1fb0c2254706afc8cc6f6860))

- **core**: Self-describing component kinds
  ([`f106b72`](https://github.com/digitl-cloud/interloper/commit/f106b72f354928db755731a0b77555a5c0b7b6d2))

### Refactoring

- Dedupe entity authorization and shared API response plumbing
  ([`485d0b4`](https://github.com/digitl-cloud/interloper/commit/485d0b4f8206363a5b254394464c7467b40053d7))

- **core**: Compile runnable specs in the DAG domain
  ([`9f380d8`](https://github.com/digitl-cloud/interloper/commit/9f380d8f08a6fb0c895ebf155fae590df9b01c09))

- **core**: Oauth builtins module becomes oauth.providers
  ([`75c9a53`](https://github.com/digitl-cloud/interloper/commit/75c9a53e705bf3e4160d9f917a32d18af4e5812f))

- **core**: The target verb moves from Hook to TriggerHook
  ([`6d052b0`](https://github.com/digitl-cloud/interloper/commit/6d052b0cf4e7e36a3cd68ac44a443df1a8cdb0d7))

- **db**: Store owns its engine, one session policy, honest contracts
  ([`1473d3e`](https://github.com/digitl-cloud/interloper/commit/1473d3e3d376f03183287c6826cce11bbbdae7bb))

- **db**: Typed AssetExecution read model over the view
  ([`bb7a3a5`](https://github.com/digitl-cloud/interloper/commit/bb7a3a519553b83db27c74cb8a4223cc51309d33))

- **scheduler**: Shared controller loop, one terminal path, store-owned sessions
  ([`71c769b`](https://github.com/digitl-cloud/interloper/commit/71c769b23d4e83912bd6dc59624834af54925e59))


## v0.31.0 (2026-07-06)

### Bug Fixes

- **app**: Root redirect to /graph
  ([`472e39f`](https://github.com/digitl-cloud/interloper/commit/472e39f2001a482a3f65ced73525ebffcadf04ea))

### Features

- Bootstrap super-admins from INTERLOPER_AUTH_SUPER_ADMIN_EMAILS
  ([`123ce1d`](https://github.com/digitl-cloud/interloper/commit/123ce1d08ee446ab13af18b08e159e35f5a712e4))


## v0.30.1 (2026-07-03)

### Bug Fixes

- **chart**: Move agent values from api.agent to the root
  ([`a5297ba`](https://github.com/digitl-cloud/interloper/commit/a5297ba9b73a64283ed6555ddb0607f86d72e092))


## v0.30.0 (2026-07-03)

### Features

- Gate the agent behind settings with a configurable model
  ([`5c38108`](https://github.com/digitl-cloud/interloper/commit/5c381087ea8307171cee092fa7d4a7971c39133d))


## v0.29.0 (2026-07-03)

### Bug Fixes

- **app**: Catalog asset panel spans the full content height
  ([`4c1bed3`](https://github.com/digitl-cloud/interloper/commit/4c1bed3a0453c1a3fafb4c7a77e65838e403dec5))

### Features

- **app**: Docked agent chat panel that pushes the layout
  ([`cf81f8a`](https://github.com/digitl-cloud/interloper/commit/cf81f8a12b6934d50b65dc38573a45ade8a577f4))

- **app**: Redesign the UI to match the Claude Design system
  ([`99a4237`](https://github.com/digitl-cloud/interloper/commit/99a4237ae3ae64358af7200d8e0a1060c51c90b1))

- **app**: Remove the top mode switcher and the analytics pages
  ([`13065b4`](https://github.com/digitl-cloud/interloper/commit/13065b483365c72e495a33e0e6187f2422e41efa))


## v0.28.0 (2026-07-02)

### Bug Fixes

- **app**: Oauth popup flow reports cancel and failure to the opener
  ([`c8030bf`](https://github.com/digitl-cloud/interloper/commit/c8030bf065819957c779b762fceccb261f5352ac))

- **assets**: Google-ads connection resolves its own app creds env vars
  ([`d7a1da4`](https://github.com/digitl-cloud/interloper/commit/d7a1da444b491e63adf84ff2ec82b8b0cdcf0f95))

### Chores

- **assets**: Improve connections fields labels
  ([`6d71956`](https://github.com/digitl-cloud/interloper/commit/6d71956633a0540865a83e1654b7686c03b3cd32))

### Features

- Sync-callable run/materialize entrypoints backed by an il.run bridge
  ([`982df84`](https://github.com/digitl-cloud/interloper/commit/982df845af6e141a1fe1f9214371a9e07aee5a5b))

### Refactoring

- **assets**: Move awin advertiser id to a source FetchField
  ([`2f9adba`](https://github.com/digitl-cloud/interloper/commit/2f9adba7d93338a7b52a33e709da319790c71698))


## v0.27.0 (2026-07-01)

### Bug Fixes

- Follow redirects in OAuth token exchange
  ([`385bb7c`](https://github.com/digitl-cloud/interloper/commit/385bb7cbfd8323d3f742e77316ed3a7301883356))

### Features

- **assets**: Add Google Ads OAuth sign-in; scope developer tokens per connection
  ([`304db0d`](https://github.com/digitl-cloud/interloper/commit/304db0d1abba98622db6c5a6864540054a9ecccb))


## v0.26.0 (2026-07-01)

### Documentation

- Add a comment-sparingly convention to AGENTS.md
  ([`0313bba`](https://github.com/digitl-cloud/interloper/commit/0313bbac51c0330f6d99f906bb6ad64e7cb9687d))

### Features

- **assets**: Make service_account_key a JsonField instead of a SecretField
  ([`d5a74d0`](https://github.com/digitl-cloud/interloper/commit/d5a74d089c40a7e92a1eaf2026caa4ea9f90859c))

### Refactoring

- Make OAuth credential fields required, env-injected before validation
  ([`31bdb94`](https://github.com/digitl-cloud/interloper/commit/31bdb9427ec06d75014f3eeb09da79b462927936))


## v0.25.1 (2026-07-01)

### Bug Fixes

- **chart**: Make INTERLOPER_POSTGRES_PASSWORD secret ref optional
  ([`4940685`](https://github.com/digitl-cloud/interloper/commit/494068569cf580cb25b5db7778b31363200784e4))


## v0.25.0 (2026-07-01)

### Chores

- **ci**: Add optional force bump input to release workflow
  ([`2396336`](https://github.com/digitl-cloud/interloper/commit/23963362471a759b3a2f69006a2f317f427acde7))

### Features

- In-house developer_token fallback for Bing Ads sign-in
  ([`9837379`](https://github.com/digitl-cloud/interloper/commit/98373792420047701ad0cef1bbaf8dceab87a46e))

- **chart**: Add extraEnvFrom hook for api and scheduler
  ([`8cb0ac9`](https://github.com/digitl-cloud/interloper/commit/8cb0ac9f21c2ae86d9099c3f308bef73da81f388))


## v0.24.1 (2026-06-30)

### Refactoring

- Prefix connector OAuth provider env vars with INTERLOPER_
  ([`c537d35`](https://github.com/digitl-cloud/interloper/commit/c537d352102089eb7a95e1240aa219c5293ce781))

- Split OAuth connection bases and drive the form from a fields mapping
  ([`3b37f2d`](https://github.com/digitl-cloud/interloper/commit/3b37f2d0c866c0ea3be5eff4fcc87c70e8a2ea7b))


## v0.24.0 (2026-06-30)

### Features

- Documentation site at docs.interloper.dev
  ([`ad2d0d1`](https://github.com/digitl-cloud/interloper/commit/ad2d0d1f08c8441726133faa9afa949a71431a6a))


## v0.23.1 (2026-06-29)

### Bug Fixes

- Hide OAuth app credentials in sign-in mode
  ([`7fa55ba`](https://github.com/digitl-cloud/interloper/commit/7fa55ba0442ab0d70ecf5df12d8edcda158343e9))


## v0.23.0 (2026-06-29)

### Bug Fixes

- Coerce partition values to dates for time-partitioned assets
  ([`ac07f4a`](https://github.com/digitl-cloud/interloper/commit/ac07f4ace15bad4affefe1ac7f9653e88921c5e1))

- Expose annotation-declared resource slots in component definitions
  ([`6200779`](https://github.com/digitl-cloud/interloper/commit/6200779a5a51e7dea39be1d5fd955fe7f1b70710))

### Features

- Async pagination for the TikTok Ads connector
  ([`5919776`](https://github.com/digitl-cloud/interloper/commit/59197764dc1b67bb9d5f6d924c5bf576a53cb1e3))

- Async-native connectors and a REST pagination architecture
  ([`d979369`](https://github.com/digitl-cloud/interloper/commit/d9793690425821c5004d728fee959448aba25254))

- Make the execution engine async-native and unify runners
  ([`bcf03f2`](https://github.com/digitl-cloud/interloper/commit/bcf03f243ff77e24f9d4cdb35c0c277c715a21c6))

- **app**: Add a run dependency graph view
  ([`3855631`](https://github.com/digitl-cloud/interloper/commit/3855631bd7fbd7da6ba663e13d1ef04e70e3b545))

### Refactoring

- Resolve FetchField options via connection provider methods
  ([`9893fa1`](https://github.com/digitl-cloud/interloper/commit/9893fa1c4886a4470af2e17c8ddfe66f983ae06f))

- **assets**: Move bing-ads account to the source and surface API errors
  ([`5cd8893`](https://github.com/digitl-cloud/interloper/commit/5cd88931675723a5b86c27e885d043ee5d4ab09d))


## v0.22.0 (2026-06-25)

### Features

- Add All / Lifecycle / Errors / Logs tabs to run events
  ([`6e8349a`](https://github.com/digitl-cloud/interloper/commit/6e8349a4ef1d2b8df73f081dc79bd40540c882f2))

- Filter run assets and events by status
  ([`3b42874`](https://github.com/digitl-cloud/interloper/commit/3b42874bfbdf83e8e822dc27b8454e30f827cbbb))

- **app**: Add run summary header card
  ([`b769104`](https://github.com/digitl-cloud/interloper/commit/b769104de1cde1eaaa2b45a6ecf58f7d84966984))


## v0.21.0 (2026-06-25)

### Bug Fixes

- JSON-encode nested values for str-typed schema fields in conformer
  ([`c548f10`](https://github.com/digitl-cloud/interloper/commit/c548f1028fb53fd19d443be42fe7a9920938ea3f))

- **app**: Focus graph only on the open-panel asset, not source expansion
  ([`7ae324b`](https://github.com/digitl-cloud/interloper/commit/7ae324b4bb33c5d6be8403145a1fff9b74f9e453))

- **app**: Tune timeline success color, unclip 0 tick, align scrollbar
  ([`9d046c6`](https://github.com/digitl-cloud/interloper/commit/9d046c66e8e816cd40192a4efcee29233e2f770f))

### Code Style

- **app**: Collapsible Materialization section with status + history
  ([`08b75b7`](https://github.com/digitl-cloud/interloper/commit/08b75b755b6226fd5349a6f66456e59fb6956069))

- **app**: Focus-on-select graph edges, blue selection, drop status dot
  ([`d69a78b`](https://github.com/digitl-cloud/interloper/commit/d69a78be93b7c2ff96372846e4e9387569cae2bc))

- **app**: Match graph node design — elevation, icon tiles, contrast
  ([`138c29b`](https://github.com/digitl-cloud/interloper/commit/138c29bb8ac7c0c7d4f3c4378e0c6ac50ddf765f))

- **app**: Match Latest materialization card to panel widgets
  ([`768f482`](https://github.com/digitl-cloud/interloper/commit/768f482ea64e167feb744c5f133c2ca67e9db9c3))

- **app**: Reorder asset-panel sections by relevance
  ([`b5bd458`](https://github.com/digitl-cloud/interloper/commit/b5bd4588af40b2d2594476a0b455134084a77146))

- **app**: Replace asset-panel metrics with a Latest materialization card
  ([`7413356`](https://github.com/digitl-cloud/interloper/commit/7413356dc1a46a64773ca32a215bf41cb18d0dc5))

- **app**: Show job name in Latest materialization meta
  ([`6f4dc5c`](https://github.com/digitl-cloud/interloper/commit/6f4dc5ced4c142e34a98b6943731057126b377a9))

- **app**: Unify graph toolbar controls, left-aligned
  ([`344642d`](https://github.com/digitl-cloud/interloper/commit/344642df9fc1a0a8589cb066640eb608676d78eb))

### Documentation

- Agents run the dev app on a non-3000 port
  ([`e2bfd3f`](https://github.com/digitl-cloud/interloper/commit/e2bfd3f8943c5a2eab18b95968bbf5878e743d5e))

### Features

- Detect and surface catalog-key drift for sources and assets
  ([`0b68718`](https://github.com/digitl-cloud/interloper/commit/0b6871873d2ed78ab74eac875e932a0f7e774d80))

- **app**: Add graph toolbar filters and Topology/Status view modes
  ([`a88f9c6`](https://github.com/digitl-cloud/interloper/commit/a88f9c604bc28625d65d87777c3ca7153294cc9b))

- **app**: Add List/Graph/Nodes expand modes, redesign source cards
  ([`85a6132`](https://github.com/digitl-cloud/interloper/commit/85a61323e38b018351e4c094a44943c18618d807))

- **app**: Enrich asset detail panel with status, metrics, runs
  ([`178ff64`](https://github.com/digitl-cloud/interloper/commit/178ff648c23fc36a628798ea77b4563ca4f89400))

- **app**: Rewrite ExecutionTimeline as a native Gantt chart
  ([`6c47f24`](https://github.com/digitl-cloud/interloper/commit/6c47f242d7d7204c55ff4240a8e68e93caf54dca))

### Refactoring

- Drop "metadata" asset terminology in favor of "entity"
  ([`5c85624`](https://github.com/digitl-cloud/interloper/commit/5c85624929ce79e5b02a62a45d00fe122c57fa4d))

- **app**: Extract reusable GraphCanvas from AssetGraph
  ([`b08b76e`](https://github.com/digitl-cloud/interloper/commit/b08b76e1169967c66a3bea72f7418f9987ae1a80))


## v0.20.0 (2026-06-23)

### Chores

- Remove oauthconnection field description
  ([`3b0c781`](https://github.com/digitl-cloud/interloper/commit/3b0c7811e59af23d756a2ed2a563f999e5f577b9))

### Documentation

- Document the asset naming/tag convention in AGENTS.md
  ([`86657b2`](https://github.com/digitl-cloud/interloper/commit/86657b2691ace4a6a48dc1c6ec1610d75ba9d866))

### Features

- **app**: Add interactive column sorting to client-side tables
  ([`10e774e`](https://github.com/digitl-cloud/interloper/commit/10e774e3863d8fee268d32677908a426705ad83b))

### Refactoring

- Apply _stats convention to amazon_ads reports
  ([`68cec68`](https://github.com/digitl-cloud/interloper/commit/68cec68d4c49001c8e3fe8b20722014b1417e5f8))


## v0.19.0 (2026-06-22)

### Bug Fixes

- **ci**: Build frontend SPA on native arch to stop multi-arch hang
  ([`ba58c24`](https://github.com/digitl-cloud/interloper/commit/ba58c2488223d0eb8aa869988e69341bfc5180dd))

### Features

- **app**: Add type column with logo to sources and destinations tables
  ([`782a2a8`](https://github.com/digitl-cloud/interloper/commit/782a2a8a1e13e2a7b8261c65e85b3a2b2a8f126a))


## v0.18.0 (2026-06-22)

### Bug Fixes

- Bump tailwindcss to 4.3.1 to silence Node 26 module.register deprecation
  ([`16cbc1e`](https://github.com/digitl-cloud/interloper/commit/16cbc1e962cfdbd29760b03d9cdfee55ccaab4a3))

- Encrypt resources by default and fail closed without an encryption key
  ([`9f59aa5`](https://github.com/digitl-cloud/interloper/commit/9f59aa5495b8d99263f288563789eb131f468429))

- Resolve in-house oauth app secret from env, never ship it to the browser
  ([`b2dc156`](https://github.com/digitl-cloud/interloper/commit/b2dc156968c9b268f157b2bab31c3860606a952a))

### Documentation

- Add asset naming map (interloper <-> digitlcloud-connectors)
  ([`1e6017c`](https://github.com/digitl-cloud/interloper/commit/1e6017c1fe5e72bf4310b0342df4faa45e28a6c2))

### Features

- Gate org-bespoke content on the selected organisation
  ([`6f418c3`](https://github.com/digitl-cloud/interloper/commit/6f418c326be0dacff814fa38ff6d5ef5c306871a))

### Refactoring

- Publish one image per role, flavors as tag suffixes
  ([`7f8a465`](https://github.com/digitl-cloud/interloper/commit/7f8a465d2eda113fc8416070847100fa1edad5fb))

- Reduce unimplemented (fake_data) sources to empty source classes
  ([`54327f0`](https://github.com/digitl-cloud/interloper/commit/54327f09e46a67fa5ccdc00e57bc97700b80e958))

- Rename assets to stats/entity/event convention
  ([`aba8ac8`](https://github.com/digitl-cloud/interloper/commit/aba8ac8d1717ef7552049824faaf107d71b89a5a))


## v0.17.0 (2026-06-18)

### Bug Fixes

- Coerce tiktok stat_time_day to a date for the destination
  ([`4b03e16`](https://github.com/digitl-cloud/interloper/commit/4b03e16fbed4dce7f2df66368c76f1a14f558cf9))

- **api**: Install agent extra in api image so /agent routes mount
  ([`0c26689`](https://github.com/digitl-cloud/interloper/commit/0c266892d8d49f007726c4774a59389f1113d236))

### Features

- Enable oauth sign-in for tiktok ads connection
  ([`08124ee`](https://github.com/digitl-cloud/interloper/commit/08124ee3bf6d14b49dd4f660ebd3641f000207ec))

- **api**: Add criteo/advertisers FetchField endpoint
  ([`8032ba3`](https://github.com/digitl-cloud/interloper/commit/8032ba3845d62f53062ffa1d3662065262fb0ab8))


## v0.16.0 (2026-06-17)

### Bug Fixes

- Exclude framework resources field from asset schema
  ([`5e7ff08`](https://github.com/digitl-cloud/interloper/commit/5e7ff08372953a7e8c960c5dedd3ecec117ddb64))

- Normalize columns + return native records for adservice/adup/awin
  ([`5e96949`](https://github.com/digitl-cloud/interloper/commit/5e9694958c00bbddcce56b5521c14f2ff5a8718c))

- Normalize mixed-timezone datetimes to UTC in the conformer
  ([`a583e80`](https://github.com/digitl-cloud/interloper/commit/a583e805566d175d14c4b8f1a8858a42ae2255c1))

- Port the full Bing Ads report schema
  ([`d366b59`](https://github.com/digitl-cloud/interloper/commit/d366b59741a757b941f344a61b05033414a7ed4a))

- Resolve .env from working directory in CLI
  ([`fc2f51e`](https://github.com/digitl-cloud/interloper/commit/fc2f51ef71f451c1de250705b8e9868713394de6))

### Chores

- **google-cloud**: Read_representation on decorator
  ([`fdb2ace`](https://github.com/digitl-cloud/interloper/commit/fdb2ace4a5691ab3d208e6be3874c3b8abfd98bf))

### Features

- Add impact/programs external API route
  ([`ac4ef74`](https://github.com/digitl-cloud/interloper/commit/ac4ef7418a658b3307ffe5ef3bc5d5392784b3bd))

- Implement bing_ads ad performance report
  ([`c94df6e`](https://github.com/digitl-cloud/interloper/commit/c94df6e1182801cf356729da495d753e985e685b))

- Implement criteo source
  ([`a218acd`](https://github.com/digitl-cloud/interloper/commit/a218acd889bb9b9fe8ae49f11451a8743b0769cf))

- Implement facebook ads source
  ([`1fa674b`](https://github.com/digitl-cloud/interloper/commit/1fa674bb66c3763ae42686910f692ee7e29e658c))

- Implement impact source
  ([`a9ae182`](https://github.com/digitl-cloud/interloper/commit/a9ae182baabe169947b2e17c837d3dfe955ca041))

- Implement replace_empty_strings/replace_empty_dicts normalizer options
  ([`0e5d268`](https://github.com/digitl-cloud/interloper/commit/0e5d268865e2408666d587e8d4fc0bdcef726fff))

- Implement snapchat ads source
  ([`716bdf3`](https://github.com/digitl-cloud/interloper/commit/716bdf3a18f01f283b73c34d766d10d99c17c7bc))

- Implement tiktok ads source
  ([`ffe4c45`](https://github.com/digitl-cloud/interloper/commit/ffe4c452e8977544eda9ad993d780965a7ac0fc4))

- Manifest resources/destinations registry with refs and auto-use
  ([`08a468f`](https://github.com/digitl-cloud/interloper/commit/08a468f559d780f35fcdf66681aed32b59a1cf5a))

- **api**: Add tiktok-ads/advertisers FetchField endpoint
  ([`b1ef2c7`](https://github.com/digitl-cloud/interloper/commit/b1ef2c7990aecf4e585ebf9482f9927134ccb8dd))

### Refactoring

- Inline impact report-export IDs into the assets
  ([`e6d52e3`](https://github.com/digitl-cloud/interloper/commit/e6d52e358aa7a632fdec6511ba20f5e02d5dff80))

- Move facebook actions-pivot into a custom normalizer
  ([`845c459`](https://github.com/digitl-cloud/interloper/commit/845c459e301c01f50b5bfd5e2ba567bdd30c25a7))

- Move snapchat report framing into a custom normalizer
  ([`a5fef78`](https://github.com/digitl-cloud/interloper/commit/a5fef786959d75ad5790bbbda269d6c04d420457))

- Return native records from amazon/criteo assets
  ([`2ad0e36`](https://github.com/digitl-cloud/interloper/commit/2ad0e3617f79db6cb062578b033c86c51a603d30))


## v0.15.1 (2026-06-12)

### Bug Fixes

- Route resource kwargs into slots and type-check by-name trickle
  ([`e7540ce`](https://github.com/digitl-cloud/interloper/commit/e7540cef7d275e570d1ac4ad10fe2b40f0857ee9))

### Chores

- Sync uv.lock with released workspace versions
  ([`7e818c0`](https://github.com/digitl-cloud/interloper/commit/7e818c0e75c3ed34cfd81d2d04373edef7e84dc7))

### Continuous Integration

- Regenerate uv.lock in the release commit
  ([`cbf2b27`](https://github.com/digitl-cloud/interloper/commit/cbf2b276c398d3183f2d98104bbede2b1b3eceb7))


## v0.15.0 (2026-06-12)

### Features

- Declarative run manifest for ad-hoc DAG materialization
  ([`aa53003`](https://github.com/digitl-cloud/interloper/commit/aa53003c041fa63fdcfd16ed020650a0eedc3d9c))

- Stream run events through the logger in the run CLI
  ([`43ddd59`](https://github.com/digitl-cloud/interloper/commit/43ddd594d56d844892fdb9618b8a9409246ffa0b))

### Testing

- Drain in-flight events before capturing in k8s terminal-event tests
  ([`082d22a`](https://github.com/digitl-cloud/interloper/commit/082d22a021466071d97edbdb89e1d3c35164fbe4))


## v0.14.0 (2026-06-11)

### Bug Fixes

- List BigQuery projects via the BigQuery API instead of Resource Manager
  ([`bfbac09`](https://github.com/digitl-cloud/interloper/commit/bfbac099e1771370a35cceac6d2c0f2deda3cea3))

### Continuous Integration

- Trigger publish on release published, not the tag push
  ([`fcbacfb`](https://github.com/digitl-cloud/interloper/commit/fcbacfbbb234d949b43288ecd9ca11724441dc1c))

### Features

- Surface Google's error message in the projects fetch route
  ([`ed367bd`](https://github.com/digitl-cloud/interloper/commit/ed367bd1863c5449cdaed33e21c3dbf7416d4c5b))


## v0.13.0 (2026-06-11)

### Continuous Integration

- Split docker/helm publishing into a tag-triggered publish workflow
  ([`b7ecc6d`](https://github.com/digitl-cloud/interloper/commit/b7ecc6d4536013b159763987e26d03432937870f))

### Features

- Fetch BigQuery project options dynamically from the connection
  ([`24137b7`](https://github.com/digitl-cloud/interloper/commit/24137b7b15ec4f5d568add0e921c374228c48869))

- Oauth provider registry, OAuthConnection base, and decorator-level oauth config
  ([`5f6745b`](https://github.com/digitl-cloud/interloper/commit/5f6745bbe0134e969f8173ff31764717c6a88c07))


## v0.12.0 (2026-06-10)

### Bug Fixes

- Load filtered events from the server when a timeline asset is selected
  ([`dcb9f6c`](https://github.com/digitl-cloud/interloper/commit/dcb9f6c7ac0b921cad5a73d97ba02cda8560c875))

### Features

- Persist and display log event level
  ([`74456f0`](https://github.com/digitl-cloud/interloper/commit/74456f0a558f8eba332b9fdb2da8ce2c8d6e1747))

### Refactoring

- Destination backend traits are class-level, not instance config
  ([`7da3999`](https://github.com/digitl-cloud/interloper/commit/7da3999bc60f04cf658f6a7044fc5cd56885b883))

- Partition dispatch as a destination base-class template
  ([`64f5243`](https://github.com/digitl-cloud/interloper/commit/64f524347f469bd526318f133d372c4b7a1f6cd5))


## v0.11.0 (2026-06-10)

### Features

- Write schema descriptions and partitioning to BigQuery tables
  ([`8e6f665`](https://github.com/digitl-cloud/interloper/commit/8e6f665477516903b63633c1810d8420a77178c7))

### Refactoring

- Catalog discovery via entry points
  ([`80f65dd`](https://github.com/digitl-cloud/interloper/commit/80f65ddae1b88d5011574d3f6c4a9b8c4bf049b4))

- Launcher registry via entry points
  ([`2c9d1a4`](https://github.com/digitl-cloud/interloper/commit/2c9d1a43927798420d7b7cb56568ac1a6785374d))

- One conform seam — Conformer resolved from the data's representation
  ([`81176b1`](https://github.com/digitl-cloud/interloper/commit/81176b1bc5fa4fd8606352c4bca22ca5fe452b97))

- Representation seam — pandas-agnostic core, DataAdapter retired
  ([`52eed48`](https://github.com/digitl-cloud/interloper/commit/52eed481c168de6e9c237ca13eda0450669ef93c))

- Runner registry via entry points; canonicalize the kubernetes key
  ([`5ff0ba6`](https://github.com/digitl-cloud/interloper/commit/5ff0ba6ee1f8f00e063ca9868c8768036f8aed4b))


## v0.10.1 (2026-06-10)

### Bug Fixes

- Carry the asset's terminal error into run-level failures (k8s)
  ([`6efe731`](https://github.com/digitl-cloud/interloper/commit/6efe73188b64d73ca3b8a3af7461b316b52d5610))

- Decorators build through the metaclass; Normalizer becomes a Component
  ([`df457ab`](https://github.com/digitl-cloud/interloper/commit/df457ab2af3d4801a5a61b548a6dbfe840236253))

- Timeline asset clicks not filtering events while a run is live
  ([`04682e0`](https://github.com/digitl-cloud/interloper/commit/04682e00bf4959303d8023ae7815b23112ce6675))


## v0.10.0 (2026-06-10)

### Chores

- Migrate type checking from pyright to ty
  ([`9c921eb`](https://github.com/digitl-cloud/interloper/commit/9c921eb8bfadf8adf8389495bcd9913fbefc7d03))

- Update deps
  ([`2757963`](https://github.com/digitl-cloud/interloper/commit/275796352e81e16ab16c0f38d1d1402d5a33e44e))

### Features

- Schema-driven destinations with always-on conform and native DataFrame loads
  ([`f209e24`](https://github.com/digitl-cloud/interloper/commit/f209e2447cd660783249bbbd006862a8589c7148))


## v0.9.0 (2026-06-09)

### Bug Fixes

- Attribute LOG events to their asset so they filter and label correctly
  ([`f9d5d65`](https://github.com/digitl-cloud/interloper/commit/f9d5d651183b99bb47c36de0f7f2f8104de80f06))

### Features

- Skip destination writes when an asset produces no data
  ([`57d26b3`](https://github.com/digitl-cloud/interloper/commit/57d26b349cf9e0908f49172acc51df3e3bfcd6d0))


## v0.8.0 (2026-06-08)

### Bug Fixes

- Create missing runs/events indexes and bound migration lock waits
  ([`1fb1e86`](https://github.com/digitl-cloud/interloper/commit/1fb1e86df31794dd2b10e79cd25de4a1c7d8d570))

- Stop infinite-scroll flicker at the end of the events list
  ([`300d2d2`](https://github.com/digitl-cloud/interloper/commit/300d2d2353a851906c96d216f7822fad9c01faa5))

- **db**: Apply CONCURRENTLY-index migrations during db init/reset
  ([`8d4fe41`](https://github.com/digitl-cloud/interloper/commit/8d4fe411fe7efb6402d9fed7a365e3312969f0a0))

### Features

- Local dev harness with seeded instance (host + docker-compose)
  ([`787c961`](https://github.com/digitl-cloud/interloper/commit/787c961d9da3d674d1b8a2969ea2c7f800ce8716))


## v0.7.0 (2026-06-05)

### Bug Fixes

- Author terminal asset events from the host to stop orphaned executions
  ([`5ea5667`](https://github.com/digitl-cloud/interloper/commit/5ea5667e75dc915b511b2950b84f5dc442f2a24f))

- Paginate run events so outcome events are reachable
  ([`e7ae96f`](https://github.com/digitl-cloud/interloper/commit/e7ae96fe6a57c691146128f50fce80bd4c022dee))

### Documentation

- Document worktree naming convention in AGENTS.md
  ([`06dc98e`](https://github.com/digitl-cloud/interloper/commit/06dc98ebd6be249424b03b7591296c46cdcfa097))

- Require squashing branch commits as progress is made
  ([`3819396`](https://github.com/digitl-cloud/interloper/commit/3819396ab23b807edb1c32b6622fa9a477f6f970))

### Features

- Add retry for failed runs
  ([`d0b0934`](https://github.com/digitl-cloud/interloper/commit/d0b093440b74a592c34b730a9058a36f08b8d897))

- Assign stable event ids and persist events idempotently
  ([`ae0bd90`](https://github.com/digitl-cloud/interloper/commit/ae0bd90f72753ffbcf01a224e00f2a7e1c6fd411))


## v0.6.0 (2026-06-04)

### Bug Fixes

- Paginate runs table on executions page
  ([`b2abb2c`](https://github.com/digitl-cloud/interloper/commit/b2abb2ca8222b4d1cd0afc0b668cc013e7a69d58))

- Refetch org-scoped stores when switching organisation
  ([`bfac91c`](https://github.com/digitl-cloud/interloper/commit/bfac91cbe4087d5c1f7d45524758414adb56c9e6))

### Code Style

- Tighten admin breadcrumb spacing
  ([`eb878ef`](https://github.com/digitl-cloud/interloper/commit/eb878eff02f7f40a147fd9369b02dda512443ba8))

### Features

- Add breadcrumbs to admin pages
  ([`46837b9`](https://github.com/digitl-cloud/interloper/commit/46837b963f4fe1e55a74f0a15ee3eea1be6963a4))

- Add platform-wide super-admin role
  ([`196fcfa`](https://github.com/digitl-cloud/interloper/commit/196fcfa6bfce308f0cbe9d04b7a5371da2781a1e))

### Refactoring

- Restyle sidebar org & user controls as dropdown menus
  ([`ef29d12`](https://github.com/digitl-cloud/interloper/commit/ef29d123061c116aec3709db2aeebdd7c9430e21))


## v0.5.0 (2026-06-03)

### Chores

- **app**: Remove dead oauth runtimeConfig from nuxt.config.ts
  ([`01ed43f`](https://github.com/digitl-cloud/interloper/commit/01ed43fc8dde23d5aa7d28699e6e7ca511b9e2ec))

- **chart**: Update replicaCounts
  ([`d34dae2`](https://github.com/digitl-cloud/interloper/commit/d34dae20d80396c2ef3e164d6b1d67ac3f30ceb0))

### Features

- Encrypt resource data at rest with SECRETS_ENCRYPTION_KEY
  ([`5b4a402`](https://github.com/digitl-cloud/interloper/commit/5b4a4020877954921b3257238cac606e96a9cc77))

- **api**: Configure connector OAuth providers via settings
  ([`9c498eb`](https://github.com/digitl-cloud/interloper/commit/9c498eb633852b0705245772dee1bb2ff4957814))

- **chart**: Default FORWARDED_ALLOW_IPS on the API
  ([`d2a50ac`](https://github.com/digitl-cloud/interloper/commit/d2a50accaf3e9f50fb3a61aa56d735163852b694))

- **chart**: Surface connector OAuth config and secrets
  ([`b884f32`](https://github.com/digitl-cloud/interloper/commit/b884f327dd4e9b6e15cd559dd578a6f8dd86a9fc))

### Refactoring

- Rename encryption key env var to INTERLOPER_ENCRYPTION_KEY
  ([`ac66df9`](https://github.com/digitl-cloud/interloper/commit/ac66df9dc3d5b5f220f739d1d0f977e12fe2bc13))

- **api**: Read connector OAuth credentials from provider env vars
  ([`5cdd380`](https://github.com/digitl-cloud/interloper/commit/5cdd38051b57e077499d40150ca645cbde7b1c43))

- **chart**: Drop connector OAuth config/secrets surface
  ([`28de507`](https://github.com/digitl-cloud/interloper/commit/28de507d7184825da79230e0a3a0b9bc7bb08f49))


## v0.4.0 (2026-05-29)

### Features

- **chart**: Support serviceAccount.annotations
  ([`d458cc8`](https://github.com/digitl-cloud/interloper/commit/d458cc8b5b7b67548e164cadc1d49a05af6fedfe))


## v0.3.1 (2026-05-28)

### Bug Fixes

- **docker**: Reconcile uv.lock during image build
  ([`1619ec9`](https://github.com/digitl-cloud/interloper/commit/1619ec9fcabc2d7225360b8eeea5eca9658edf02))


## v0.3.0 (2026-05-28)

### Bug Fixes

- **app**: Unblock nuxt typecheck under strict mode
  ([`040af7f`](https://github.com/digitl-cloud/interloper/commit/040af7fe6589457fc7f708b9508d5cf1b383d81e))

- **frontend**: Use relative redirects so port-forwarded port is preserved
  ([`47bc5f1`](https://github.com/digitl-cloud/interloper/commit/47bc5f1705b66da0573d0ce8a5f33e242493c4c6))

### Chores

- Add /check, /check-py, /build-app slash commands
  ([`476d69c`](https://github.com/digitl-cloud/interloper/commit/476d69c05854eef125471e2d333e6f513a8e2aa9))

- Add shared Claude Code permissions allowlist
  ([`3013e34`](https://github.com/digitl-cloud/interloper/commit/3013e34f0e05e9c595d76bd170e4ff013fca668f))

- Stop adding Claude co-author trailer to commits
  ([`2fe804f`](https://github.com/digitl-cloud/interloper/commit/2fe804ff623b7e8fc6de4867b9911d9e0ea303c6))

- Track all workspace package versions in semantic-release
  ([`8cae464`](https://github.com/digitl-cloud/interloper/commit/8cae464e7a69f832a7795a7cf96ba3b98fe94784))

### Continuous Integration

- Add semantic-release publish workflow
  ([`e5747b0`](https://github.com/digitl-cloud/interloper/commit/e5747b0c54f4c880d59623b8c9574c6d11e62fef))

- Keep semantic-release on 0.x for breaking changes
  ([`367cf45`](https://github.com/digitl-cloud/interloper/commit/367cf45dd26105782c6fdfeb967c28df52d1afab))

- Publish all workspace packages to PyPI
  ([`ebdea1e`](https://github.com/digitl-cloud/interloper/commit/ebdea1e1bfe441b212f97f92a20e5ee99677cbfb))

- Publish docker images to ghcr and helm chart to pages
  ([`f05e5e1`](https://github.com/digitl-cloud/interloper/commit/f05e5e13f02291dacae1fd320d23e86fb8ae7fd7))

- Read semantic-release app id from secrets
  ([`b3aa6be`](https://github.com/digitl-cloud/interloper/commit/b3aa6be81a800af45fe0c4c259b2b029f905cff0))

- Set codecov slug on coverage upload
  ([`96f7853`](https://github.com/digitl-cloud/interloper/commit/96f7853031171ad13da6a4c63e1a17094d8aad5a))

### Documentation

- Add RELEASING guide with PyPI trusted-publishing bootstrap
  ([`e46e9b1`](https://github.com/digitl-cloud/interloper/commit/e46e9b183b715a895ac48abe0c06bfb9013e9302))

- Expand AGENTS.md with workspace map, conventions, and git flow
  ([`e63d4ce`](https://github.com/digitl-cloud/interloper/commit/e63d4ce2948dce4ba6c584aec5b5a614de677d32))

- Point README badges at the interloper repo
  ([`c2aa8e6`](https://github.com/digitl-cloud/interloper/commit/c2aa8e6737c309eee36c068fcf31e8969ce887e6))

- Sync README package table with current workspace
  ([`df12179`](https://github.com/digitl-cloud/interloper/commit/df12179d2ae6249439bec71f6a354fe316401770))

### Features

- **chart**: Add interloper-worker image for k8s runner per-asset jobs
  ([`8e0a9d3`](https://github.com/digitl-cloud/interloper/commit/8e0a9d34b52f55f971d6a35e0bc08e3413dd4880))

### Performance Improvements

- **docker**: Drop dev deps and asset SDKs from api image
  ([`4d0eed1`](https://github.com/digitl-cloud/interloper/commit/4d0eed1b6ba2abd471da77555b2f075ec499037c))

### Refactoring

- Rename images to interloper-<name>:<version>, merge worker into scheduler, shrink images
  ([`c204a40`](https://github.com/digitl-cloud/interloper/commit/c204a40f3ce7e0b530b7d0ff06afeedcb7bfda68))

- **images**: Move launcher suffix from tag to image name
  ([`8545864`](https://github.com/digitl-cloud/interloper/commit/854586446a2fdc0789e5187f1528988f90ab2cac))


## v0.2.0 (2026-05-11)

- Initial Release
