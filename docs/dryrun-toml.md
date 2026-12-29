# dryrun.toml

Project configuration. dryrun finds this file by walking up from the current directory, checking each directory for `dryrun.toml`. The search stops at the repository root (`.git` boundary). If no config is found by then, there is none.

## Minimal example

```toml
[project]
id = "myapp"

[default]
profile = "offline"

[profiles.offline]
database_id = "myapp"
```

That's it. Everything else has sensible defaults. The schema itself is read from
`.dryrun/history.db`; a profile only says which key to read it under, and how to
connect when a command needs a live database.

## Project

```toml
[project]
id = "myapp"
```

Identifies the project. Snapshots are keyed by `(project_id, database_id)` so a single store can hold history for multiple projects without collisions. Defaults to the cwd basename if absent.

## Network

Top-level keys (place before any `[table]` section):

```toml
offline = true   # disable the update check and remote snapshot stores
update = false   # skip only the daily update check
```

`offline = true` (or `DRYRUN_OFFLINE=1`) disables every built-in outbound
call: the update check is skipped, and remote snapshot commands and remote
`masks_file` policies fail. The env var and config are ORed: a falsy
`DRYRUN_OFFLINE` (`0`/`false`) does not override `offline = true`. Local
stores, local masks files and offline commands keep working; direct
PostgreSQL connections made by prod-reading commands are unaffected.
`update = false` only silences the interactive update check.

## Profiles

A profile names the snapshot key dryrun reads under, and optionally how to connect to a live database. Most projects have two or three: one for offline work, one for local dev, maybe one for staging.

`schema_file` is removed, along with the `--schema-file` and `mcp-serve --schema` flags. A config that still carries the key loads fine — unknown keys are ignored — but it selects nothing: snapshots live in `.dryrun/history.db`, and offline commands read them from there.

```toml
[profiles.offline]
database_id = "myapp"

[profiles.local]
db_url = "postgresql://dev:dev@localhost:5432/myapp"

[profiles.staging]
db_url = "${STAGING_DATABASE_URL}"    # environment variables work

[profiles.prod-auth]
db_url = "${PROD_AUTH_DATABASE_URL}"
database_id = "auth"                  # set when a project has multiple databases
```

`database_id` is the snapshot stream id. `dryrun init --db` bakes the real `current_database()` here when it scaffolds the profile; a profile that leaves it unset falls back to the project id (the profile name never becomes the stream id). Set it explicitly when one project tracks several databases (e.g. `auth`, `billing`).

Pick one with `--profile`, or set a default:

```toml
[default]
profile = "offline"
```

### Resolution order

A profile is selected from:

1. `--profile` flag
2. `PROFILE` environment variable
3. `[default].profile` in dryrun.toml

The `--db` flag overrides the resolved profile's `db_url` for that invocation; it doesn't bypass the profile, so `database_id` and `project_id` are still taken from it. `--profile billing --db $OTHER` connects to `$OTHER` but keys snapshots under billing's `database_id`.

Every DB command (`init`, `probe`, `dump-schema`, `drift`, all `snapshot` subcommands) accepts `--profile` and falls back to the resolved profile's `db_url` when `--db` is omitted. `lint` is offline: it reads `.dryrun/history.db` under the profile's key and only connects when `--db` is passed explicitly.

### Environment variable expansion

`db_url` supports `${VAR}` syntax. Missing variables expand to an empty string.

```toml
[profiles.dev]
db_url = "postgres://${DB_USER}:${DB_PASS}@${DB_HOST}:5432/myapp"
```

### Masking policy

`masks_file` names the shared fixturize policy (`data-masking-policy.yml`);
`--masks-file` overrides it. It may be a local path or a `gs://` / `s3://`
object URI fetched at capture time (max 1 MiB) with the same credentials as
bucket remotes. Relative paths resolve against the project root; auto-discovery
is local only; offline mode refuses remote URIs.

`database_id` must match a top-level key under `databases:` exactly; environments
sharing a body use a YAML anchor:

```yaml
databases:
  myapp_production: &myapp
    columns:
      users.email: { expr: "'x'", tags: [pii] }
  myapp_staging: *myapp
```

`mask_policies` selects named policies' `include_tags`. `require_masks = true`
turns a missing, malformed, mismatched or 404 policy into a hard error and
refuses `--no-masks`. The raw policy's SHA-256 is stored as
`masking.policy_sha256` in planner stats and logged on load.

## Remotes

A remote is an OCI registry, or a [bucket](#bucket-remotes), that holds snapshots for sharing. The point is to capture once and distribute: someone with database access takes a snapshot and pushes it; everyone else, and CI, pulls it and works offline. No one else needs credentials to the database.

The lifecycle is three commands:

```sh
dryrun snapshot capture --label primary --push  # capture from the database and publish
dryrun snapshot pull             # fetch the latest snapshots into local history
dryrun snapshot push             # publish snapshots already in local history
```

`push` and `pull` read the remote from the active profile, or take `--remote <name>` to pick one, or `--oci <ref>` to target a registry directly without configuring anything. The rest of this section is how you configure a remote so you don't repeat `--oci` every time.

Any registry works: GitHub Container Registry, Google Artifact Registry, Amazon ECR, Docker Hub, Harbor, or a self-hosted `registry:2`/zot. A remote is one `[[remote]]` block:

```toml
[[remote]]
name = "ghcr"
type = "oci"
ref = "ghcr.io/myorg/dryrun"
default = true
```

| Key | Meaning |
|-----|---------|
| `name` | How you refer to it: `--remote ghcr`. |
| `type` | `oci` (the default), `gcs` or `s3`. See [buckets](#bucket-remotes). |
| `ref` | Registry base path, or `gs://`/`s3://` bucket URL. The repository is `<ref>/<project_id>/<database_id>`. |
| `token_env` | Name of an environment variable holding a bearer token. Optional. |
| `default` | Use this remote when `--remote` is omitted. |

`ref` names the registry and a base repository, not the final location. A snapshot belongs to a database, so dryrun appends `<project_id>/<database_id>`. With the remote above, `myapp`'s `auth` database lands at `ghcr.io/myorg/dryrun/myapp/auth`. One `ref` covers every project and database, each in its own repository. That trailing path is the `stream`, which a profile can [override](#per-profile-remote-and-stream).

Declare more than one and mark one as the default:

```toml
[[remote]]
name = "ghcr"
ref = "ghcr.io/myorg/dryrun"
default = true

[[remote]]
name = "gar"
ref = "us-docker.pkg.dev/myproj/dryrun"
```

With a single remote, `--remote` is optional and resolves to it. With several, push and pull use the one marked `default`; pass `--remote` to pick another.

Add and remove remotes from the command line instead of editing the file by hand:

```sh
dryrun remote add ghcr --ref ghcr.io/myorg/dryrun --default
dryrun remote list
dryrun remote rm ghcr
```

### Authentication

By default dryrun reads `~/.docker/config.json` and any configured credential helpers, so whatever authenticates `docker push` authenticates dryrun:

```sh
docker login ghcr.io
gcloud auth configure-docker us-docker.pkg.dev
```

For a static bearer token, set `token_env` to the name of the variable that holds it:

```toml
[[remote]]
name = "ci"
ref = "ghcr.io/myorg/dryrun"
token_env = "GHCR_TOKEN"
```

dryrun reads the token from `$GHCR_TOKEN` at push and pull time, so it never appears in the config file. A `token_env` that names an unset variable is an error, not a silent fall back to anonymous access.

### Bucket remotes

Pull-only. Same layout as `--to-path`: `<prefix>/<project_id>/<database_id>/<ts>-<hash>.json.zst`.

```sh
dryrun snapshot push --to-path /data/bundles
gcloud storage rsync -r /data/bundles gs://bucket-with-the-snapshots   # s3: aws s3 sync; not cp -r, it nests a level deeper
dryrun snapshot pull --from-path gs://bucket-with-the-snapshots        # or through a remote:
```

```toml
[[remote]]
name = "myapp-prod-snapshots"
type = "gcs"   # or "s3"
ref = "gs://bucket-with-the-snapshots/"
```

| Type | Credentials | Needs |
|------|-------------|-------|
| `gcs` | ADC, then `gcloud auth print-access-token` | `roles/storage.objectViewer` |
| `s3` | AWS chain: `AWS_PROFILE`, `~/.aws`, SSO, instance role | `s3:ListBucket`, `s3:GetObject` |

`token_env` and `auth` are refused. s3-only keys, no `remote add` flags:

| Key | Meaning |
|-----|---------|
| `region` | Default `AWS_REGION` or the AWS profile's; `auto` for R2. |
| `endpoint` | `https://host[:port]` (R2, Ceph). |
| `path_style` | `true` for most self-hosted endpoints. |

### Per-profile remote and stream

A profile can pin a remote and override where its snapshots are stored:

```toml
[profiles.prod-auth]
db_url = "${PROD_AUTH_DATABASE_URL}"
database_id = "auth"
remote = "ghcr"
stream = "shared/auth"
```

`remote` is the remote used when you run `snapshot push` or `pull` under this profile without `--remote`.

`stream` is the repository path suffix under the remote's `ref`. It defaults to `<project_id>/<database_id>`, the same layout the filesystem store uses, so anything already pushed keeps resolving. It changes the storage location only: the local snapshot key stays `(project_id, database_id)`, so `lint`, `drift`, `take`, and `list` against local history are unaffected.

### Sharing a database across projects

A snapshot describes a database, not a project. When two projects point at the same physical database, give both the same `stream` so they read and write one shared history instead of two near-duplicates:

```toml
# project A                          # project B
[profiles.auth]                      [profiles.auth]
db_url = "postgres://.../auth"       db_url = "postgres://.../auth"
database_id = "auth"                 database_id = "auth"
remote = "gar"                       remote = "gar"
stream = "shared/auth"               stream = "shared/auth"
```

Both profiles resolve to one repository, so the schema is stored once. Two rules come with a shared stream:

- One owner takes and pushes; everyone else pulls. If both projects take snapshots on a schedule, the schema blob deduplicates but the differing timestamps and activity rows do not, leaving two near-duplicate observations per interval. Designate one CI job as the owner.
- Retention and access live on the shared repository. Cleanup policies and IAM are per repository: grant the owner write and consumers read on `shared/auth`.

## Nodes

Fleet members for `snapshot capture`:

```toml
[[node]]
name     = "primary"
role     = "primary"
url      = "service=dryrun-primary"
streams  = ["planner", "activity", "query"]
interval = "1h"

[[node]]
name     = "read-pool"
url      = "service=dryrun-read-pool"
streams  = ["activity", "query"]
interval = "15m"
pool     = true
```

- `name` — the label the node's rows are stored under.
- `role` is checked at capture time. The default `auto` accepts whatever it finds.
- `url = "service=name"` is the preferred way to connect: it names an entry in a libpq service file (`~/.pg_service.conf`, or the file `PGSERVICEFILE` points to), with the password in `~/.pgpass`. Both live on the capture host only, so `dryrun.toml` carries no credentials and no per-environment variable names. Use the keyword DSN form — the `postgres://` URL form cannot express a service. Anything else in the string overrides the service entry (`url = "service=x dbname=other"`).
- `url_env` names an environment variable, and `url` may hold a `${VAR}` reference — also committable, for environments where a service file is impractical. Set exactly one of `url` / `url_env` per node.
- Without `streams`, the detected role decides. A standby has no schema of its own and its planner stats mirror the primary's, so it captures `activity` and `query`.
- `interval` — the cadence enforced by `snapshot capture --all --due`.
- `pool = true` marks a label that names a read pool rather than one machine. It suppresses the identity-drift warning, marks the label's rows as pool rows so `snapshot push` and `pull` carry every server's newest row, and makes the label count as rotating from its second server on. Don't set it on a single machine: two servers answering on one label would read as a pool instead of raising that warning. Without it, diffs, `list_top_queries` and unused-index checks still detect rotation once a server recurs in the stored captures, but a fresh clone sees only the newest server ([details](multi-node-stats.md#how-a-rotating-label-is-read)).

See [multi-node-stats.md](multi-node-stats.md) for the capture semantics.

## Query stats

```toml
[query_stats]
row_cap = 1000
```

`row_cap` limits how many `pg_stat_statements` rows one capture stores (default 500), and `--query-stats-limit` overrides it per run. [query-stats.md](query-stats.md) explains what the cap means at diff time.

## Calendar

```toml
[calendar]
weekend  = ["fri", "sat"]   # default ["sat", "sun"]; [] means no weekend
timezone = "Asia/Riyadh"    # IANA name, default UTC
```

`snapshot_diff` tags a query window with the `weekend` caveat code when most of it falls on these days, because weekend load says little about a weekday. `timezone` decides where a day starts and ends. Use an IANA name; `Local` is rejected so the same captures flag the same way on every host.

The block is project-wide, not per profile or node. It is read when `snapshot diff` or `mcp-serve` starts (restart the server after editing), and applies at diff time, so older snapshots are judged by the current calendar. A bad day or zone fails the command, including `mcp-serve`, which then does not start at all. A `dryrun.toml` that does not parse is skipped by discovery (a parent directory's file may be used instead), so pass `--config` when in doubt.

## Snapshot freshness

```toml
[history]
stale_after = "72h"
```

Commands that read a stored snapshot (`lint`, `check`) warn when its newest data is older than this. The default is 72 hours, long enough to cover a weekend without a capture. Set it to `"0"` to silence the warning, or to any duration (`48h`, `3d`, `2w`). `DRYRUN_NO_STALE_WARNING=1` silences it for one environment without touching the config.

Age is the newest of the schema payload's capture time, the newest row per stream, and the last successful local capture attempt. That means an unchanged schema that is still being captured does not warn, and neither does a snapshot refreshed by `snapshot pull` with the same content hash. A single fresh replica hides stagnation elsewhere, so use `snapshot nodes` when per-node staleness matters.

## Conventions

These control what `dryrun lint` checks. Skip the whole section to use the defaults.

```toml
[conventions]
table_name = "snake_plural"
column_name = "snake_case"
pk_type = "bigint_identity"
fk_pattern = "fk_{table}_{column}"
index_pattern = "idx_{table}_{columns}"
require_timestamps = true
timestamp_type = "timestamptz"
prefer_text_over_varchar = true
min_severity = "warning"
```

### table_name

How tables should be named.

| Value | Example |
|-------|---------|
| `auto` (default) | Detects singular vs plural from your existing tables |
| `snake_singular` | `user`, `lab_session` |
| `snake_plural` | `users`, `lab_sessions` |
| `camelCase` | `labSession` |
| `PascalCase` | `LabSession` |
| `custom_regex` | Your own pattern (see [custom patterns](#custom-patterns)) |

Auto-detection samples your existing tables. If 5+ snake_case tables exist, it picks whichever form (singular or plural) dominates. Below that threshold, falls back to `snake_singular`.

### column_name

Same idea, for columns. Default: `snake_case`. Also supports `camelCase` and `custom_regex`.

### pk_type

What primary keys should look like.

| Value | Accepts | Identity required? |
|-------|---------|-------------------|
| `bigint_identity` (default) | `bigint` | Yes |
| `int_identity` | `integer` and `bigint` | Yes |

`int_identity` is for projects where 2 billion rows is plenty. `bigint` is always accepted since it's a superset, not a violation. This also suppresses the `types/bigint_pk_fk` overflow warning for integer columns.

Set to empty string (`pk_type = ""`) to disable the check entirely.

### Patterns

`fk_pattern` and `index_pattern` use `{table}` and `{column}`/`{columns}` placeholders:

```toml
fk_pattern = "fk_{table}_{column}"       # fk_orders_user_id
index_pattern = "idx_{table}_{columns}"   # idx_users_email
```

### Timestamps

```toml
require_timestamps = true      # every table needs created_at and updated_at
timestamp_type = "timestamptz" # warns about bare timestamp without time zone
```

### min_severity

Filter lint output by severity. Default: `info` (show everything).

| Value | Shows |
|-------|-------|
| `info` | Everything |
| `warning` | Warnings and errors only |
| `error` | Errors only |

### Custom patterns

For naming conventions that don't fit the built-in styles:

```toml
[conventions]
table_name = "custom_regex"

[conventions.custom]
table_name_regex = "^[a-z][a-z0-9_]*$"
column_name_regex = "^[a-z][a-z0-9_]*$"
```

Only used when `table_name` or `column_name` is set to `"custom_regex"`.

## Disabling rules

Turn off rules that don't apply to your project:

```toml
[conventions.disabled_rules]
rules = ["naming/fk_pattern", "constraints/unnamed"]
```

All rules and their default severities:

| Rule | Default | What it checks |
|------|---------|----------------|
| `naming/table_style` | warning | Table name matches convention |
| `naming/column_style` | warning | Column name matches convention |
| `naming/fk_pattern` | info | FK constraint naming |
| `naming/index_pattern` | info | Index naming |
| `pk/exists` | error | Every table has a primary key |
| `pk/bigint_identity` | warning | PK uses the configured type with IDENTITY |
| `types/text_over_varchar` | warning | TEXT preferred over VARCHAR |
| `types/timestamptz` | warning | Bare `timestamp` without time zone |
| `types/no_serial` | warning | Prefers IDENTITY over serial/sequence |
| `types/bigint_pk_fk` | warning | PK/FK columns aren't too small |
| `constraints/fk_has_index` | error | FK columns have covering indexes |
| `constraints/unnamed` | info | Auto-generated constraint names |
| `timestamps/has_created_at` | warning | Table has `created_at` |
| `timestamps/has_updated_at` | warning | Table has `updated_at` |
| `timestamps/correct_type` | warning | Timestamp columns use the right type |
| `partition/too_many_children` | warning | Under 500 partitions |
| `partition/range_gaps` | warning | No gaps in range partition bounds |
| `partition/no_default` | info | Range partitions have a DEFAULT partition |
| `partition/gucs` | warning | PostgreSQL GUCs tuned for partitioning |

### Rule suppression

Some rules overlap. When a more specific rule fires on the same table/column, the generic one is automatically suppressed:

| If this fires... | ...this is suppressed |
|---|---|
| `timestamps/correct_type` | `types/timestamptz` |
| `pk/bigint_identity` | `types/no_serial` |
| `pk/bigint_identity` | `types/bigint_pk_fk` |

You don't need to disable the suppressed rules manually.

## Full example

```toml
[default]
profile = "offline"

[profiles.offline]
database_id = "myapp"

[profiles.dev]
db_url = "${DEV_DATABASE_URL}"
remote = "ghcr"

[profiles.staging]
db_url = "${STAGING_DATABASE_URL}"
database_id = "staging"

[[remote]]
name = "ghcr"
ref = "ghcr.io/myorg/dryrun"
default = true

[history]
stale_after = "72h"

[conventions]
table_name = "snake_singular"
column_name = "snake_case"
pk_type = "bigint_identity"
fk_pattern = "fk_{table}_{column}"
index_pattern = "idx_{table}_{columns}"
require_timestamps = true
timestamp_type = "timestamptz"
prefer_text_over_varchar = true
min_severity = "warning"

[conventions.disabled_rules]
rules = ["naming/fk_pattern", "naming/index_pattern", "constraints/unnamed"]

[conventions.custom]
table_name_regex = "^[a-z][a-z0-9_]*$"
column_name_regex = "^[a-z][a-z0-9_]*$"

```
