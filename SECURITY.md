# DryRun Security Overview

## What DryRun is

**Don't let AI touch your production database.** That is the whole
reason DryRun exists.

DryRun captures a PostgreSQL database's schema, planner statistics, and
activity counters into a local file (`.dryrun/history.db`). AI
assistants, developers, and tooling read that file instead of opening a
connection to production.

The single binary has two modes, and the security model follows that
split:

| Mode | Who runs it | Touches the database? | Needs credentials? |
|------|-------------|-----------------------|--------------------|
| **CLI** (`init`, `probe`, `dump-schema`, `drift`, `snapshot take/diff`) | DBA / CI | Yes | Yes |
| **MCP + offline tools** (`mcp-serve`, `lint`, `import`, `snapshot list/push/pull`) | Agent / developer | No | No |

The captured file is the boundary. The CLI writes it against
production. Everything else only reads it. Production credentials stay
with the DBA.

## MCP and offline tools

This is the side an agent or teammate actually interacts with.

- No database connection, no credentials. Only reads
  `.dryrun/history.db` and snapshot files.
- SQL submitted by an agent through MCP is parsed locally with
  libpg_query and validated against the captured schema. It is never
  executed against a real database.
- An agent sees exactly what the snapshot contains, nothing more.

Rule of thumb: **if you would not hand a value to your AI assistant, it
must not be in the snapshot.**

## Network egress

The MCP server and local-only commands make no network calls. The main
outbound destinations are:

| Destination | Trigger | Data sent | How to disable |
|-------------|---------|-----------|----------------|
| Your PostgreSQL server(s) | Prod-reading CLI commands (`init`, `probe`, `dump-schema`, `drift`, `snapshot capture/diff`, `lint --db`) when given `--db`/`DATABASE_URL`, a profile `db_url`, `dump-schema --source`/`SOURCE_DATABASE_URL`, `snapshot capture --from`/`--node`/`--all` (`[[node]]`), or `snapshot diff --live` | SQL queries over the connection you supply; credentials from the connection URL | unset `DATABASE_URL` and `SOURCE_DATABASE_URL`, remove live `db_url`/`[[node]]` entries, and avoid the live flags; offline mode does not block this connection |
| `api.github.com` (`/repos/boringSQL/dryrun/releases/latest`) | Update check: interactive terminal, network fetch at most once per 24h, never on `mcp-serve`, `completion` or `help` | HTTPS GET; version in the `User-Agent` (`dryrun/<version>`), no snapshot data or user identifiers | `DRYRUN_NO_UPDATE_CHECK=1`, `update = false` in `dryrun.toml`, `CI` set, or offline mode |
| S3 / GCS endpoints, plus cloud auth endpoints (AWS STS/IMDS, GCP metadata/OAuth, `gcloud auth print-access-token`) | `snapshot pull` from `s3://` or `gs://`; masking-policy fetch when `masks_file`/`--masks-file` is a `gs://` or `s3://` URI (`init`, `snapshot capture`) | Requests for snapshot/policy objects; credentials from the AWS/GCP SDK or credential discovery | local paths, or offline mode |
| OCI registry (e.g. `ghcr.io`), plus Docker credential helpers | `snapshot push`/`pull --oci` or `--remote`, `snapshot capture --push` | Snapshot bytes on push; registry auth from Docker config/credential helpers, ADC or `token_env` | use a local path, or offline mode |

**Offline mode** disables every built-in outbound call except the PostgreSQL
connection you explicitly point prod-reading commands at. Set
`DRYRUN_OFFLINE=1` in the environment or `offline = true` at the top level of
`dryrun.toml`. The update check is skipped, and remote snapshot commands and
remote `masks_file` policies fail with a clear error; local filesystem stores,
local masks files and all offline commands keep working. A falsy
`DRYRUN_OFFLINE` (`0`/`false`) does not override `offline = true`.

## CLI, the side that touches production

The CLI is the only place real credentials live. Run it as a DBA, not
as an agent.

- **Prod-reading**: `init`, `probe`, `dump-schema`, `drift`,
  `snapshot take`, `snapshot diff`. Connect read-only. Use the included
  `dryrun-readonly-role.sql`. Never SUPERUSER, never the app role. Pass
  `DATABASE_URL` via environment, not flags.

Every CLI command is read-only. To get production-shaped `EXPLAIN`
plans, export the snapshot and load its statistics into a throwaway
local database with [`stuntdb`](https://github.com/boringSQL/stuntdb):
`dryrun snapshot export --facts -o prod.facts && stuntdb up prod.facts`.

Read-only is enforced, not just recommended. Every session DryRun opens
sets `default_transaction_read_only = on` plus defensive timeouts
(`statement_timeout` 30s, `lock_timeout` 2s,
`idle_in_transaction_session_timeout` 10s — tunable via
`--statement-timeout`, `--lock-timeout`, `--idle-tx-timeout`). The
prod-reading commands additionally refuse superuser, replication, and
bypassrls roles before the first capture query; `--allow-privileged` is
the explicit, loudly-warned escape hatch. Capture itself runs inside a
`REPEATABLE READ, READ ONLY` transaction (the pg_dump pattern). These
are independent layers, and the test suite asserts each one: a write
through the default connection path fails with SQLSTATE `25006`, a
privileged role is refused, and the session GUCs are actually set.

No command can write to a PostgreSQL catalog. The connection layer makes
every session read-only, and there is no sanctioned writer that opts out.
No command runs EXPLAIN or injects statistics.

Of the prod-reading commands, `init` and `snapshot take` write the
shared `history.db`. Both apply the masking policy in-process *before*
anything is written to disk. DryRun does not persist the connection
string. The snapshot records a logical `database_id`, not the URL.

## Data masking

Masking runs **once**, at capture time, inside `init` or `snapshot
take`. The masked form is what lands in `history.db`. There is no
re-masking later, and `snapshot push`/`pull` move bytes without
transforming them.

Two consequences worth knowing:

- A missing or wrong policy at capture is a **permanent leak**.
  Recapture is the only fix. Old snapshots in shared storage stay leaky
  until you delete them.
- For projects with real PII, set `require_masks = true` in
  `dryrun.toml`. That turns "no policy resolved" into a hard error and
  refuses `--no-masks`.

Independent backstop, always on: `jsonb` `most_common_vals` and
`most_common_freqs` are stripped at capture regardless of policy.
`histogram_bounds` is *not* auto-stripped. List sensitive jsonb columns
in the policy explicitly.

Multi-column MCV lists from extended statistics are dropped whole when
any column they cover is sensitive. `n_distinct` and `dependencies` are
kept because they contain no literal values.

Full workflow and examples: see [`MASKING-TUTORIAL.md`](MASKING-TUTORIAL.md).

## Sharing snapshots

`snapshot push` / `pull` and direct file copies move the captured bytes without
re-masking. The snapshot may include infrastructure metadata that the column-oriented
masking policy does not cover, notably replica `client_addr` values from
`pg_stat_replication`. The xmin horizon section adds session metadata (pid, user,
database, application_name, state, backend_type, times, slot and prepared names and
owners) but no query text or `query_id`. Treat shared snapshots as containing that
metadata under the same trust model as the rest of the file.

## Related documents

- [`MASKING-TUTORIAL.md`](MASKING-TUTORIAL.md): masking policy
  workflow.
- `dryrun-readonly-role.sql`: minimum-privilege role for capture.
