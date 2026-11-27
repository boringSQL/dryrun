# CLI stability

dryrun groups its command surface into stability tiers. Stable commands keep their flags and output shape across minor releases. Experimental commands may change while the design settles, so pin a version if you script against them.

## Experimental: OCI remotes

OCI registry storage shipped recently. The flags and the on-registry layout may change before they are marked stable.

| Surface | Purpose |
|---------|---------|
| `dryrun remote add\|list\|rm` | Manage `[[remote]]` entries in dryrun.toml. |
| `dryrun snapshot push --oci\|--remote` | Push snapshots to an OCI registry. |
| `dryrun snapshot pull --oci\|--remote` | Pull snapshots from an OCI registry. |
| `dryrun snapshot capture --push [--remote]` | Capture and push in one step. |

`--oci <ref>` targets a registry base path directly. `--remote <name>` resolves the base and credentials from a configured `[[remote]]`. The `--all` flag on push and pull syncs every key in the source rather than the resolved profile's.

The artifact format carries its version in the media type (`application/vnd.dryrun.bundle.v1+zstd`). A future format would use a new version rather than reinterpreting v1, so older snapshots stay readable.

See [dryrun-toml.md](dryrun-toml.md) for the `[[remote]]` block and the per-profile `remote` and `stream` keys.

## Experimental: facts export

`dryrun snapshot export --facts <dir> [--at <ref>] [--node <label>]` writes the `meta.json`/`stats.sql`/`settings.json`/`workload.json` directory that `stuntdb up` and `regresql` read. The format is stuntdb's `format: 1`; the command and its caveats may change while that contract settles.

The export selects a statistics capture (`--at`, default `latest`) and writes its planner settings. It does not write `schema.sql`. Attribute statistics are limited to real table columns, so a masked value cannot ride in an index row; index relation statistics are still exported. A workload is refused when its counters cannot support a share-of-blocks ranking, and a row cap or eviction is reported in `omitted`.

## Experimental: `dryrun check`

`dryrun check` runs the `check_migration` and `validate_query` analyses offline, without an MCP client. Flags and JSON shape may change while the surface settles.

| Surface | Purpose |
|---------|---------|
| `dryrun check migration <file>... [--direction up\|down] [--json] [--pretty]` | Lock-safety verdicts for one or more migration files. |
| `dryrun check query <file>... [--json] [--pretty]` | Validate one or more query files against the snapshot. |

Both read the newest schema + planner snapshot from `.dryrun/history.db` (`--history-db <path>` or `$DRYRUN_HISTORY_DB` override); they never connect to a live database. Capture one first with `dryrun init` or `dryrun snapshot pull`.

With `--json`, one file argument emits the report object, and several emit an array of them — even when some of those files failed to check (they land on stderr, exit 2). The fields match the MCP tools (`framework`, `direction`, `checks`, `migration_sql`; `valid`, `errors`, `warnings`), so output can be piped to `jq`. A check carries `sizing_context` (`no_snapshot`, `missing_planner`, `stale_planner` or `missing_sizing`) only when the verdict assumed the worst-case table size because a trusted size reading was unavailable; it is absent when a known-small table softened the verdict or the operation does not depend on size.

Exit codes:

- `0` — clean: no dangerous migration statement, every query valid.
- `1` — a dangerous migration statement, or an invalid (`valid: false`) query. `caution` verdicts do not fail the run.
- `2` — tool error: an unreadable file, a missing snapshot, a SQL parse failure, or a bad `--direction`.

