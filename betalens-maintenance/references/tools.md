# Entry points and external inputs

Invoke `scripts/run.py` with an existing environment that has the owning
components installed. The skill is not a dependency of those components.

| Group | Invocation after `scripts/run.py` | Purpose |
| --- | --- | --- |
| Maintenance CLI | `manager --env /external/private.env COMMAND` | Former maintenance commands: `migration-preview`, `historical-repair-preview`, `mapping-repair`, `ch-repartition`, `rebuild`, `credentials-audit` |
| DB scripts | `db-manager TOOL [arguments]` | Announcement repairs, industry extraction/import/correction, sample repair, source/readback audits, initial load, schema/plan migration, query index and performance profile |
| Core tools | `core TOOL [arguments]` | Suspension storage preview/benchmark and Tushare research-input audit |
| Research acceptance | `acceptance TOOL [arguments]` | Database/research acceptance runner and its dependent audits, workers and reports |
| Workspace audit | `audit TOOL --workspace /checkout/workspace --audit-dir /external/audit` | Static scanner and the original incident inventory/report generators |

Use a group's `--help` to list tools, then `GROUP TOOL --help` for its arguments.
For example, `manager --env /external/private.env mapping-repair preview --plan
/external/plan.json`; applying it still requires the saved plan and its token.

The old maintenance CLI commands have been removed from `betalens-db-manager`.
Their options and behavior are retained under the skill runner. Normal commands
such as `plan`, `run`, `schema`, `validate`, `commit` and `rollback` stay in the
manager. Importable helpers live in `scripts/betalens_ops/`.

## Path configuration

- `BETALENS_WORKSPACE`: parent of the component checkouts, used by acceptance
  source hashing and Git version capture. A sibling checkout layout is inferred
  when the skill is run from its source repository; set this variable after
  installing the skill elsewhere.
- `BETALENS_FACTOR_ROOT`: factor source checkout; defaults to
  `$BETALENS_WORKSPACE/betalens-factor` in acceptance tools. The input-audit tool
  also accepts this variable. Factor templates must be importable in the chosen
  research environment.
- `BETALENS_DB_MANAGER_ENV`: optional external environment file for acceptance
  tools; per-tool `--env` overrides it. With neither, existing environment values
  are used. No personal environment-file path is built into the skill.
- `BETALENS_CJK_FONT`: optional installed font file for acceptance chart export.
- `BETALENS_MAINTENANCE_TEST_ENV`: external credentials for explicitly enabled
  disposable database integration tests. Ordinary tests never use these accounts.

Reports, request/response archives, announcement PDFs, private Compose files,
YAML definitions and SQLite state must be supplied externally. The performance
profile renderer writes private configuration copies to `--output`; choose a
directory outside all source repositories.

## Mutation boundaries

The tools retain their original incident-specific date windows and stock
samples. Inspect them before reuse; they are not general ingestion defaults.

| Tools | Boundary |
| --- | --- |
| `apply_listing_pause_observations` | Preview writes external candidates; `--execute --preview-hash` stages, verifies and publishes append-only reference revisions with expected heads |
| `repair_industry_version_labels`, `repair_industry_quality`, `import_industry_history`, `repair_index_snapshot_proofs` | Explicit execute modes use existing reference/file-import/pipeline APIs; some register definitions or additive schema fields |
| `repair_fund_profile_samples` | Running with required arguments fetches source data and can commit repairs immediately; it has no preview-only switch |
| `repair_field_verification`, `verify_current_coverage` | Read target business rows but update local verification evidence/state |
| `extract_industry_history`, probes and pipeline validation | May fetch data, create local jobs, request caches or audit files; read their implementation before treating them as read-only |
| `migrate_existing`, `migrate_plan_storage`, `run_initial_load`, `install_research_query_index` | Respectively schema upgrade, copied SQLite rehearsal, task registration, and index installation; these are operations, not ordinary reads |
| `mapping-repair apply` | Writes external YAML, backups and a local migration ledger |
| `ch-repartition apply/rollback` | Writes/copies/exchanges ClickHouse tables; requires token, drained tasks, maintenance mode and stopped readers/writers |
| `rebuild --confirm-drop` | Destructively drops legacy/target structures; default only previews |
| `credentials-audit` | Reads existing config/state without constructing the normal service; returns locations and sanitized findings |
| Acceptance `run`, `worker`, `resume_after_html_fix` | Execute research, spawn workers and write receipts; the HTML continuation is tied to an existing transition artifact |
| Acceptance `resume_image_trend_after_dataset` | Waits for the identified producer to atomically publish data, checks reviewed source/config hashes, then invokes the native image-trend workflow in its configured output directory; never rebuilds abandoned data |
| Acceptance `compare_image_trend_execution` | Writes complete bounded comparison configs to external output, runs FP32/layout/BF16 training and inference plus native backtests, and records predictive differences without promoting BF16 automatically |

`retirement_sql` only renders a plan; separate cutover execution changes tables.
The source-backed nontradability reader and the normal retirement ledger guards
remain in business packages.

The workspace scanner works on current source. `build_inventory` and
`build_report` preserve the reviewed incident selection from 2026-12-03 and
expect that original evidence snapshot. They are historical renderers, not an
automatic classifier of new code.
