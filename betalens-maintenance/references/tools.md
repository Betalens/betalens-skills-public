# Entry points and external inputs

Invoke `scripts/run.py` with an existing environment that has the owning
components installed. The skill is not a dependency of those components.

| Group | Invocation after `scripts/run.py` | Purpose |
| --- | --- | --- |
| Maintenance CLI | `manager --env /external/private.env COMMAND` | Former maintenance commands: `migration-preview`, `historical-repair-preview`, `mapping-repair`, `ch-repartition`, `rebuild`, `credentials-audit` |
| DB scripts | `db-manager TOOL [arguments]` | One-time trade-status history import (`import_trade_status_history`: preview/execute/rollback), announcement repairs, industry extraction/import/correction, sample repair, source/readback audits, initial load, schema/plan migration, query index and performance profile |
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

`db-manager compare_wind_consensus --wind-dir DIRECTORY --database-config JSON
--output DIRECTORY` compares three supplied monthly Wind workbooks (profit,
revenue and EPS, FY1/FY2/FY3) with retained analyst forecasts. Use the existing
research interpreter with pandas, PyArrow, lxml, psycopg2 and Plotly. It freezes
a PostgreSQL read-only repeatable-read snapshot, preserves exact source text,
reconstructs named-institution FY1/FY2 consensus, audits units and coverage,
and writes a Chinese interactive report plus CSV/Parquet evidence externally.
FY means observation calendar year plus FY minus one, as confirmed for this
comparison; no source rows, schemas, task metadata or publications are changed.
`--render-only` rebuilds the report from existing results without database access.

## Mutation boundaries

Trade-status history tools:

- `import_trade_status_history` freezes every month since 2005, checks raw page
  hashes and independent security histories, then uses the normal governed
  publication and projection APIs. Online preview binds target heads, accepted
  events, schema and the PostgreSQL date index. Execution retains its task ID
  across interruptions and runs monthly coverage acceptance before success.
  Optional `--through YYYY-MM-DD` binds a later complete-day cutoff to the
  preview and fills the gap after the archive with a separate normal update
  task. Retries reuse both task IDs; rollback restores that follow-up first.
- `verify_trade_status_history --env PATH --end YYYY-MM-DD --output PATH` is
  read-only against both databases. It verifies natural-day calendars, exact
  open-day sets, month boundaries, preceding suspension anchors and daily
  projection equality, and records per-month timings and cross-target hashes.
- `benchmark_trade_status --output PATH` benchmarks compilation, interval
  validation and daily expansion with 6000 synthetic securities; it performs
  no database operations.
- `benchmark_trade_status_database --env PATH --end YYYY-MM-DD --output PATH`
  measures populated PostgreSQL/ClickHouse day, security and month queries,
  retains execution plans, compares sample counts and times trusted monthly
  browsing. It performs no database mutations.
- `core probe_trade_status_anchors --env PATH --inventory PATH --through DATE
  --output PATH` queries unresolved securities backward and forward through
  `suspend_d`, legacy `suspend` and `daily`, retaining hash-checked raw responses
  and complete pagination. Optional explicit requests cross-check exact dates
  and `stock_basic`; alias candidates are queried independently. It creates no
  database tasks or publications and does not infer historical code ownership.
- `core verify_governed_status_interfaces --env PATH --output DIRECTORY` checks
  retained daily projections, public matrix/long/risk queries, deployed manager
  browsing, and a short standard backtest on both databases. It also compares
  monthly boundary cases and the full-market day, recording query counts,
  timings, memory and actual projection provenance. It does not write database
  rows or start training; acceptance receipts stay in the external output.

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
| Acceptance `review_image_trend_training` | Reads and verifies frozen fits, data and scores; exports convergence diagnostics, historical target signals and dated review artifacts without database access, training or backtests |
| Acceptance `resume_image_trend_evaluation` | Freezes corrected import-validated daily statuses and their query contract in one read-only PostgreSQL snapshot, binds them to unchanged training data/OOS scores, then runs four native zero-cost portfolios and archives verified completed results; original execution prices must still match the frozen dataset |
| Acceptance `verify_image_trend_evaluation` | Verifies immutable evaluation and portfolio hashes, then reads all four archived zero-cost NAV series back through ExperimentStore and compares them with executed outputs; writes only an external readback receipt |
| Core `regroup_experiment_factors` | Previews exact obsolete roots and experiment membership, then uses a hash-bound schema-v1 catalog migration to consolidate them under one mother factor; retains IDs, original configurations and all artifacts, repairs hashes/source aliases/indexes, rebuilds viewer summaries via journal-gap recovery, and supports guarded rollback from the external preview |

`retirement_sql` only renders a plan; separate cutover execution changes tables.
The source-backed nontradability reader and the normal retirement ledger guards
remain in business packages.

The workspace scanner works on current source. `build_inventory` and
`build_report` preserve the reviewed incident selection from 2026-12-03 and
expect that original evidence snapshot. They are historical renderers, not an
automatic classifier of new code.

`core collect_trade_status_evidence --env PATH --plan PATH --output PATH` archives
explicit document URLs and read-only Tushare calendar/factor crosschecks. PDF
extraction uses an existing `pdftotext` or `pypdf`; raw bytes and text are hashed.

`db-manager repair_trade_status_anchors --env PATH --source-plan PATH --output PATH`
rebuilds source pagination, checks reviewed document assertions, validates old
suspension context and date-bounded identity routes, and previews exact changed
daily cells against both current heads. `--execute --preview-hash TOKEN` uses
the normal immutable monthly workflow and bounded daily projection; retries
reuse frozen intents. `--verify` checks full affected months and cross-target
business hashes; `--rollback` invokes the normal guarded inverse and revocation.
Inputs, documents, mapped source rows and receipts remain outside repositories.
`--verify --wait-for-execution` can follow completed monthly receipts while the
publisher continues; it also checks adjacent unchanged months. `--inventory`
independently counts the whole daily table and reads every corrected cell.
`db-manager verify_trade_status_repair_service --output PATH` verifies the same
evidence boundaries through the deployed HTTP query API without database writes.

Trade-status minimal read storage:

- `db-manager migrate_trade_status_facts --env PATH --output DIRECTORY` previews
  a token-bound migration of existing validated daily facts. `--execute
  --preview-hash TOKEN` copies the seven-column candidate, compares counts and
  business hashes for every month, then exchanges names. Stop the manager's
  writers first. Receipts bind original table identities and recover an
  interrupted exchange; old tables remain as explicit rollback copies.
- `db-manager finalize_trade_status_facts --env PATH --output DIRECTORY` saves
  external YAML backups, aligns the two fixed fact definitions through normal
  HTTP APIs, requires an empty DDL plan, verifies deployment, and records space
  and context equality. It changes registry/metadata only after the physical
  migration; it does not import daily facts.
- `core benchmark_trade_status_queries --env PATH --output DIRECTORY` measures
  exact daily reads, sparse date boundaries, full-market dates and bounded
  history. Reports include first-call and repeated p50/p95 timings. Every
  repetition executes SQL, with no application result cache. It leaves database
  buffers intact. `include_context=False` selects three columns from daily
  facts only; context-enabled calls also read the small per-security table.
