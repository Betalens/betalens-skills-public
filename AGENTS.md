# Betalens operations code

All new Betalens temporary operations scripts, incident repairs, historical
backfills, deployment migrations and one-off acceptance runners belong in
`betalens-maintenance/scripts/` in this repository. Keep their focused tests
and reusable instructions beside them. Do not add these policies to the
installed core, database manager, factor runtime or dashboard packages.

Business packages must not import this repository. Maintenance tools call
installed business APIs and preserve their validation, publication and rollback
contracts. Normal ingestion, source validation, version storage, query and
execution safeguards remain with the business component that owns them.

External configuration, credentials, announcement PDFs, source responses,
database snapshots and run receipts stay outside this public repository.
Scripts take these locations as arguments or documented environment variables.
