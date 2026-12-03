---
name: betalens-maintenance
description: Organize and run Betalens incident repairs, historical backfills, database migrations, data audits and one-off acceptance scripts. Use for explicit maintenance work rather than ordinary factor execution or ingestion development.
---

# Betalens maintenance

Keep all new temporary operations code in this skill's `scripts/` directory in
`betalens-skills-public`. Put tests in `tests/`; keep task inputs and receipts in
an external runtime directory. Normal business packages must not import these
tools. When a repair reveals a missing normal-flow contract, implement that
general contract in its owning component and keep incident-specific policy here.

Use the existing interpreter with the required components installed. Database
tools require `betalens_db_manager`; research acceptance tools also require
`betalens` and `factor_runtime`. Do not recreate an environment to invoke a tool.

Use `scripts/run.py` so relocated sibling imports resolve consistently:

```bash
python /path/to/betalens-maintenance/scripts/run.py manager --help
python /path/to/betalens-maintenance/scripts/run.py db-manager --help
python /path/to/betalens-maintenance/scripts/run.py acceptance --help
```

Read [tools.md](references/tools.md) for entry points, external path variables
and write boundaries before running a particular tool. For the relocation map,
read [moved-files.json](references/moved-files.json). For the distinction between
maintenance policy, normal data contracts and trading behavior, read
[classification.md](references/classification.md).

Moving or reviewing a repair is not an instruction to execute it. Apply the
user's actual requested scope. Before an authorized mutation, inspect its exact
inputs and preview where supported; preserve token checks, immutable source
evidence, expected heads, readback and publication receipts. Do not bypass a
normal pipeline contract by writing raw business rows directly. Announcement
hash validation does not prove the meaning of a manually entered event.

The public skill contains code and reusable instructions. Keep private settings,
PDFs, source data, local audit reports and credentials external. Installation
alone grants no database execution or publication authorization.
