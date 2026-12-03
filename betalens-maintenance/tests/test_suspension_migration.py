import pytest
from betalens_db_manager.util import dumps


def test_retirement_keeps_unclassified_source_rows():
    from types import SimpleNamespace
    from betalens_ops.suspension_migration import retirement_sql
    statements=retirement_sql(SimpleNamespace(pg_schema='betalens',ch_database='betalens'))
    for target in ('postgres','clickhouse'):
        assert 'status_source IS NULL OR' in statements[target]['stage'][1]
