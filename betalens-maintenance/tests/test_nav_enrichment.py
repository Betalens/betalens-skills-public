import pytest

from db_manager.prepare_nav_enrichment import enrichment_pairs
from betalens_db_manager.canonical import canonical
from betalens_db_manager.comparison import typed, row_key
from ops_fixtures import row


def test_accepts_exact_late_null_field_and_retains_ordinary_rows():
    spec = canonical('fund_nav_daily')
    old = typed(spec, row(adj_nav=None))
    incoming = typed(spec, row(adj_nav='2.31'))
    new = typed(spec, row(security_code='510050.SH'))
    ordinary, pairs = enrichment_pairs(spec, [incoming, new], {row_key(spec, old): old}, {'adj_nav'})
    assert ordinary == [new]
    assert pairs == [{'before': old, 'incoming': incoming}]


@pytest.mark.parametrize('changes', [
    {'unit_nav': '1.21'}, {'adj_nav': '2.32'}, {'adj_nav': None},
    {'announcement_date': None, 'adj_nav': '2.32'},
])
def test_rejects_value_replacement_erasure_and_unreviewed_fields(changes):
    spec = canonical('fund_nav_daily')
    old = typed(spec, row())
    incoming = typed(spec, row(**changes))
    with pytest.raises(ValueError):
        enrichment_pairs(spec, [incoming], {row_key(spec, old): old}, {'adj_nav'})
