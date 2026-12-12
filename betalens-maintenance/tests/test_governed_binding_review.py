"""Retired candidate patch must not restore read-time version authentication."""
from pathlib import Path
import sys
from types import ModuleType

ROOT = Path(__file__).resolve().parents[2]
WORKSPACE = ROOT.parent
sys.path.insert(0, str(WORKSPACE / 'betalens/tests'))
sys.path.insert(0, str(ROOT / 'betalens-maintenance/scripts/database_acceptance'))
from review_governed_status_binding import candidate_source
from test_governed_trade_status import fixture


def test_import_validated_reader_is_reviewed_unchanged():
    original = (WORKSPACE / 'betalens/betalens/datafeed/governed_status.py').read_text()
    assert candidate_source(original) == original
    module = ModuleType('betalens.datafeed._candidate_under_test')
    module.__package__ = 'betalens.datafeed'
    exec(compile(candidate_source(original), '<review-candidate>', 'exec'), module.__dict__)
    reader, _ = fixture()
    assert module.daily_status(reader, ['A'], ['2020-01-02']).iat[0, 0] == 0
    reader.tables['trade_status_daily'][0]['is_tradable'] = 1
    assert module.daily_status(reader, ['A'], ['2020-01-02']).iat[0, 0] == 1
    assert all(not call[0].endswith('_versions') for call in reader.calls)
