"""Check the audit's trading-day boundaries without production connections."""
import importlib.util
from pathlib import Path
import sys

import numpy as np


ROOT = Path(__file__).parents[1] / 'scripts' / 'core'
sys.path.insert(0, str(ROOT))
spec = importlib.util.spec_from_file_location('continuity_audit', ROOT / 'audit_suspension_continuity.py')
audit = importlib.util.module_from_spec(spec)
spec.loader.exec_module(audit)


def flags(size, *positions):
    result = np.zeros(size, dtype=bool)
    result[list(positions)] = True
    return result


def test_consecutive_trading_days_close_before_resume():
    s, r, q = flags(5, 0, 1), flags(5, 2), flags(5, 2, 3, 4)
    result = audit.episodes(s, s, r, q, 0, 5)
    assert len(result) == 1
    assert result[0] == dict(first=0, stop=2, boundary='R_and_trade', missing=[], full_missing=[])


def test_missing_s_days_before_resume_are_not_filled():
    s, r, q = flags(7, 0, 1, 4), flags(7, 5), flags(7, 5, 6)
    result = audit.episodes(s, s, r, q, 0, 7)
    assert len(result) == 1
    assert result[0]['missing'] == [(2, 3)]
    assert result[0]['stop'] == 5


def test_observed_trade_stops_carry_before_later_r():
    s, r, q = flags(7, 0, 1, 4), flags(7, 5), flags(7, 2, 3, 5, 6)
    result = audit.episodes(s, s, r, q, 0, 7)
    assert [e['boundary'] for e in result] == ['trade_without_R', 'R_and_trade']
    assert all(not e['missing'] for e in result)


def test_delisting_is_exclusive_and_cannot_fill_earlier_gap():
    s, r, q = flags(7, 1, 2, 5), flags(7), flags(7, 0)
    result = audit.episodes(s, s, r, q, 0, 5, terminal=True)
    assert result[0]['stop'] == 5
    assert result[0]['boundary'] == 'delist'
    assert result[0]['missing'] == [(3, 4)]


def test_same_day_s_r_is_ambiguous_and_full_s_trade_is_separate():
    s, r, q = flags(4, 0, 1), flags(4, 0), flags(4, 1, 2, 3)
    result = audit.episodes(s, s, r, q, 0, 4)
    assert len(result) == 1
    assert result[0]['boundary'] == 'same_day_S_R'


def test_intraday_s_does_not_prove_full_day_coverage():
    full, any_s, r, q = flags(5, 0), flags(5, 0, 1), flags(5, 2), flags(5, 2, 3, 4)
    result = audit.episodes(full, any_s, r, q, 0, 5)
    assert not result[0]['missing']
    assert result[0]['full_missing'] == [(1, 1)]
