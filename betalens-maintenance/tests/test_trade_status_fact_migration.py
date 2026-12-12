"""Migration token checks must bind all reviewed inputs."""
from pathlib import Path
import sys
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'scripts/db_manager'))
from migrate_trade_status_facts import verify_plan
from betalens_db_manager.util import digest


def test_preview_token_detects_edited_contract_or_target():
    plan = dict(target_fingerprint='target', contract={'fields': ['is_tradable']})
    token = digest(plan)
    plan['token'] = token
    verify_plan(plan, token, 'target')
    with pytest.raises(ValueError):
        verify_plan(plan, token, 'other')
    plan['contract']['fields'].append('unreviewed')
    with pytest.raises(ValueError):
        verify_plan(plan, token, 'target')
