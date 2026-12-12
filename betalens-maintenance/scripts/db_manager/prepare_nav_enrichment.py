"""Prepare guarded pipeline journals for late, previously NULL NAV fields.

No business rows are written here. Resume the original task afterwards so the
normal writer performs its immutable before-image checks and full readback.
"""
import argparse
from contextlib import ExitStack
from datetime import datetime, timezone
from pathlib import Path

from betalens_db_manager import DatabaseManagerService, Settings
from betalens_db_manager.comparison import PROVENANCE, compare, row_hash, row_key
from betalens_db_manager.nav_semantics import NavPublicationConflict, nav_publication_decision
from betalens_db_manager.pipeline import target_lock
from betalens_db_manager.pipeline_cache import read_rows, save_journal
from betalens_db_manager.pipeline_store import PipelineStore
from betalens_db_manager.publishing import existing
from betalens_db_manager.util import atomic_json, digest
from betalens_ops.nav_repair import approved_nav_replacement


def enrichment_pairs(spec, rows, before, allowed_fields):
    """Reject any changed existing value or unreviewed field, even in one row."""
    ordinary, pairs = [], []
    business = {f['name'] for f in spec.fields} - PROVENANCE
    for incoming in rows:
        old = before.get(row_key(spec, incoming))
        if old is None:
            ordinary.append(incoming)
            continue
        try:
            nav_publication_decision(old, incoming)
        except NavPublicationConflict:
            changed = {name for name in business if old.get(name) != incoming.get(name)}
            if not changed or changed - allowed_fields:
                raise ValueError('Conflict changes an unreviewed NAV field')
            if any(old.get(name) is not None or incoming.get(name) is None for name in changed):
                raise ValueError('Enrichment cannot replace or erase an existing value')
            pairs.append({'before': old, 'incoming': incoming})
        else:
            ordinary.append(incoming)
    return ordinary, pairs


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--env', type=Path, required=True)
    parser.add_argument('--job', required=True)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--field', action='append', required=True)
    parser.add_argument('--execute', action='store_true')
    parser.add_argument('--preview-hash')
    args = parser.parse_args()
    service = DatabaseManagerService(Settings.from_env(args.env))
    item = service._job(args.job, True)
    service.state.ensure_execution(args.job)
    spec = service.registry.spec('fund_nav_daily')
    allowed = set(args.field)
    if allowed - ({f['name'] for f in spec.fields} - PROVENANCE - set(spec.keys) - {'announcement_date'}):
        raise ValueError('Invalid enrichment field')
    if 'fund_nav_daily' not in item['plan']['request']['tables']:
        raise ValueError('Task does not include daily NAV')
    store = PipelineStore(service.state)
    units = store.units(args.job, 'normalize')
    if len(units) != 1 or units[0]['status'] != 'completed':
        raise ValueError('Expected one completely audited normalization cohort')
    snapshot = units[0]['result']
    if snapshot.get('rejected'):
        raise ValueError('Normalization contains rejected records')
    child = snapshot['child_id']
    service._job(child, True)
    records = snapshot['tables']['fund_nav_daily']
    if len(records) != 1:
        raise ValueError('Expected one immutable NAV snapshot')
    record = records[0]
    batch = child + ':fund_nav_daily:0'
    rows = read_rows(record, spec)
    report = {'task_id': args.job, 'batch': batch, 'schema_hash': spec.hash,
              'source_snapshot': record, 'allowed_null_enrichment_fields': sorted(allowed),
              'targets': {}, 'business_write': False}
    intents = {}
    with ExitStack() as stack:
        if args.execute:
            for target in sorted(item['plan']['request']['targets']):
                stack.enter_context(target_lock(service, target))
        for target in item['plan']['request']['targets']:
            if store.receipt(args.job, batch, target):
                raise ValueError('An immutable receipt already exists; resume or reconcile it')
            adapter = service.pg if target == 'postgres' else service.ch
            before = existing(adapter, spec, rows)
            ordinary, pairs = enrichment_pairs(spec, rows, before, allowed)
            if not pairs:
                raise ValueError('No reviewed NULL enrichment conflicts')
            summary = {'incoming_rows': len(rows), 'existing_rows': len(before),
                       'enrichments': [{'key': {k: p['incoming'][k] for k in spec.keys},
                                        'before_hash': row_hash(spec, p['before']),
                                        'incoming_hash': row_hash(spec, p['incoming'])} for p in pairs],
                       'snapshot_hash': digest(sorted((key, row_hash(spec, row)) for key, row in before.items()))}
            report['targets'][target] = summary
            stamp = datetime.now(timezone.utc)
            intent = compare(spec, ordinary, before.values(), item['plan']['request']['mode'])
            enrichment = approved_nav_replacement(spec, pairs, ingested_at=stamp)
            intent['checks'].extend(enrichment['checks'])
            intent['changes'].extend(enrichment['changes'])
            for key, count in enrichment['counts'].items():
                intent['counts'][key] += count
            for change in intent['changes']:
                change['after']['ingested_at'] = stamp
            intent['signature'] = digest({'checks': intent['checks'], 'changes': [
                [c['row_key'], c['before_hash'], c['after_hash']] for c in intent['changes']]})
            intent['maintenance_review'] = {'policy': 'exact_previously_null_fields_v1',
                                            'allowed_fields': sorted(allowed), 'source_snapshot': record}
            expected = {**before, **{c['row_key']: c['after'] for c in intent['changes']}}
            intents[target] = (intent, list(expected.values()))
            summary['counts'] = intent['counts']
        report['preview_hash'] = digest(report)
        if args.execute:
            if args.preview_hash != report['preview_hash']:
                raise ValueError('Preview or target rows changed; review a fresh preview')
            journals = {}
            for target, (intent, expected) in intents.items():
                intent['maintenance_review']['preview_hash'] = report['preview_hash']
                root = service.settings.state_dir / 'pipeline' / args.job / 'journals' / target / batch.replace(':', '_')
                journals[target] = save_journal(root, spec, intent, expected)
            service.state.ledger_put('nav_enrichment_review', args.job, report)
            for target, journal in journals.items():
                store.prepare(args.job, batch, target, journal)
                store.sync(service, args.job, target)
            report['prepared_journals'] = journals
            report['status'] = 'prepared_for_normal_pipeline'
        else:
            report['status'] = 'preview'
        atomic_json(args.output, report)
    print({'status': report['status'], 'preview_hash': report['preview_hash'],
           'counts': {t: v['counts'] for t, v in report['targets'].items()}}, flush=True)


if __name__ == '__main__':
    main()
