"""Reconcile matched Phase 12 quality captures against their independent case labels."""
import argparse
from collections import Counter, defaultdict
from hashlib import file_digest
import json
import math
from pathlib import Path
from statistics import mean


SCHEMA = 'phase12-memory-quality-v2'
PROFILES = ('history', 'vector', 'graph', 'temporal', 'unified')
RECALL_PROFILES = {'vector', 'temporal', 'unified'}


def check(condition, message):
    if not condition:
        raise ValueError(message)


def digest(path):
    with path.open('rb') as source:
        return file_digest(source, 'sha256').hexdigest()


def percentile(values, p):
    return sorted(values)[math.ceil(len(values) * p / 100) - 1]


def load(path, backend):
    cases = {}
    queries = {}
    with path.open() as source:
        config = json.loads(next(source, '{}'))
        check(config.get('kind') == 'configuration' and config.get('schema') == SCHEMA,
              f'{path} is missing the revision-aware quality configuration')
        check(config.get('backend') == backend and tuple(config.get('profiles', ())) == PROFILES,
              f'{path} records an unexpected backend or profile set')
        for number, line in enumerate(source, 2):
            row = json.loads(line)
            case = row.get('case')
            if row.get('kind') == 'case':
                check(case not in cases, f'{path}:{number} repeats case {case}')
                cases[case] = row
            elif row.get('kind') == 'query':
                key = (case, row.get('profile'))
                check(case in cases and key not in queries, f'{path}:{number} has an unknown or repeated query')
                check(row['family'] == cases[case]['family'], f'{path}:{number} has an inconsistent family')
                queries[key] = row
            else:
                raise ValueError(f'{path}:{number} has an unexpected row kind')
    check(config['cases'] > 0 and len(cases) == config['cases'], f'{path} has an incomplete case set')
    check(set(queries) == {(case, profile) for case in cases for profile in PROFILES},
          f'{path} does not contain one completed query per case and profile')
    return config, cases, queries


def eligibility(record, label):
    current = label['allowed'].get(record['id'])
    if current is None:
        return label['excluded'].get(record['id'], 'unknown')
    return 'current' if record['version'] == current['version'] else 'revision'


def conflict_identity(conflict):
    return (conflict.get('subject'), conflict['category'], conflict['key'],
            conflict['preferred_id'], tuple(sorted(conflict['competing_ids'])))


def score(label, query, limit):
    profile = query['profile']
    records = query['records']
    upstream = query['upstream']
    identity = f"{query['case']}/{profile}"
    if profile in ('history', 'graph'):
        expected = [row for row in upstream if eligibility(row, label) == 'current'][:limit]
    elif profile == 'unified':
        scoped = {(row['id'], row['version']) for row in query['graph_guard']}
        expected = [row for row in upstream if (row['id'], row['version']) in scoped]
    else:
        expected = upstream
    check(records == expected and len(records) <= limit, f'{identity} violates its result policy')
    check(query['elapsed_ns'] > 0 and query['context_bytes'] > 0,
          f'{identity} has no elapsed time or response bytes')
    check((query['application_response_bytes'] > query['context_bytes']) if profile == 'unified'
          else (query['application_response_bytes'] == query['context_bytes']),
          f'{identity} has inconsistent application response bytes')
    check(isinstance(query['complete'], bool) if profile in RECALL_PROFILES else query['complete'] is None,
          f'{identity} has inconsistent completeness metadata')
    check((query['graph_guard'] is not None) == (profile == 'unified'), f'{identity} has inconsistent graph scope')
    check(not query['conflicts'] or profile in RECALL_PROFILES, f'{identity} reported conflicts without support')

    gold = set(label['gold'])
    reason_counts = Counter(eligibility(row, label) for row in records)
    upstream_reasons = Counter(eligibility(row, label) for row in upstream)
    eligible = [row for row in records if eligibility(row, label) == 'current']
    first_relevant = {}
    for rank, record in enumerate(records, 1):
        if record['id'] in gold and eligibility(record, label) == 'current':
            first_relevant.setdefault(record['id'], rank)
    hits = len(first_relevant)
    mrr = 1 / min(first_relevant.values()) if hits else 0.0
    gain = sum(1 / math.log2(rank + 1) for rank in first_relevant.values())
    ideal_gain = sum(1 / math.log2(rank + 1) for rank in range(1, min(len(gold), limit) + 1))
    valid_evidence = sum(row['ref'] is not None and row['ref'] == label['allowed'][row['id']]['ref']
                         for row in eligible)
    actual_conflicts = Counter(map(conflict_identity, query['conflicts']))
    expected_conflicts = Counter(map(conflict_identity, label['expected_conflicts']))
    nconflict = sum((actual_conflicts & expected_conflicts).values())
    return {'returned': len(records), 'upstream_records': len(upstream), 'gold': len(gold),
            'correct_current': hits, 'recall': hits / len(gold) if gold else int(not records),
            'precision': hits / len(records) if records else int(not gold),
            'mrr': mrr if gold else None, 'ndcg': gain / ideal_gain if gold else None,
            'fully_covered': hits == len(gold) and (bool(gold) or not records),
            'missing_correct_empty': not gold and not records,
            'stale': sum(reason_counts[reason] for reason in ('revision', 'valid_time', 'forgotten')),
            'hard_violations': len(records) - reason_counts['current'],
            'hard_violation_reasons': dict(reason_counts - Counter(current=reason_counts['current'])),
            'upstream_ineligible': len(upstream) - upstream_reasons['current'],
            'upstream_stale': sum(upstream_reasons[reason] for reason in ('revision', 'valid_time', 'forgotten')),
            'graph_guard_rejections': len(upstream) - len(records) if profile == 'unified' else 0,
            'evidence_matches': valid_evidence,
            'evidence_mismatches': sum(row['ref'] is not None for row in records) - valid_evidence,
            'duplicates': len(records) - len({row['id'] for row in records}),
            'expected_conflicts': sum(expected_conflicts.values()),
            'matched_conflicts': nconflict, 'unexpected_conflicts': sum(actual_conflicts.values()) - nconflict,
            'incomplete': query['complete'] is False, 'lexical_plan': query['lexical_plan'],
            'elapsed_ms': query['elapsed_ns'] / 1e6, 'context_bytes': query['context_bytes'],
            'application_response_bytes': query['application_response_bytes']}


def aggregate(rows):
    count_fields = ('returned', 'upstream_records', 'gold', 'correct_current', 'fully_covered',
                    'missing_correct_empty', 'stale', 'hard_violations', 'upstream_ineligible',
                    'upstream_stale', 'graph_guard_rejections', 'evidence_matches', 'evidence_mismatches',
                    'duplicates', 'expected_conflicts', 'matched_conflicts', 'unexpected_conflicts', 'incomplete')
    counts = {field: sum(row[field] for row in rows) for field in count_fields}
    reasons = Counter()
    for row in rows:
        reasons.update(row['hard_violation_reasons'])
    statistics = {}
    for field in ('elapsed_ms', 'context_bytes', 'application_response_bytes'):
        observed = [row[field] for row in rows]
        statistics[field] = {'mean': mean(observed), 'p50': percentile(observed, 50),
                             'p95': percentile(observed, 95), 'max': max(observed)}
    ranked = [row for row in rows if row['gold']]
    return {'queries': len(rows), **counts, 'macro_recall': mean(row['recall'] for row in rows),
            'macro_precision': mean(row['precision'] for row in rows),
            'micro_recall': counts['correct_current'] / counts['gold'] if counts['gold'] else None,
            'micro_precision': counts['correct_current'] / counts['returned'] if counts['returned'] else None,
            'mrr': mean(row['mrr'] for row in ranked) if ranked else None,
            'ndcg_at_limit': mean(row['ndcg'] for row in ranked) if ranked else None,
            'evidence_coverage': (counts['evidence_matches'] / counts['returned']
                                  if counts['returned'] else None),
            'hard_violation_reasons': dict(sorted(reasons.items())),
            'lexical_plans': dict(Counter(row['lexical_plan'] for row in rows if row['lexical_plan'] is not None)),
            **statistics}


def summarize(sqlite, native):
    sc, cases, sq = load(sqlite, 'sqlite')
    nc, native_cases, nq = load(native, 'native')
    check({key: value for key, value in sc.items() if key != 'backend'} ==
          {key: value for key, value in nc.items() if key != 'backend'},
          'the captures do not share the same binary, driver, seed and workload configuration')
    check(cases == native_cases, 'the captures do not share the same case oracle')
    families = Counter(row['family'] for row in cases.values())
    check(set(families) <= set(sc['families']), 'the capture contains an undeclared family')
    for label in cases.values():
        allowed = label['allowed']
        check(set(label['gold']) <= allowed.keys() and not (allowed.keys() & label['excluded'].keys()),
              f"{label['case']} contains invalid gold targets or exclusion labels")

    arms = {}
    for backend, path, queries in (('sqlite', sqlite, sq), ('native', native, nq)):
        profiles = {}
        for profile in PROFILES:
            by_family = defaultdict(list)
            rows = []
            for case, label in cases.items():
                observed = score(label, queries[(case, profile)], sc['limit'])
                rows.append(observed)
                by_family[label['family']].append(observed)
            profiles[profile] = {**aggregate(rows), 'reports_conflicts': profile in RECALL_PROFILES,
                                 'families': {family: aggregate(group) for family, group in by_family.items()}}
        arms[backend] = {'raw_sha256': digest(path), 'profiles': profiles}

    compared = ('upstream', 'records', 'conflicts', 'graph_guard', 'complete', 'lexical_plan')
    differences = [{'case': case, 'profile': profile,
                    'fields': [key for key in compared if sq[(case, profile)][key] != nq[(case, profile)][key]]}
                   for case, profile in sq]
    return {'schema': SCHEMA, 'binary_sha256': sc['binary_sha256'], 'driver_sha256': sc['driver_sha256'],
            'reconciler_sha256': digest(Path(__file__)), 'seed': sc['seed'], 'limit': sc['limit'],
            'cases': len(cases), 'case_families': dict(families),
            'backend_parity': {'compared_queries': len(sq),
                               'differences': [row for row in differences if row['fields']]}, 'arms': arms}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for field in ('sqlite', 'native', 'output'):
        parser.add_argument(field, type=Path)
    args = parser.parse_args()
    try:
        report = summarize(args.sqlite, args.native)
    except (KeyError, OSError, TypeError, ValueError) as error:
        parser.error(str(error))
    with args.output.open('x') as output:
        json.dump(report, output, indent=2)
        output.write('\n')


if __name__ == '__main__':
    main()
