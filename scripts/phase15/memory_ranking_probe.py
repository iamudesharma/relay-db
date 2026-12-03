"""Compare one fixed lexical post-filter with frozen memory recall."""

import argparse
import asyncio
from collections import Counter
import json
from math import log2
from pathlib import Path
import platform
import sys
from time import perf_counter_ns

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'phase11'))
from hotpot_bench import percentile, write
from runtime import Paced, database, sha

LIMIT = 4
MODEL = {'model': 'ranking-diagnostic-synthetic', 'version': '1'}

# Explicit judgments are authored separately from the lexical decision rule. A `None`
# cell contributes no record. The distractor in the last column is always unjudged
# as relevant, even when it happens to share words with the asked topic.
DEVELOPMENT = (
    ('empty carton barcode', 'Empty carton barcode uses format Q12.',
     None, None, False, None),
    ('boarding ramp slope', None, 'The incline must remain below six degrees.',
     'Wet surfaces prohibit deployment.', False, None),
    ('sandstone drill bit', 'The sandstone drill bit requires water cooling.',
     'A diamond-coated tool extends service life.', None, False, None),
    ('arena roof latch', 'The arena roof latch can open under clear skies.',
     None, 'Operations barred during hail.', True, None),
    ('copper drain seal', 'The copper drain seal requires alkaline cleaner.',
     None, None, False, 'The trade brochure only mentions a copper drain seal.'),
    ('library loading tunnel', None, None, None, False, None),
)
HOLDOUT = (
    ('kiln glaze temperature', 'Kiln glaze temperature may reach 1200 Celsius.',
     None, 'Lead pigments are prohibited.', False, None),
    ('ceramic tile spacing', None, 'Use a three millimeter separation between porcelain squares.',
     None, False, 'Ceramic tile spacing appears as a heading in the catalog.'),
    ('harbor crane reach', 'Harbor crane reach is fourteen meters on the south lane.',
     'Moving the boom from its low angle requires clearance from the dockmaster.', None, False, None),
    ('trolley wheel disposal', None, 'Recycle the cart casters as ferrous scrap.',
     'Landfill is prohibited for this material.', False, None),
    ('gallery lighting dimmer', 'The gallery lighting dimmer may reduce output during openings.',
     None, 'Ultraviolet exposure is forbidden in the textile room.', True, None),
    ('vineyard frost settings', None, 'Activate irrigation when the thermometer approaches freezing.',
     'Do not sprinkle during high winds.', True, None),
    ('masonry mortar ratio', 'The masonry mortar ratio for repairs is one part binder to three parts aggregate.',
     None, None, False, 'Museum exhibit itinerary lists masonry mortar ratio as a session title.'),
    ('grain elevator noise', None, None, None, False, 'The scorecard rubric contains a grain elevator noise heading.'),
    ('retired instrument return', 'Retired instrument return shipments use the west dock.',
     'Take the obsolete gauges out of calibration inventory.',
     'Unsealed packages may not leave the laboratory.', False, None),
    ('service road closure', 'Service road closure starts at noon on Monday.',
     None, None, False, None),
    ('plasma tank cooling', None, 'The process vessel needs a recirculating chilled jacket.',
     None, False, None),
    ('coastal antenna inspection', 'Coastal antenna inspection requires an annual climb in winter.',
     None, 'No personnel should mount the tower during lightning.', True, None),
)


def seed_row(subject, id_, text, vector, **extra):
    return dict(id=id_, input=dict(subject=subject, category='procedural', key=id_, text=text,
                valid_from_ms=1, properties={'scope': 'operations'},
                source={'kind': 'user', 'reference': f'{subject}-{id_}'},
                embedding={**MODEL, 'values': vector}, **extra))


def fixture(case, item):
    term, literal, semantic, barred, conflict, incidental = item
    rows = [seed_row(case, 'unrelated', 'The relay battery was shipped last winter.', [.60, .8])]
    gold = []
    conflict_members = set()
    for id_, text, vector, polarity in (
        ('literal', literal, [.88, .47], 'positive'),
        ('semantic', semantic, [1., .0], 'positive'),
        ('barred', barred, [.92, .39], 'negative'),
        ('incidental', incidental, [.69, .72], 'neutral'),
    ):
        if text is None:
            continue
        row = seed_row(case, id_, text, vector, polarity=polarity,
                       classification='inferred' if conflict and id_ == 'barred' else 'explicit')
        if id_ != 'incidental':
            gold.append(id_)
            if conflict:
                conflict_members.add(id_)
                row['input']['key'] = 'conflict'
        rows.append(row)
    rows.extend((seed_row('another-subject', 'other', term, [1., .0]),
                 seed_row(case, 'expired', term, [1., .0], valid_until_ms=1000)))
    assert len(rows) <= LIMIT + 2
    return rows, gold, conflict_members


def reported_members(conflicts):
    return {id_ for conflict in conflicts
            for id_ in (conflict['preferred_id'], *conflict['competing_ids'])}


def select_lexical(records, conflicts):
    members = reported_members(conflicts)
    return [record for record in records if record['lexical_matches'] > 0
            or record['polarity'] == 'negative' or record['id'] in members]


def encoded_bytes(value):
    return len(json.dumps(value, separators=(',', ':'), ensure_ascii=False).encode())


def score(records, gold):
    ranks = [record['id'] in gold for record in records]
    dcg = sum(1/log2(i+2) for i, hit in enumerate(ranks) if hit)
    ideal = sum(1/log2(i+2) for i in range(min(len(gold), LIMIT)))
    return {'records': [record['id'] for record in records], 'found': sum(ranks),
            'record_bytes': encoded_bytes(records), 'ndcg': dcg / ideal if ideal else None}


async def trial(paced, out, split, index, item):
    case = f'{split}-{index:02}'
    collection = 'ranking-' + case
    rows, gold, conflicts = fixture(case, item)
    for row in rows:
        response = await paced.call(paced.client.persistent_memory, collection,
                                    dict(op='remember', mutation_id='write-' + row['id'], **row))
        assert response['kind'] == 'applied'
    query = dict(subject=case, category='procedural', properties={'scope': 'operations'}, valid_at_ms=1000,
                 text=item[0], embedding={**MODEL, 'values': [1., .0]}, limit=LIMIT,
                 max_bytes=16 << 10, max_tokens=8192, timeout_ms=500)
    await paced.wait()
    started = perf_counter_ns()
    response = await paced.client.persistent_memory(collection, {'op': 'recall', 'query': query})
    elapsed = perf_counter_ns() - started
    assert response['kind'] == 'context'
    baseline = response['records']
    members = reported_members(response['conflicts'])
    assert members == conflicts
    selected = select_lexical(baseline, response['conflicts'])
    assert not ({'other', 'expired'} & {record['id'] for record in baseline})
    assert all(record['subject'] == case and record['source']['reference'] == f"{case}-{record['id']}"
               for record in baseline)
    retained = {record['id'] for record in selected}
    assert {record['id'] for record in baseline if record['polarity'] == 'negative' or record['id'] in members} <= retained
    write(out, dict(kind='query', split=split, case=case, query=query, authored_records=rows, gold=gold,
                    http_ns=elapsed, response=response, baseline=score(baseline, gold), lexical=score(selected, gold)))


def summarize(path):
    rows = [json.loads(line) for line in path.read_text().splitlines()]
    result = {}
    for split in ('development', 'holdout'):
        queries = [row for row in rows if row.get('split') == split]
        support = sum(len(row['gold']) for row in queries)
        semantically_lost = Counter(id_ for row in queries for id_ in row['gold']
                                   if id_ in row['baseline']['records'] and id_ not in row['lexical']['records'])
        split_result = dict(cases=len(queries), relevant=support, lost_gold_by_type=dict(semantically_lost),
                            complete=sum(row['response']['complete'] for row in queries),
                            response_p95_ms=percentile([row['http_ns']/1e6 for row in queries], 95))
        for profile in ('baseline', 'lexical'):
            hits = [row[profile] for row in queries]
            found = sum(item['found'] for item in hits)
            returned = sum(len(item['records']) for item in hits)
            scores = [item['ndcg'] for item in hits if item['ndcg'] is not None]
            split_result[profile] = dict(found=found, returned=returned, recall=found/support,
                                         precision=found/returned, ndcg=sum(scores)/len(scores),
                                         record_bytes=sum(item['record_bytes'] for item in hits),
                                         gold_negatives_found=sum('barred' in item['records'] for item in hits))
        result[split] = split_result
    return result


async def run(args):
    args.output.mkdir(parents=True, exist_ok=False)
    capture = args.output / 'requests.jsonl'
    with capture.open('x') as out, database(args.binary, args.backend) as db, db.running():
        write(out, dict(kind='configuration', backend=args.backend, platform=platform.platform(),
                        binary_sha256=sha(args.binary), driver_sha256=sha(Path(__file__)),
                        limit=LIMIT, prototype='lexical_matches>0 OR negative OR conflict_member'))
        paced = Paced(db.clients['bench'])
        for split, cases in (('development', DEVELOPMENT), ('holdout', HOLDOUT)):
            for index, item in enumerate(cases):
                await trial(paced, out, split, index, item)
    (args.output/'summary.json').write_text(json.dumps(summarize(capture), indent=2) + '\n')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('output', type=Path)
    parser.add_argument('--binary', type=Path, required=True)
    parser.add_argument('--backend', choices=('sqlite', 'native'), required=True)
    asyncio.run(run(parser.parse_args()))
