"""Check timing, arrival accounting, error classes and recovery from raw JSONL."""

import argparse
from collections import Counter, defaultdict
from hashlib import file_digest
import json
import math
from pathlib import Path


def stats(values, divisor=1):
    values = sorted(values)
    if not values:
        return None
    return {f'p{p}': values[math.ceil(p*len(values)/100)-1]/divisor for p in (50,95,99,100)}


def digest(path):
    with path.open('rb') as stream:
        return file_digest(stream,'sha256').hexdigest()


def rows(path):
    with path.open() as stream:
        for line in stream:
            yield json.loads(line)


def classify(status):
    if status in ('OVERLOADED','RATE_LIMITED','SHARD_UNAVAILABLE'):
        return 'admission'
    if status == 'DEADLINE_EXCEEDED':
        return 'expiry'
    if status == 'WRITE_OUTCOME_UNKNOWN':
        return 'ambiguous_write'
    if status in ('TRANSPORT_ERROR','CLIENT_POOL_TIMEOUT'):
        return 'transport'
    return 'other_error'


def summarize(directory):
    op_path, http_path = directory/'operations.jsonl', directory/'http.jsonl'
    data = defaultdict(list)
    for row in rows(op_path):
        data[row['kind']].append(row)
    config, = data['configuration']
    http = list(rows(http_path))
    result = dict(config=config, fingerprints={'operations':digest(op_path),'http':digest(http_path)},
                  recovery=data['recovered'], windows={})
    generator = config['backend'] == 'generator'
    if not generator:
        assert sorted(r['tenant'] for r in data['recovered']) == sorted(config['tenants'])
        start, end = (entry['metrics'] for entry in data['operator'])
        result['admission_delta'] = {k: end['search_admission'][k]-v for k,v in start['search_admission'].items()}
        result['operator'] = data['operator']
    workflows = {(row['tenant'],row['lane'],row['sequence']) for row in data['operation'] if row['lane']!='maintenance'}
    assert generator or workflows == {(row['tenant'],*row['workflow']) for row in http if row['workflow'][0]!='maintenance'}

    for start, end in zip(data['window_start'], data['window_end'], strict=True):
        name, rate, first = start['window'], start['rate'], start['first_sequence']
        assert name == end['window']
        offers = [row for row in data['arrival'] if row['window']==name]
        ops = [row for row in data['operation'] if row['window']==name and row['lane']!='maintenance']
        completions = {row['sequence']:row for row in ops}
        assert len(offers)==start['offered']==end['offered'] and len(ops)==len(completions)
        decisions = Counter(row['decision'] for row in offers)
        outcomes = Counter(row['status'] for row in ops)
        assert decisions==end['decisions'] and outcomes==end['outcomes']
        for step, offer in enumerate(offers):
            expected = start['start_ns'] + step*1_000_000_000//rate
            assert expected==offer['scheduled_ns'] and offer['sequence']==first+step
            late = offer['woke_ns'] - expected
            assert (late>=start['late_threshold_ns']) == (offer['decision']=='SCHEDULING_MISS')
            assert (offer['decision']=='submitted') == (offer['sequence'] in completions)
            if offer['decision']=='submitted':
                assert completions[offer['sequence']]['scheduled_ns']==expected
        in_window = [r for r in ops if r['status']=='ok' and r['completed_ns']<=start['end_ns']]
        drain = outcomes['ok']-len(in_window)
        assert len(in_window)==end['completed_in_window'] and drain==end['drain']
        latencies = {lane:stats([r['elapsed_ns'] for r in in_window if r['lane']==lane],1e6)
                     for lane in sorted({r['lane'] for r in ops})}
        host = [row for row in data['host_sample'] if row['window']==name]
        assert host
        http_rows = [row for row in http if row['workflow'][0]!='maintenance' and
                     first<=row['workflow'][1]<first+len(offers)]
        stages = {k:stats([row[k] for row in http_rows if k in row],1e6 if k.endswith('_ns') else 1)
                  for k in ('thread_wait_ns','pool_wait_ns','connect_ns','auth_ms','decode_ms','dispatch_ms',
                            'reader_queue_ms','reader_service_ms','writer_queue_ms','writer_service_ms','serialize_ms')}
        stages['headers_wait_ns'] = stats([r['headers_ns']-r['request_sent_ns'] for r in http_rows
                                           if 'headers_ns' in r],1e6)
        stages['response_body_ns'] = stats([r['body_completed_ns']-r['headers_ns'] for r in http_rows
                                            if 'body_completed_ns' in r],1e6)
        stages['same_host_arrival_ns'] = stats([r['arrival_unix_ns']-r['request_started_unix_ns'] for r in http_rows
                                                if 'arrival_unix_ns' in r],1e6)
        for key in ('writer_queue_ms','writer_service_ms'):
            stages[key] = stats([r[key] for r in http_rows if r.get('writer_calls',0)>0 and key in r])
        errors = Counter(classify(r['status']) for r in ops if r['status']!='ok')
        reasons = Counter(r['status']+('/'+r['reason'] if r['reason'] else '')
                          for r in ops if r['status']!='ok')
        context = latencies.get('context')
        result['windows'][name] = dict(offered=len(offers), completed_in_window=len(in_window),
            missed=decisions.get('SCHEDULING_MISS',0), driver_refused=decisions.get('DRIVER_REFUSED',0),
            throughput_in_window=len(in_window)/start['duration_s'], drain=drain, error_classes=errors,
            error_reasons=reasons, passed=(len(in_window)*100>=99*len(offers) and
                   not decisions.get('SCHEDULING_MISS',0) and (generator or (context is not None and context['p95']<50))),
            lane_latency_ms=latencies, generator_lateness_ms=stats([r['generator_late_ns'] for r in offers],1e6),
            missed_offsets_ms=[(r['scheduled_ns']-start['start_ns'])/1e6 for r in offers if r['decision']=='SCHEDULING_MISS'],
            client_queue_ms=stats([r['client_queue_ns'] for r in ops],1e6), http_calls=len(http_rows),
            http_calls_with_server_arrival=sum('arrival_unix_ns' in r for r in http_rows),
            reader_refusals=sum(r.get('reader_refused',0) for r in http_rows), http_phases_ms=stages,
            host_samples=len(host), peak_pending=max(r['pending'] for r in offers),
            server_rss_peak_bytes=max(((r['server'] or {}).get('resident_bytes',0) for r in host),default=0),
            server_footprint_peak_bytes=max(((r['server'] or {}).get('physical_footprint_bytes',0) for r in host),default=0),
            sampled_compiler_processes=sorted({r['pressure']['compiler_processes'] for r in host
                                               if r['pressure'] and 'compiler_processes' in r['pressure']}))
    return result


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('capture',type=Path)
    args = parser.parse_args()
    with (args.capture/'summary.json').open('x') as stream:
        json.dump(summarize(args.capture),stream,indent=2)
        stream.write('\n')
