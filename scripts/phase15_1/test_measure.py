"""Check masked replay-retention boundaries and lossless capture plumbing."""

import asyncio
import json
from pathlib import Path
import tempfile
import unittest

from measure import Capture, ProtocolError, retained
from summarize import classify, stats


class Replay:
    def __init__(self):
        self.client = self
        self.cursor = {'shard_id':1,'generation':'g','stream_id':'s','sequence':0}

    async def call(self, func, value):
        return await func(value)

    async def command(self, request):
        if request['op']=='event_head':
            return {**self.cursor,'sequence':67}
        after = request['after']['sequence']
        if after < 1:
            raise ProtocolError('RESYNC_REQUIRED')
        page = [dict(event_id=f'e{i}',collection='audit',record_id=f'p{i}')
                for i in range(after+1,min(67,after+request['limit'])+1)]
        delivered = after+len(page)
        return dict(events=page,cursor={**self.cursor,'sequence':delivered},has_more=delivered<67)


class DriverTests(unittest.TestCase):
    def test_retained_suffix_is_verified_in_order_after_reopen(self):
        replay = Replay()
        before, doc_ids = asyncio.run(retained(replay,replay.cursor))
        self.assertTrue(before['expired_prefix'])
        self.assertEqual(before['anchor']['sequence'],1)
        self.assertEqual(before['count'],66)
        self.assertEqual(doc_ids,{f'p{i}' for i in range(2,68)})
        after, _ = asyncio.run(retained(replay,before['anchor']))
        self.assertEqual(before['digest'],after['digest'])

    def test_trace_drains_every_record_without_dropping_schedule_events(self):
        with tempfile.TemporaryDirectory() as directory:
            for mode in ('inline','queued'):
                path = Path(directory)/mode
                with Capture(path,mode) as capture:
                    for i in range(256):
                        capture.emit({'i':i})
                self.assertEqual([json.loads(line)['i'] for line in path.read_text().splitlines()],list(range(256)))

    def test_error_classes_and_percentiles_remain_distinct(self):
        self.assertEqual(classify('DEADLINE_EXCEEDED'),'expiry')
        self.assertEqual(classify('WRITE_OUTCOME_UNKNOWN'),'ambiguous_write')
        self.assertEqual(classify('CLIENT_POOL_TIMEOUT'),'transport')
        self.assertEqual(classify('OVERLOADED'),'admission')
        self.assertEqual(stats([5,8,2])['p95'],8)
