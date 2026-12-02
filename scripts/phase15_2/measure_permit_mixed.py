"""Collect permit headers while running the original Phase 15 mixed driver."""

import http.client
import json
import os
from pathlib import Path
import sys
import threading

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'phase15_1'))
import measure


class TracedConnection(http.client.HTTPConnection):
    def __init__(self, host, port, current_response):
        super().__init__(host, port, timeout=3.5)
        self.current_response = current_response

    def request(self, method, url, body=None, headers=None, *, encode_chunked=False):
        headers = {**(headers or {}), 'X-RelayDB-Permit-Trace': '1'}
        return super().request(method, url, body, headers, encode_chunked=encode_chunked)

    def getresponse(self):
        response = super().getresponse()
        self.current_response.permit_header = response.getheader('X-RelayDB-Permit-Trace')
        return response


class TracedTransport(measure.Transport):
    def __init__(self, endpoint, reuse):
        self.current_response = threading.local()
        super().__init__(endpoint, reuse)

    def connection(self):
        return TracedConnection(self.host, self.port, self.current_response)

    def send(self, data, credential, submitted):
        self.current_response.permit_header = None
        result, code, reason, stats = super().send(data, credential, submitted)
        header = self.current_response.permit_header
        if header is not None:
            stats['permit_trace'] = json.loads(header)
        return result, code, reason, stats


if __name__ == '__main__':
    if os.environ.get('RELAYDB_PERMIT_TRACE') != '1':
        raise SystemExit('Set RELAYDB_PERMIT_TRACE=1 for this diagnostic capture.')
    for name in tuple(os.environ):
        if name.startswith('RELAYDB_') and name != 'RELAYDB_PERMIT_TRACE':
            del os.environ[name]
    measure.Transport = TracedTransport
    raise SystemExit(measure.main())
