"""Fixed-width storage for the benchmark's per-offer HTTP results."""

from struct import Struct


_ROW = Struct("<BqqqqiI")
_MISSING_TIME = -(1 << 63)


class ObservationRows:
    def __init__(self, offers):
        self._data = bytearray(offers * _ROW.size)
        self._code_ids = {}
        self._codes = [None]

    def __setitem__(self, index, row):
        _, write, due, issued, sent, done, status, code = row
        code_id = self._code_ids.get(code)
        if code_id is None:
            code_id = len(self._codes)
            self._code_ids[code] = code_id
            self._codes.append(code)
        _ROW.pack_into(
            self._data, index * _ROW.size, write, due, issued,
            _MISSING_TIME if sent is None else sent,
            _MISSING_TIME if done is None else done,
            status, code_id,
        )

    def __iter__(self):
        for index, (write, due, issued, sent, done, status, code_id) in enumerate(_ROW.iter_unpack(self._data)):
            if code_id == 0:
                raise ValueError(f"missing benchmark result for offer {index}")
            yield (index, write, due, issued,
                   None if sent == _MISSING_TIME else sent,
                   None if done == _MISSING_TIME else done,
                   status, self._codes[code_id])
