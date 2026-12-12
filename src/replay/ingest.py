"""Intake for the 回放校验和 pipeline.

Contract
--------
``SCHEMA``
    Record fields, in order: (replay, mode, seal, frames, chunks, slack).
``FACETS``
    The queryable families: (mode, seal, frameb, chunkb, deltab).
``normalize_record(raw, meter=None) -> dict``
    Canonical record with the keys in :data:`SCHEMA`.
``normalize_request(raw, meter=None) -> dict``
    Canonical probe with ``rid``, ``facet``, ``key`` and ``want``.
``ingest_batch(rows, meter=None)`` / ``request_batch(requests, meter=None)``
    Split one batch into the readable items and the refusals, keeping the
    position and reason of every refusal.

Cost model
----------
Examining one field costs one ``ingest_ops`` unit; an accepted record then
costs one fold unit.  Refusals stop at the first unreadable field.
"""

from __future__ import annotations

import re

SCHEMA = ('replay', 'mode', 'seal', 'frames', 'chunks', 'slack')
FACETS = ('mode', 'seal', 'frameb', 'chunkb', 'deltab')
MAX_HEAD = 6
MAX_ID = 18
ID_FIELD = 'replay'
WORDS = ('mode', 'seal')
NUMBERS = ('frames', 'chunks', 'slack')

WORD_VALUES = ('solo', 'coop', 'ranked', 'arena', 'custom', 'tutorial')
SEAL_VALUES = ('ok', 'mismatch', 'short')
BAND_VALUES = ('f0', 'f1', 'f2', 'f3', 'c0', 'c1', 'c2', 'c3',
               'd0', 'd1', 'd2', 'd3')
FACET_VALUES = {
    'mode': WORD_VALUES,
    'seal': SEAL_VALUES,
    'frameb': ('f0', 'f1', 'f2', 'f3'),
    'chunkb': ('c0', 'c1', 'c2', 'c3'),
    'deltab': ('d0', 'd1', 'd2', 'd3'),
}

# (source field or expression, band edges, band codes)
BANDS = {
    'frameb': ('frames', (3, 6, 8), ('f0', 'f1', 'f2', 'f3')),
    'chunkb': ('chunks', (2, 5, 8), ('c0', 'c1', 'c2', 'c3')),
    'deltab': ('|frames-chunks|', (2, 4, 7), ('d0', 'd1', 'd2', 'd3')),
}

# Inclusive legal ranges for the numeric fields.
RANGES = {
    'frames': (0, 9),
    'chunks': (0, 9),
    'slack': (1, 64),
}

_ID_RE = re.compile(r'^[A-Za-z0-9_-]+$')


class Rejected(ValueError):
    """Raised when a raw 回放校验和 record or probe cannot be read."""


def bump(meter, key, n=1):
    """Add ``n`` to ``meter[key]`` when a meter is supplied."""
    if meter is not None:
        meter[key] = meter.get(key, 0) + n


def band(value, edges, codes):
    """Code of ``value`` in one banded family."""
    for edge, code in zip(edges, codes):
        if value < edge:
            return code
    return codes[-1]


def key_of(facet, record):
    """Value a canonical record contributes to one family."""
    rule = BANDS.get(facet)
    if rule is None:
        return record[facet]
    source, edges, codes = rule
    if source.startswith('|'):
        left, right = source.strip('|').split('-')
        value = abs(record[left] - record[right])
    else:
        value = record[source]
    return band(value, edges, codes)


def normalize_record(raw, meter=None):
    """Read one raw record into its canonical, validated form."""
    if not isinstance(raw, dict):
        bump(meter, 'ingest_ops', len(SCHEMA))
        raise Rejected('not-a-mapping')
    out = {}
    for name in SCHEMA:
        bump(meter, 'ingest_ops')
        if name not in raw:
            raise Rejected('missing:' + name)
        value = raw[name]
        if name == ID_FIELD:
            if not isinstance(value, str):
                raise Rejected('type:' + name)
            text = value.strip()
            if not (1 <= len(text) <= MAX_ID) or _ID_RE.match(text) is None:
                raise Rejected('bad:' + name)
            out[name] = text
        elif name in WORDS:
            if not isinstance(value, str):
                raise Rejected('type:' + name)
            text = value.strip().lower()
            allowed = WORD_VALUES if name == 'mode' else SEAL_VALUES
            if text not in allowed:
                raise Rejected('bad:' + name)
            out[name] = text
        else:
            if isinstance(value, bool) or not isinstance(value, int):
                raise Rejected('type:' + name)
            low, high = RANGES[name]
            if not low <= value <= high:
                raise Rejected('range:' + name)
            out[name] = value
    bump(meter, 'ingest_ops')
    return out


def normalize_request(raw, meter=None):
    """Read one raw probe into its canonical, validated form."""
    if not isinstance(raw, dict):
        raise Rejected('not-a-mapping')
    if 'rid' not in raw:
        raise Rejected('missing:rid')
    rid = raw['rid']
    if not isinstance(rid, str) or not rid.strip():
        raise Rejected('bad:rid')
    rid = rid.strip()
    if 'facet' not in raw:
        raise Rejected('missing:facet')
    facet = raw['facet']
    if not isinstance(facet, str):
        raise Rejected('type:facet')
    facet = facet.strip().lower()
    if facet not in FACET_VALUES:
        raise Rejected('bad:facet')
    if 'key' not in raw:
        raise Rejected('missing:key')
    key = raw['key']
    if not isinstance(key, str):
        raise Rejected('type:key')
    key = key.strip().lower()
    if key not in FACET_VALUES[facet]:
        raise Rejected('bad:key')
    if 'want' not in raw:
        raise Rejected('missing:want')
    want = raw['want']
    if isinstance(want, bool) or not isinstance(want, int):
        raise Rejected('type:want')
    if not 1 <= want <= MAX_HEAD:
        raise Rejected('range:want')
    return {'rid': rid, 'facet': facet, 'key': key, 'want': want}


def ingest_batch(rows, meter=None):
    """Read a batch of records, keeping the readable ones apart from refusals."""
    accepted = []
    rejected = []
    for position, raw in enumerate(rows):
        try:
            accepted.append(normalize_record(raw, meter))
        except Rejected as exc:
            rejected.append({'index': position, 'reason': str(exc)})
    return {'accepted': accepted, 'rejected': rejected}


def request_batch(requests, meter=None):
    """Read a batch of probes, keeping the readable ones apart from refusals."""
    accepted = []
    rejected = []
    for position, raw in enumerate(requests):
        try:
            accepted.append(normalize_request(raw, meter))
        except Rejected as exc:
            rejected.append({'index': position, 'reason': str(exc)})
    return {'accepted': accepted, 'rejected': rejected}
