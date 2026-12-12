"""Reporting: fold answers and counters into one complete summary mapping.

Contract
--------
``FIELDS``
    The eighteen names a summary carries, no more and no fewer.
``build(answers, truth=None, metrics=None) -> dict``
    Build the operational summary for ``answers``.
"""

from __future__ import annotations

FIELDS = ('replays', 'sealed', 'voided', 'voided_by_reason', 'checks',
          'answered', 'rejected', 'matched', 'match_share', 'parse_cost',
          'index_cost', 'scan_cost', 'reads', 'warm', 'cold', 'buckets',
          'digest', 'bytes')

SEEN = FIELDS[0]
KEPT = FIELDS[1]
DISCARDED = FIELDS[2]
REASONS = FIELDS[3]
PROBES = FIELDS[4]
ANSWERED = FIELDS[5]
REFUSED = FIELDS[6]
MATCHED = FIELDS[7]
SHARE = FIELDS[8]
INTAKE = FIELDS[9]
INDEX_COST = FIELDS[10]
PROBE_COST = FIELDS[11]
READS = FIELDS[12]
WARM = FIELDS[13]
COLD = FIELDS[14]
KEYS_FIELD = FIELDS[15]
DIGEST = FIELDS[16]
BYTES = FIELDS[17]


def _quality(answers, truth):
    """Correct answers and share over the answers that carry a truth entry."""
    if not truth:
        return 0, 0.0
    matched = 0
    seen = 0
    for answer in answers:
        wanted = truth.get(answer.get('rid'))
        if wanted is None:
            continue
        seen += 1
        if (int(answer['total']) == int(wanted[0])
                and list(answer['head']) == list(wanted[1])):
            matched += 1
    return matched, (matched / seen if seen else 0.0)


def build(answers, truth=None, metrics=None):
    """Build the operational summary for ``answers``."""
    metrics = metrics or {}
    matched, share = _quality(answers, truth)
    reasons = dict(metrics.get('voided_by_reason') or {})
    return {
        SEEN: int(metrics.get('rows_seen', 0)),
        KEPT: int(metrics.get('rows_accepted', 0)),
        DISCARDED: int(metrics.get('rows_refused', 0)),
        REASONS: reasons,
        PROBES: int(metrics.get('requests_seen', 0)),
        ANSWERED: int(metrics.get('requests_answered', len(answers))),
        REFUSED: int(metrics.get('requests_refused', 0)),
        MATCHED: matched,
        SHARE: share,
        INTAKE: int(metrics.get('ingest_ops', 0)),
        INDEX_COST: int(metrics.get('index_ops', 0)),
        PROBE_COST: int(metrics.get('query_ops', 0)),
        READS: int(metrics.get('index_reads', 0)),
        WARM: int(metrics.get('cache_hits', 0)),
        COLD: int(metrics.get('cache_misses', 0)),
        KEYS_FIELD: int(metrics.get('buckets', 0)),
        DIGEST: str(metrics.get('digest', '')),
        BYTES: int(metrics.get('bytes', 0)),
    }
