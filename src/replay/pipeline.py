"""Pipeline: the entry point wiring intake, counters, store, answering, summary.

Contract
--------
``Pipeline()``
    Empty model.
``Pipeline.ingest(rows) -> {"accepted": int, "rejected": int}``
    Folds one batch into the model; unreadable records are refused with a
    reason and never touch the counters.
``Pipeline.query(requests) -> [answer, ...]``
    Returns one answer per readable probe, in input order; dirty probes and
    duplicate identifiers are skipped.
``Pipeline.snapshot() -> bytes``
    One order-independent byte string for the whole model state.
``Pipeline.metrics() -> dict``
    Counter mapping.
``Pipeline.report(truth=None) -> dict``
    Summary over the full model state and the last answers.
``run(rows, requests, truth=None)``
    One-shot helper used by the checks and by ``tools/bench.py``.
"""

from __future__ import annotations

import hashlib

from . import cache as cache_module
from . import index as index_module
from . import ingest, query as query_module, report as report_module
from .ingest import Rejected, bump


class Pipeline:
    """Model state for one server run."""

    def __init__(self):
        self._index = index_module.Index()
        self._cache = cache_module.Cache(self._index)
        self._meter = {}
        self._answers = []
        self._snapshot = None
        self._reasons = {}

    @property
    def index(self):
        return self._index

    @property
    def cache(self):
        return self._cache

    def ingest(self, rows):
        rows = list(rows)
        batch = ingest.ingest_batch(rows, self._meter)
        accepted = 0
        for record in batch['accepted']:
            self._index.add(record, self._meter)
            accepted += 1
        rejected = len(batch['rejected'])
        for item in batch['rejected']:
            reason = item['reason']
            self._reasons[reason] = self._reasons.get(reason, 0) + 1
        bump(self._meter, 'rows_seen', len(rows))
        bump(self._meter, 'rows_accepted', accepted)
        bump(self._meter, 'rows_refused', rejected)
        # Fresh records change the counters, so cached answers go stale.
        self._cache.clear()
        self._snapshot = None
        return {'accepted': accepted, 'rejected': rejected}

    def query(self, requests):
        requests = list(requests)
        bump(self._meter, 'requests_seen', len(requests))
        answers = []
        seen_rids = set()
        refused = 0
        for raw in requests:
            try:
                request = ingest.normalize_request(raw, self._meter)
            except Rejected:
                bump(self._meter, 'query_ops')
                refused += 1
                continue
            if request['rid'] in seen_rids:
                bump(self._meter, 'query_ops')
                refused += 1
                continue
            seen_rids.add(request['rid'])
            answers.append(query_module.answer(
                self._index, self._cache, request, self._meter))
        bump(self._meter, 'requests_answered', len(answers))
        bump(self._meter, 'requests_refused', refused)
        self._answers = answers
        return answers

    def metrics(self):
        return dict(self._meter)

    def snapshot(self):
        if self._snapshot is None:
            data = self._index.snapshot()
            self._snapshot = data
            self._meter['bytes'] = len(data)
            self._meter['digest'] = hashlib.sha256(data).hexdigest()
        return self._snapshot

    def report(self, truth=None):
        self.snapshot()
        metrics = dict(self._meter)
        metrics.setdefault('rows_seen', 0)
        metrics.setdefault('rows_accepted', 0)
        metrics.setdefault('rows_refused', 0)
        metrics.setdefault('requests_seen', 0)
        metrics.setdefault('requests_answered', 0)
        metrics.setdefault('requests_refused', 0)
        metrics['voided_by_reason'] = dict(self._reasons)
        metrics['buckets'] = self._index.entries()
        return report_module.build(self._answers, truth, metrics)


def run(rows, requests, truth=None):
    """Ingest, answer and summarise one batch."""
    pipe = Pipeline()
    pipe.ingest(rows)
    answers = pipe.query(requests)
    snapshot = pipe.snapshot()
    summary = pipe.report(truth)
    return {'answers': answers, 'report': summary,
            'snapshot': snapshot, 'bytes': len(snapshot)}
