"""Probe answering: cache-first counters, with the index only on a miss.

Contract
--------
``answer(index, cache, request, meter=None) -> {"rid": str, "total": int,
"head": [str, ...]}``
    One answer for one canonical probe.
``answer_all(index, cache, requests, meter=None) -> [answer, ...]``
    One answer per probe, in input order.

Cost model
----------
Answering costs one ``query_ops`` unit up front.  A cache hit adds nothing;
a cache miss falls through to the index (one ``index_reads`` unit plus three
``query_ops`` units) and refreshes the store, so a repeated batch is nearly
free.
"""

from __future__ import annotations

from .ingest import bump

MISS_COST = 3


def answer(index, cache, request, meter=None):
    """Answer one canonical probe, refreshing the store on a miss."""
    bump(meter, 'query_ops')
    facet = request['facet']
    value = request['key']
    want = request['want']
    stat = None
    if cache is not None:
        stat = cache.lookup(facet, value, meter)
    if stat is None:
        stat = index.examine(facet, value, meter)
        bump(meter, 'query_ops', MISS_COST)
        if cache is not None:
            cache.store(facet, value, stat, meter)
    total = int(stat['n'])
    return {'rid': request['rid'], 'total': total,
            'head': list(stat['top'])[:want]}


def answer_all(index, cache, requests, meter=None):
    """Answer every canonical probe in input order."""
    return [answer(index, cache, request, meter) for request in requests]
