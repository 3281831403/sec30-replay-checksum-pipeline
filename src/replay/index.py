"""Counters per family and value, kept in a compact, order-free encoding.

Contract
--------
``KINDS``
    The families this index counts.
``key_of(kind, record) -> str``
    The value one canonical record contributes to one family.
``TOP``
    Number of leading identifiers a cell keeps.
``Index.add(record, meter=None) -> None``
    Folds one canonical record into every family.
``Index.examine(kind, value, meter=None) -> {"n": int, "top": [str, ...]}``
    Hit count and leading identifiers for that key.
``Index.entries() -> int`` / ``Index.keys() -> list``
    Number of stored keys and the key list.
``Index.dump() -> bytes`` / ``Index.load(data) -> Index``
    Encoding of the whole stored state.

Cost model
----------
Every family fold costs one ``index_ops`` unit; opening a new cell costs one
extra unit.  An :meth:`examine` read costs one ``index_reads`` unit.
"""

from __future__ import annotations

import re

from .ingest import FACETS, ID_FIELD, bump, key_of

KINDS = FACETS
TOP = 6
HEADER = b'RPI1'
_SNAPSHOT_HEADER = b'RPP1'
_ID_SPLIT = re.compile(r'^([^0-9]*)([0-9]+)$')


def _varint(n):
    pieces = bytearray()
    while n >= 0x80:
        pieces.append((n & 0x7F) | 0x80)
        n >>= 7
    pieces.append(n)
    return bytes(pieces)


def _unvarint(data, pos):
    shift = 0
    total = 0
    while True:
        byte = data[pos]
        pos += 1
        total |= (byte & 0x7F) << shift
        if not byte & 0x80:
            return total, pos
        shift += 7


def _encode_ident(ident, prefixes, prefix_index):
    """Encode one id against the prefix table.

    Numeric-suffix ids collapse to one varint (tagless); anything else keeps
    an explicit length-prefixed text form.  A prefix is only tabulated when
    every occurrence shares one numeric width, so the decode is exact.
    """
    match = _ID_SPLIT.match(ident)
    if match is not None and match.group(1) in prefix_index:
        position = prefix_index[match.group(1)]
        return _varint(1 + position + int(match.group(2)) * len(prefixes))
    raw = ident.encode('utf-8')
    return b'\x00' + _varint(len(raw)) + raw


def _decode_ident(data, pos, prefixes):
    code, pos = _unvarint(data, pos)
    if code == 0:
        length, pos = _unvarint(data, pos)
        return data[pos:pos + length].decode('utf-8'), pos + length
    code -= 1
    position = code % len(prefixes)
    number = code // len(prefixes)
    prefix, width = prefixes[position]
    return prefix + str(number).zfill(width), pos


def _prefix_table(stats):
    """Prefixes whose numeric suffix width is consistent across every id."""
    widths = {}
    for _key, cell in stats.items():
        for ident in cell[1]:
            match = _ID_SPLIT.match(ident)
            if match is None:
                continue
            prefix, digits = match.group(1), match.group(2)
            width = len(digits)
            if prefix in widths and widths[prefix] != width:
                widths[prefix] = 0
            else:
                widths.setdefault(prefix, width)
    prefixes = sorted(
        (prefix, width) for prefix, width in widths.items() if width)
    return prefixes, {prefix: position for position, (prefix, _w)
                      in enumerate(prefixes)}


def encode_stats(stats, header):
    """Order-independent compact encoding of ``{(kind, value): [n, top]}``."""
    cells = sorted(stats.items(), key=lambda item: (item[0][0], item[0][1]))
    prefixes, prefix_index = _prefix_table(stats)
    out = bytearray(header)
    out += _varint(len(prefixes))
    for prefix, width in prefixes:
        raw = prefix.encode('utf-8')
        out += _varint(len(raw))
        out += raw
        out += _varint(width)
    out += _varint(len(cells))
    for (kind, value), (count, top) in cells:
        out.append(FACETS.index(kind))
        out += _varint(len(value))
        out += value.encode('utf-8')
        out += _varint(count)
        out += _varint(len(top))
        for ident in top:
            out += _encode_ident(ident, prefixes, prefix_index)
    return bytes(out)


def decode_stats(data, header):
    """Inverse of :func:`encode_stats`."""
    if not data.startswith(header):
        raise ValueError('bad index header')
    pos = len(header)
    prefix_count, pos = _unvarint(data, pos)
    prefixes = []
    for _ in range(prefix_count):
        length, pos = _unvarint(data, pos)
        prefix = data[pos:pos + length].decode('utf-8')
        pos += length
        width, pos = _unvarint(data, pos)
        prefixes.append((prefix, width))
    cell_count, pos = _unvarint(data, pos)
    stats = {}
    for _ in range(cell_count):
        kind = FACETS[data[pos]]
        pos += 1
        length, pos = _unvarint(data, pos)
        value = data[pos:pos + length].decode('utf-8')
        pos += length
        count, pos = _unvarint(data, pos)
        top_count, pos = _unvarint(data, pos)
        top = []
        for _ in range(top_count):
            ident, pos = _decode_ident(data, pos, prefixes)
            top.append(ident)
        stats[(kind, value)] = [count, top]
    if pos != len(data):
        raise ValueError('trailing index bytes')
    return stats


class Index:
    """Counters keyed by ``(family, value)``."""

    def __init__(self):
        self._stats = {}

    def add(self, record, meter=None):
        for kind in KINDS:
            bump(meter, 'index_ops')
            value = key_of(kind, record)
            cell = self._stats.get((kind, value))
            if cell is None:
                cell = [0, []]
                self._stats[(kind, value)] = cell
                bump(meter, 'index_ops')
            cell[0] += 1
            top = cell[1]
            ident = record[ID_FIELD]
            if ident not in top:
                top.append(ident)
                top.sort()
                del top[TOP:]

    def examine(self, kind, value, meter=None):
        bump(meter, 'index_reads')
        cell = self._stats.get((kind, value))
        if cell is None:
            return {'n': 0, 'top': []}
        return {'n': cell[0], 'top': list(cell[1])}

    def entries(self):
        return len(self._stats)

    def keys(self):
        return list(self._stats)

    def snapshot(self):
        return encode_stats(self._stats, _SNAPSHOT_HEADER)

    def dump(self, meter=None):
        return encode_stats(self._stats, HEADER)

    @classmethod
    def load(cls, data):
        instance = cls()
        instance._stats = decode_stats(data, HEADER)
        return instance
