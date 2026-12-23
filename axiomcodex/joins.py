"""Measure a proposed join at key grain without materializing row pairs."""
from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from functools import cache

from . import CatalogError, Release, _catalog, _connection, _resolve, _source
from .kitchen.model import quote
from .public_catalog import counties


@dataclass(frozen=True)
class JoinReport:
    allowed: bool
    warnings: list[str]
    metrics: dict[str, int]
    sources: list[dict]
    city: str | None = None


def check_join(left: Release, right: Release, *, on: str = 'h3_index') -> JoinReport:
    """Use only documented public pairings. Measure in caller order, even for a reversed pair."""
    pair = (left, right)
    sources = [r.source for r in pair]
    families = {r._row['family'] for r in pair}

    def blocked(reason):
        return JoinReport(False, [reason], {}, sources)

    if type(on) is not str or len(families) != 2 or any(on not in r._row['join_keys'] for r in pair):
        return blocked('No shared projected key for distinct families; use a reviewed crosswalk.')
    if on == 'h3_index' and 'cdc-places-tracts' in families:
        return blocked('PLACES H3 locates a tract centroid, not a health measurement for a cell.')
    if on != 'h3_index' or families != {'permit-signals','poi-intelligence'}:
        return blocked('No verified diagnostic for that pair and key.')
    places = next(r for r in pair if r._row['family'] == 'poi-intelligence')
    states = places._row['states']
    city = {'WA':'seattle-wa', 'CA':'los-angeles-ca'}.get(states[0]) if len(states) == 1 else None
    if not city:
        return blocked('No corresponding permit jurisdiction; choose a WA or CA places release.')
    warnings = ['Count each side before joining. A shared H3 cell is neither a common address nor simultaneous activity.',
                'Missing dates are not outcomes; missing status does not mean open.',
                'LA permits end May 2023.' if city == 'los-angeles-ca' else 'Undated Seattle permits are included.']
    groups, metrics = [], []
    for name, other, release in (('a','b',left), ('b','a',right)):
        release._source.verify()
        permits = release._row['family'] == 'permit-signals'
        indicator = 'issued_at' if permits else 'status'
        where = f'WHERE jurisdiction_slug = {quote(city)}' if permits else ''
        paths = ','.join(quote(str(p)) for p in release._source.paths)
        groups.append(f'''{name} AS (
            SELECT IF(regexp_full_match(h3_index, '88[0-9a-f]{{13}}'), h3_index, NULL) AS k,
                   count(*) AS n, count(*) FILTER (WHERE {indicator} IS NULL) AS missing
            FROM read_parquet([{paths}], hive_partitioning=false) {where} GROUP BY 1)''')
        metrics.extend((f'(SELECT sum(missing) FROM {name}) AS {name}_missing_{indicator}',
                        f'sum({name}_rows) AS {name}_rows',
                        f'sum({name}_rows) FILTER (k IS NULL) AS {name}_missing_or_invalid',
                        f'count(*) FILTER (k IS NOT NULL AND {name}_rows>1) AS {name}_repeated_keys',
                        f'sum({name}_rows) FILTER (k IS NOT NULL AND {other}_rows=0) AS {name}_unmatched_rows'))
    with _connection([p for r in pair for p in r._source.paths]) as db:
        result = db.execute(f'''WITH {','.join(groups)}, per_key AS (
              SELECT k, coalesce(a.n,0) AS a_rows, coalesce(b.n,0) AS b_rows
              FROM a FULL JOIN b USING (k))
            SELECT count(*) FILTER (a_rows>0 AND b_rows>0) AS matched_keys,
                   count(*) FILTER (a_rows>1 AND b_rows>1) AS many_to_many_keys,
                   sum(a_rows::HUGEINT * b_rows) AS raw_inner_join_pairs, {','.join(metrics)}
            FROM per_key''')
        values = {c[0]: value or 0 for c,value in zip(result.description,result.fetchone())}
    if values['many_to_many_keys']:
        warnings.append('Many-to-many matches multiply records. Never sum measures on the raw join.')
    return JoinReport(True, warnings, values, sources, city)


@dataclass(frozen=True)
class CountyJoinReport:
    """What an inner join on county codes keeps and loses. Counts are counties, not rows."""
    matched: int
    left_only: int
    right_only: int
    reasons: list[dict]
    lost: list[dict]
    warnings: list[str]
    sources: list[dict]

    @property
    def lossless(self) -> bool:
        return not (self.left_only or self.right_only)


@cache
def _county_evidence():
    record = _catalog()['county_codes']
    explained = {**{name: (text, counties.FIXES[name], None) for name, text in counties.REASONS.items()},
                 **{change['id']: (change['text'], change['fix'], change['source']) for change in record['changes']}}
    return record, dict(record['counties']), explained


def _county_side(side, value):
    """(codes, source, warning) for a catalog_id, or for the caller's own county codes."""
    record, names, _ = _county_evidence()
    if type(value) is str:
        row = _resolve(value, None, None)
        entry = record['datasets'].get(row['catalog_id'])
        if entry is None:
            raise CatalogError(f"{row['catalog_id']} has no single county column. Use discover('county_fips') to find ones that do.")
        keys = (counties.unpack(entry['county_positions'], list(names)) if 'county_positions' in entry
                else frozenset(entry['codes']))
        held = entry['rows'] - entry['rows_without_key']
        warning = (f"{side}: {held:,} rows cover {len(keys):,} counties. Reduce to one row per county before joining, "
                   'or the join multiplies rows.') if held > len(keys) else None
        return {'width': entry['width'], 'keys': keys}, {**_source(row), 'county_column': entry['column']}, warning
    if not isinstance(value, Iterable):
        raise CatalogError('Give a catalog_id or a list of county codes.')
    codes = list(value)
    if not codes or any(type(c) is not str or len(c) != 5 or not (c.isascii() and c.isdigit()) for c in codes):
        raise CatalogError("County codes must be 5-digit text with leading zeros kept, such as '01001'.")
    keys = frozenset(codes)
    warning = None if len(keys) == len(codes) else f'{side}: {len(codes):,} codes cover {len(keys):,} counties. Repeated codes multiply rows.'
    return {'width': 5, 'keys': keys}, {'catalog_id': None, 'county_codes_supplied': len(keys)}, warning


def check_county_join(left: str | Iterable[str], right: str | Iterable[str]) -> CountyJoinReport:
    """Say which counties a join would drop, and why. Each side is a catalog_id or your own 5-digit codes.

    Uses the county codes measured in the pinned releases, so nothing is downloaded.
    """
    record, names, explained = _county_evidence()
    (a, left_source, left_warning), (b, right_source, right_warning) = _county_side('left', left), _county_side('right', right)
    changes = record['changes']
    result = counties.compare(a, b, changes)
    lost = [] if counties.FORMAT in result['reasons'] else [
        {'side': side, 'county_fips': code, 'name': names.get(code), 'reason': counties.reason(code, other, changes)}
        for side, codes, other in (('left', a['keys'] - b['keys'], b['keys']), ('right', b['keys'] - a['keys'], a['keys']))
        for code in sorted(codes)]
    reasons = [{'reason': name, 'left_only': pair[0], 'right_only': pair[1],
                **dict(zip(('explanation', 'fix', 'reference'), explained[name]))}
               for name, pair in sorted(result['reasons'].items(), key=lambda item: -sum(item[1]))]
    warnings = [w for w in (left_warning, right_warning) if w]
    warnings.append('A matching code does not prove the same year or the same boundaries on both sides.')
    return CountyJoinReport(result['matched'], result['left_only'], result['right_only'], reasons, lost, warnings,
                            [left_source, right_source])
