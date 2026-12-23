"""Local geography conversion. CLI and browser share the same checks and arithmetic."""
from __future__ import annotations

from collections import defaultdict
import csv
from dataclasses import dataclass
from decimal import Decimal
import hashlib
import io
import re

import duckdb
import h3

from .history import ACS, CT_NOTE

MAX_BYTES = 2 * 1024 * 1024
MAX_ROWS = 20_000
MAX_OUTPUT = 100_000


@dataclass(frozen=True)
class Route:
    label: str
    fields: tuple[str, str]
    example: str
    note: str
    target: str
    vintage: str = ''
    needs: str = ''
    basis: str = 'direct'


TRACT = ('tract_geoid', 'geography_vintage')
COUNTY = ('county_fips', 'geography_vintage')
ZCTA = ('zcta5', 'geography_vintage')
AREA = 'Land overlap is not population. Even a matching code can have a different footprint.'
ZONES = 'Census ZCTAs are not USPS ZIPs. Keep missing shares; never redistribute them.'
ROUTES = {
    'tract-county': Route('Tract → county', TRACT, '01001020100,2020\n09001010100,2010',
        '2010 or 2020 Census only. Extracts the five-digit parent prefix. Syntax alone does not verify existence.',
        'county_fips'),
    'point-h3': Route('Coordinates → H3', ('latitude', 'longitude'), '47.6062,-122.3321',
        'WGS84 decimal degrees, latitude first. Resolution 8 indexes a point, not a polygon.', 'h3_index'),
    'county-cbsa': Route('County → CBSA · July 2023', COUNTY, '12089,2023-07',
        'Use the July 2023 OMB delineation. Includes metro and micro areas. Absent does not mean invalid.',
        'cbsa_code', '2023-07', 'metro'),
    'county-history': Route('County history · 2021 vs 2022', COUNTY, '09001,2021\n09110,2022',
        'Compare Gazetteer codes, names, ANSI and areas. Same fields do not prove identical boundaries. ' + CT_NOTE,
        'observation', '', 'history', 'lookup'),
    'tract-zcta': Route('Tract → ZCTA · 2020', TRACT, '36005007100,2020', ZONES,
        'zcta5', '2020', 'zctas', 'land'),
    'zcta-tract': Route('ZCTA → tract · 2020', ZCTA, '10455,2020', ZONES,
        'tract_geoid', '2020', 'zctas', 'land'),
    'tract-2010-2020': Route('Tract · 2010 → 2020', TRACT, '37021002301,2010', AREA,
        'tract_geoid', '2010', 'tracts', 'land'),
    'tract-2020-2010': Route('Tract · 2020 → 2010', TRACT, '37089930701,2020', AREA,
        'tract_geoid', '2020', 'tracts', 'land'),
}


def routes(reference: dict) -> dict:
    result = {}
    for key, route in ROUTES.items():
        bases = [route.basis]
        if route.needs == 'zctas' and reference['block_coverage']:
            bases.extend(('population', 'housing'))
        result[key] = {'id': key, 'label': route.label, 'fields': route.fields, 'bases': bases,
                       'enabled': not route.needs or route.needs in reference['available'],
                       'example': ','.join(route.fields) + '\n' + route.example + '\n', 'note': route.note}
    return result


def _input(data: bytes, route: Route):
    if len(data) > MAX_BYTES or b'\x00' in data:
        raise ValueError('Choose a UTF-8 CSV of at most 2 MiB without NUL characters')
    reader = csv.reader(io.StringIO(data.decode('utf-8-sig'), newline=''), strict=True)
    header = next(reader, [])
    counts = 'count' in header
    expected = [*route.fields, *(['count'] if counts and route.basis != 'lookup' else [])]
    if sorted(header) != sorted(expected):
        raise ValueError('Expected only ' + ','.join(route.fields) +
                         ('. No values for history.' if route.basis == 'lookup' else
                          ' and optionally count. Never use ZIP codes, rates, ranks or unrelated columns.'))
    rows = []
    for i, values in enumerate(reader, 1):
        if i > MAX_ROWS:
            raise ValueError('Split files larger than 20,000 records into smaller batches')
        if len(values) != len(header):
            raise ValueError(f'Wrong column count at record {i}')
        row = dict(zip(header, values))
        if counts and not re.fullmatch('[0-9]{1,11}', row['count']):
            raise ValueError(f'Record {i}: count must be an additive whole number of at most 11 digits')
        rows.append((row[route.fields[0]], row[route.fields[1]], int(row['count']) if counts else None))
    if not rows:
        raise ValueError('No input records')
    return rows, counts


def _edges(db, route: Route, basis: str, keys: set[str], available: list[str]):
    """Fetch just the requested sources, *after* denominators have been fixed."""
    result = defaultdict(list)
    if not keys or not route.needs:
        return result
    if route.needs == 'metro':
        sql = "SELECT county_fips, cbsa_code, 1, 1, cbsa_type || ': ' || cbsa_title FROM metro"
    elif route.needs == 'history':
        notes = (" || '; reported notes: ' || (SELECT count(*) FROM notes n WHERE n.county_fips=h.county_fips)"
                 if 'notes' in available else '')
        sql = f"""SELECT county_fips, observation, NULL, NULL,
            '2021: ' || coalesce(name_2021,'absent') || '; 2022: ' || coalesce(name_2022,'absent'){notes}
            FROM history h"""
    elif route.needs == 'tracts':
        src, dst = ('tract10', 'tract20') if route.vintage == '2010' else ('tract20', 'tract10')
        sql = f"SELECT {src}, {dst}, part, {src}_land, '' FROM tparts"
    else:
        src, dst = ('tract', 'zcta') if route.fields == TRACT else ('zcta', 'tract')
        mass = 'part' if basis == 'land' else basis
        sql = f"SELECT {src}, {dst}, {mass}, {src}_{basis}, '' FROM zweights"
    records = db.execute(f'''SELECT * FROM ({sql}) e(src,dst,mass,whole,detail)
        WHERE src IN (SELECT unnest(?)) ORDER BY src,dst''', [list(keys)])
    for source, *edge in records.fetchall():
        result[source].append(edge)
    return result


def _point(lat: str, lon: str) -> str | None:
    if not all(re.fullmatch(r'[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)', x) for x in (lat, lon)):
        return None
    if abs(Decimal(lat)) > 90 or abs(Decimal(lon)) > 180:
        return None
    return h3.latlng_to_cell(float(lat), float(lon), 8)


def _vintage(route: Route, supplied: str) -> str | None:
    if route.needs == 'history':
        return '2021–2022' if supplied in ('2021', '2022') else None
    if route.needs == 'tracts':
        return ('2020' if supplied == '2010' else '2010') if supplied == route.vintage else None
    if not route.vintage:
        return supplied if supplied in ('2010', '2020') else None
    return supplied if supplied == route.vintage else None


def convert(db, reference: dict, key: str, basis: str, data: bytes) -> dict:
    options = routes(reference).get(key)
    if not options or not options['enabled'] or basis not in options['bases']:
        raise ValueError('Route or weighting basis unavailable. Supply the matching full local references.')
    route = ROUTES[key]
    rows, counts = _input(data, route)
    coords = key == 'point-h3'
    pattern = re.compile('[0-9]{11}' if route.fields == TRACT else '[0-9]{5}')
    keys = {k for k, v, _ in rows if not coords and pattern.fullmatch(k) and _vintage(route, v)}
    edges = _edges(db, route, basis, keys, reference['available'])
    warnings = [route.note]
    if basis == 'land' and route.needs == 'zctas':
        warnings.append(AREA)
    if basis in ('population', 'housing'):
        warnings.append(reference['block_coverage']['caution'])
    if route.needs == 'history':
        warnings.append(ACS)
    if counts:
        warnings.append('Only additive counts. Sum allocated_count, not input rows repeated across overlaps.')
    stats = dict.fromkeys(('matched_rows', 'unmatched_rows', 'split_rows', 'partial_rows',
                           'zero_denominator_rows', 'invalid_rows', 'incomplete_rows', 'unassigned_rows'), 0)
    output = io.StringIO(newline='')
    writer = csv.writer(output)
    columns = ['input_row', 'source_id', 'source_vintage', route.target, 'target_vintage',
               'status', 'basis', 'part', 'denominator', 'share', 'detail']
    if counts:
        columns += ['allocated_count', 'unallocated_count']
    writer.writerow(columns)
    preview = [columns]
    total = 0
    lost = Decimal(0)
    output_rows = 0
    for i, (src, vintage, count) in enumerate(rows, 1):
        status = ''
        parts = []
        if coords:
            point = _point(src, vintage)
            src, vintage, target_vintage = '', '', 'H3 r8'
            if point:
                parts = [(point, 1, 1, '')]
            else:
                status = 'invalid_point'
        else:
            target_vintage = _vintage(route, vintage)
            if not pattern.fullmatch(src):
                src, status = '', 'invalid_identifier'
            if not target_vintage:
                vintage, status = '', 'wrong_vintage'
            if not status:
                if key == 'tract-county':
                    parts = [(src[:5], 1, 1, 'prefix_only')]
                else:
                    parts = edges.get(src, [])
                    if not parts:
                        status = 'no_reference_match'
                    elif basis == 'lookup':
                        if (parts[0][0], vintage) in (('added', '2021'), ('removed', '2022')):
                            status = 'not_in_vintage'
                    elif parts[0][2] is None:
                        status = 'incomplete_coverage'
                        stats['incomplete_rows'] += 1
                    elif not parts[0][2]:
                        status = 'zero_denominator'
                        stats['zero_denominator_rows'] += 1
        if status in ('invalid_point', 'invalid_identifier', 'wrong_vintage', 'not_in_vintage'):
            stats['invalid_rows'] += 1
        matched = not status and any(dst is not None and (num or basis == 'lookup') for dst, num, _, _ in parts)
        stats['matched_rows' if matched else 'unmatched_rows'] += 1
        split = sum(p[0] is not None for p in parts) > 1
        stats['split_rows'] += int(split)
        unassigned = sum(num or 0 for dst, num, _, _ in parts if dst is None)
        stats['unassigned_rows'] += int(any(p[0] is None for p in parts))
        stats['partial_rows'] += int(bool(matched and unassigned))
        if counts:
            total += count
            missing = Decimal(count) if status else Decimal(count) * unassigned / parts[0][2]
            lost += missing
        for j, (dst, num, den, detail) in enumerate(parts or [(None, None, None, '')]):
            output_rows += 1
            if output_rows > MAX_OUTPUT:
                raise ValueError('Over 100,000 output rows; split this file into smaller batches')
            reason = status or ('unassigned' if dst is None else 'overlap' if split else 'matched')
            share = Decimal(num) / den if den else None
            row = [i, src, vintage, dst, target_vintage, reason, basis, num, den, share, detail]
            if counts:
                allocated = share * count if dst is not None and share is not None else None
                # A failed source contributes its count exactly once, even for many zero-area parts.
                residual = missing if (status and not j) or (not status and dst is None) else 0
                row.extend((allocated, residual))
            writer.writerow(row)
            if len(preview) <= 5:
                preview.append(['' if x is None else str(x) for x in row])
    if stats['incomplete_rows']:
        warnings.append('Missing block coverage for an entire source or part of it. No rescaling.')
    if stats['unassigned_rows']:
        warnings.append('Blank target = unassigned tract part; included in the denominator.')
    result = output.getvalue()
    quality = {'format': 'axiom-geography-conversion/1', 'route': key, 'basis': basis,
               'input_rows': len(rows), 'output_rows': output_rows, **stats, 'warnings': warnings,
               'input_sha256': hashlib.sha256(data).hexdigest(),
               'csv_sha256': hashlib.sha256(result.encode()).hexdigest(),
               'duckdb': duckdb.__version__, 'h3': h3.__version__, 'reference': reference if route.needs else None}
    if counts:
        quality.update(input_count=total, allocated_count=float(total-lost), unallocated_count=float(lost))
    return {'csv': result, 'quality': quality, 'preview': preview}
