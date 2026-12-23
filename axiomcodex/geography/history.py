"""Compare named releases. Keep reported events and overlaps separate from observations."""
from __future__ import annotations

import csv
from datetime import date
from pathlib import Path
import re
from urllib.parse import urlsplit


CT_NOTE = (
    'Connecticut: the 2022 Gazetteer replaces eight county codes with nine planning regions. '
    '2018–2022 ACS five-year levels 313, 322, 353, 354, 362 and 363 still use former counties. '
    'Check the product, not just the year. No successor is inferred.'
)
ACS = 'https://www.census.gov/programs-surveys/acs/technical-documentation/user-notes/2023-01.html'


def county_history(db) -> None:
    db.execute('''
        CREATE TEMP TABLE history AS
        SELECT county_fips, a.county_name AS name_2021, b.county_name AS name_2022,
            a.aland_sqm AS land_2021, b.aland_sqm AS land_2022,
            a.awater_sqm AS water_2021, b.awater_sqm AS water_2022,
            a.ansi_code AS ansi_2021, b.ansi_code AS ansi_2022,
            CASE WHEN a.county_fips IS NULL THEN 'added'
                 WHEN b.county_fips IS NULL THEN 'removed'
                 ELSE coalesce(nullif(concat_ws('+',
                     IF(a.county_name <> b.county_name, 'name_changed', NULL),
                     IF(a.ansi_code <> b.ansi_code, 'ansi_changed', NULL),
                     IF(a.aland_sqm <> b.aland_sqm OR a.awater_sqm <> b.awater_sqm, 'area_changed', NULL)
                 ), ''), 'same_fields') END AS observation
        FROM counties21 a FULL JOIN counties22 b USING (county_fips)
    ''')


# Reviewed, structured local county notes only. Legal dates never select a statistical vintage.
NOTE_FIELDS = ('state_fips', 'entity_type', 'entity_code', 'name', 'change_type',
               'effective_date', 'reported_date', 'ansi_code', 'evidence_uri')


def load_notes(db, path: Path) -> int:
    events = set()
    with path.open('r', encoding='utf-8-sig', newline='') as stream:
        reader = csv.reader(stream, strict=True)
        if next(reader, None) != list(NOTE_FIELDS):
            raise ValueError('County notes require: ' + ','.join(NOTE_FIELDS))
        for row in reader:
            state, kind, code, name, change, effective, reported, ansi, uri = row
            link = urlsplit(uri)
            if not (re.fullmatch('[0-9]{2}', state) and kind == 'county'
                    and re.fullmatch('[0-9]{3}', code) and re.fullmatch('([0-9]{8})?', ansi)
                    and all(text.strip() and text.lstrip()[0] not in '=+@-' and text.isprintable()
                            for text in (name, change))
                    and link.scheme == 'https' and link.netloc in ('www.census.gov', 'www2.census.gov')
                    and not link.query and uri.isprintable() and uri.startswith('https://')
                    and date.fromisoformat(reported).isoformat() == reported
                    and (not effective or date.fromisoformat(effective).isoformat() == effective)):
                raise ValueError(f'Invalid Census county note on line {reader.line_num}')
            event = (state + code, name, change, effective or None, reported, ansi or None, uri)
            if event in events:
                raise ValueError('Duplicate county note')
            events.add(event)
    if not events:
        raise ValueError('Empty county notes')
    db.execute('''CREATE TEMP TABLE notes(county_fips VARCHAR, name VARCHAR, change_type VARCHAR,
        effective_date DATE, reported_date DATE, ansi_code VARCHAR, evidence_uri VARCHAR)''')
    db.executemany('INSERT INTO notes VALUES (?, ?, ?, ?, ?, ?, ?)', sorted(events, key=str))
    return len(events)


# Official ACS22 relationship file field suffixes and text widths. These are geographic
# intersections, not a source of population weights or an old county -> new county bridge.
CT_LAYOUTS = {
    'cd11822_county22': ('CD118_22', 4, 'COUNTY_22', 5),
    'sldl202222_county22': ('SLDL2022_22', 5, 'COUNTY_22', 5),
    'sldu202222_county22': ('SLDU2022_22', 5, 'COUNTY_22', 5),
    'cousub22_blkgrp20': ('COUSUB_22', 10, 'BLKGRP_20', 12),
    'cousub22_puma520': ('COUSUB_22', 10, 'PUMA5_20', 7),
    'cousub22_tract22': ('COUSUB_22', 10, 'TRACT_22', 11),
    'cousub22_zcta520': ('COUSUB_22', 10, 'ZCTA5_20', 5),
}


def load_ct(db, path: Path) -> int:
    key = path.name.removeprefix('acs22_').removesuffix('_st09.txt')
    if key not in CT_LAYOUTS or path.name != f'acs22_{key}_st09.txt':
        raise ValueError('Use the published ACS22 Connecticut relationship filename')
    left, n, right, m = CT_LAYOUTS[key]
    pairs = {}
    with path.open('r', encoding='utf-8-sig', newline='') as stream:
        reader = csv.DictReader(stream, delimiter='|', strict=True)
        headers = reader.fieldnames or []
        required = {f'GEOID_{left}', f'GEOID_{right}', 'AREALAND_PART', 'AREAWATER_PART'}
        if not required.issubset(headers) or len(set(headers)) != len(headers):
            raise ValueError('Unexpected ACS22 relationship fields')
        for row in reader:
            a, b = row[f'GEOID_{left}'], row[f'GEOID_{right}']
            land, water = row['AREALAND_PART'], row['AREAWATER_PART']
            if (None in row or None in row.values() or not re.fullmatch('09[0-9]+', a) or len(a) != n
                    or not (right == 'ZCTA5_20' and not b or len(b) == m and b.isascii() and b.isdigit()
                            and (right == 'ZCTA5_20' or b.startswith('09')))
                    or not all(re.fullmatch('[0-9]{1,14}', v) for v in (land, water)) or (a, b) in pairs):
                raise ValueError(f'Invalid or duplicate ACS22 part on line {reader.line_num}')
            pairs[a, b] = (left, a, right, b or None, int(land), int(water))
    if not pairs:
        raise ValueError('Empty Connecticut relationship file')
    db.execute('''CREATE TEMP TABLE IF NOT EXISTS ct_parts(source_type VARCHAR, source_id VARCHAR,
        target_type VARCHAR, target_id VARCHAR, land_sqm BIGINT, water_sqm BIGINT,
        UNIQUE(source_type, source_id, target_type, target_id))''')
    db.executemany('INSERT INTO ct_parts VALUES (?, ?, ?, ?, ?, ?)', list(pairs.values()))
    return len(pairs)
