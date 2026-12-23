"""Load local, whole Codex projections and export replayable geography reference tables."""
from __future__ import annotations

import hashlib
from pathlib import Path

from .blocks import load_blocks, zcta_weights
from .history import ACS, CT_NOTE, county_history, load_ct, load_notes

# Geography vintage and release snapshot are deliberately distinct. A sample, a
# different release, or a table with numerically coerced IDs is not interchangeable.
FAMILIES = {
    'counties21': ('census-gazetteer-counties-2021', 'census-gazetteer-2021-counties', '2021-08-10', 3221),
    'counties22': ('census-gazetteer-counties-2022', 'census-gazetteer-2022-counties', '2022-08-24', 3222),
    'metro': ('census-cbsa-delineation', 'census-cbsa-delineation-2023', '2023-08-04', 1915),
    'tracts': ('census-tract-relationship', 'census-rel2020-tract20-tract10', '2022-01-25', 126450),
    'zctas': ('census-zcta-tract-relationship', 'census-rel2020-zcta520-tract20', '2021-12-09', 171480),
}


def digest(path: Path) -> str:
    with path.open('rb') as f:
        return hashlib.file_digest(f, 'sha256').hexdigest()


def _check_parts(db, table: str, left: str, right: str) -> None:
    if db.execute(f'''SELECT 1 FROM {table} GROUP BY {left},{right} HAVING count(*) <> 1 LIMIT 1''').fetchone():
        raise ValueError(f'Duplicate {table} intersection')
    for side in (left, right):
        total = side + '_land'
        digits = 5 if side == 'zcta' else 11
        if db.execute(f'''SELECT 1 FROM {table} WHERE part IS NULL OR part < 0 OR
            ({side} IS NULL AND ({total} IS NOT NULL OR ?)) OR
            ({side} IS NOT NULL AND (NOT regexp_full_match({side}, '[0-9]{{{digits}}}') OR
               {total} IS NULL OR {total} < 0)) LIMIT 1''', [side != 'zcta']).fetchone():
            raise ValueError(f'Invalid {side} id or area')
        if db.execute(f'''SELECT 1 FROM {table} WHERE {side} IS NOT NULL GROUP BY {side}
             HAVING min({total}) <> max({total}) OR sum(part) <> min({total}) LIMIT 1''').fetchone():
            raise ValueError(f'Incomplete or inconsistent {side} land partition')


def _load(db, path: Path, table: str) -> dict:
    slug, feed, snapshot, expected = FAMILIES[table]
    db.execute(f'CREATE TEMP TABLE {table} AS SELECT * FROM read_parquet(?, hive_partitioning=false)', [str(path)])
    size, ids, wrong = db.execute(f'''SELECT count(*), count(DISTINCT record_id),
        count(*) FILTER (WHERE NOT coalesce(source_feed=? AND schema_version=? AND
            snapshot_date::VARCHAR=? AND acl_tier='research', false)) FROM {table}''',
        [feed, slug + '/1.0.0', snapshot]).fetchone()
    if size != expected or ids != size or wrong:
        raise ValueError(f'Expected the full {slug} research projection ({snapshot}, {expected} unique rows)')
    for name, kind, *_ in db.execute(f'DESCRIBE {table}').fetchall():
        if name.startswith('area_land_') or name in ('aland_sqm', 'awater_sqm'):
            if kind not in ('BIGINT', 'INTEGER'):
                raise ValueError(f'Expected whole square meters for {name}')
        if name in ('county_name', 'cbsa_title', 'cbsa_type'):
            if db.execute(f"""SELECT 1 FROM {table} WHERE {name} IS NULL OR trim({name})=''
                    OR regexp_matches({name}, '^[[:space:]]*[-+=@]|[[:cntrl:]]') LIMIT 1""").fetchone():
                raise ValueError(f'Invalid reference label: {name}')
    if table in ('tracts', 'zctas'):
        if table == 'tracts':
            db.execute('''CREATE TEMP TABLE tparts AS SELECT tract_geoid_2010 AS tract10,
                tract_geoid AS tract20, area_land_part AS part,
                area_land_tract_2010 AS tract10_land, area_land_tract_2020 AS tract20_land FROM tracts''')
            _check_parts(db, 'tparts', 'tract10', 'tract20')
        else:
            db.execute('''CREATE TEMP TABLE zparts AS SELECT tract_geoid AS tract, zcta5 AS zcta,
                area_land_part AS part, area_land_tract AS tract_land, area_land_zcta5 AS zcta_land FROM zctas''')
            _check_parts(db, 'zparts', 'tract', 'zcta')
        db.execute(f'DROP TABLE {table}')
    else:
        valid = ("delineation_vintage='2023-07' AND regexp_full_match(cbsa_code,'[0-9]{5}') AND cbsa_title <> ''"
                 if table == 'metro' else "county_name <> '' AND regexp_full_match(ansi_code,'[0-9]{8}') "
                 "AND aland_sqm >= 0 AND awater_sqm >= 0")
        if db.execute(f'''SELECT 1 FROM {table} GROUP BY county_fips HAVING count(*) <> 1 OR
                NOT bool_and(coalesce(regexp_full_match(county_fips,'[0-9]{{5}}') AND {valid}, false))
                LIMIT 1''').fetchone():
            raise ValueError(f'Invalid or repeated county in {slug}')
    return {'source_feed': feed, 'snapshot': snapshot, 'rows': size}


def prepare(db, refs: Path | None = None, *, blocks=None, assignments=None, state=None,
            expected_blocks=None, notes=None, ct=()) -> dict:
    """Materialize only local files selected by the operator, never by a browser request."""
    inputs = {}

    def source(path):
        path = path.resolve(strict=True)
        if not path.is_file() or any(c in str(path) for c in '*?[]'):
            raise ValueError('Select a single local file without wildcard characters')
        if path in inputs:
            raise ValueError('Repeated reference input')
        inputs[path] = {'sha256': digest(path)}
        return path

    loaded = set()
    if refs is not None:
        for table, (slug, *_) in FAMILIES.items():
            path = refs / (slug + '.parquet')
            if path.exists():
                path = source(path)
                inputs[path].update(_load(db, path, table))
                loaded.add(table)
        if not loaded:
            raise ValueError('No supported full reference files in --refs')
    if ('counties21' in loaded) != ('counties22' in loaded):
        raise ValueError('County history requires both 2021 and 2022 Gazetteers')
    if 'counties21' in loaded:
        county_history(db)
        loaded.add('history')
    if notes:
        if 'history' not in loaded:
            raise ValueError('Attach change notes to a county history pack')
        inputs_path = source(notes)
        inputs[inputs_path].update(rows=load_notes(db, inputs_path), role='county_notes')
        loaded.add('notes')
    for path in ct:
        path = source(path)
        inputs[path].update(rows=load_ct(db, path), role='ct_parts', layout=path.name)
        loaded.add('ct_parts')
    block_info = None
    if any(arg is not None for arg in (blocks, assignments, state, expected_blocks)):
        if not (blocks and assignments and expected_blocks and 'zctas' in loaded):
            raise ValueError('Weights require --blocks, --assignments, --expected-blocks and the full ZCTA reference')
        bp, ap = source(blocks), source(assignments)
        inputs[bp]['role'], inputs[ap]['role'] = 'blocks', 'assignments'
        block_info = load_blocks(db, bp, ap, state, expected_blocks)
        loaded.add('demographics')
    if 'zctas' in loaded:
        zcta_weights(db, bool(block_info))
    # An operator can replace a file while DuckDB is reading it. Bind the receipt
    # only after all sources have been materialized, never to a lazy file scan.
    if any(digest(p) != rec['sha256'] for p, rec in inputs.items()):
        raise ValueError('Local reference changed during preparation')
    return {'available': sorted(loaded), 'inputs': list(inputs.values()), 'block_coverage': block_info}


def export_pack(db, reference: dict, out: Path) -> dict:
    available = reference['available']
    tables = {}
    if 'history' in available:
        tables['county-history-2021-2022'] = 'SELECT * FROM history ORDER BY county_fips'
    if 'notes' in available:
        tables['county-notes'] = 'SELECT * FROM notes ORDER BY ALL'
    if 'ct_parts' in available:
        tables['connecticut-acs22'] = 'SELECT * FROM ct_parts ORDER BY ALL'
    if 'metro' in available:
        tables['county-cbsa-2023-07'] = '''SELECT county_fips, cbsa_code, cbsa_title, cbsa_type,
            central_outlying_county FROM metro ORDER BY county_fips'''
    if 'tracts' in available:
        tables['tract-2010-2020'] = '''SELECT *, part / nullif(tract10_land,0) AS share_of_2010,
            part / nullif(tract20_land,0) AS share_of_2020 FROM tparts ORDER BY 1,2'''
    if 'zctas' in available:
        shares = [f'{mass} / nullif({key}_{basis},0) AS share_of_{key}_{basis}'
                  for basis, mass in [('land', 'part'), ('population', 'population'), ('housing', 'housing')]
                  for key in ('tract', 'zcta')]
        tables['tract-zcta-2020'] = f"SELECT *, {', '.join(shares)} FROM zweights ORDER BY 1,2"
    if not tables:
        raise ValueError('Supply a local reference before building a pack')
    files = {}
    for name, sql in tables.items():
        path = out / (name + '.csv')
        rows = db.execute(f'COPY ({sql}) TO ? (FORMAT CSV, HEADER)', [str(path)]).fetchone()[0]
        files[path.name] = {'rows': rows, 'sha256': digest(path)}
    return {'format': 'axiom-local-geography/1', **reference, 'files': files,
            'source': 'U.S. Census Bureau; see input snapshots. Independent analysis, not agency endorsement.',
            'notes': ['Compare codes as text with the stated product and geography vintage. '
                      'Same fields do not establish identical boundaries. Reported events are separate from observations.',
                      CT_NOTE, ACS, 'CT relationship types end in _20 or _22 (2020 or 2022).',
                      'part and land are square meters. Shares divide each part by its named whole. '
                      'A blank share means incomplete coverage, absent geography or zero denominator. '
                      'Null ZCTA parts stay in tract totals. ZCTAs are not ZIP codes.',
                      'No inferred population from area, no transfers of rates, medians or ranks.']}
