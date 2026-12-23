"""Roll up approved local block projections. Block identifiers never leave the build."""
from __future__ import annotations

import csv
from pathlib import Path
import re


def _stage(db, path: Path, table: str, fields: str, delimiter: str) -> None:
    # Use the real header as a string-only schema. Never sniff away a leading zero,
    # a row of data or an explicit, blank ZCTA. Only the selected fields are retained.
    with path.open('r', encoding='utf-8-sig', newline='') as f:
        header = next(csv.reader(f, delimiter=delimiter, strict=True), [])
    if len(set(h.lower() for h in header)) != len(header) or not set(fields.split(',')) <= set(header):
        raise ValueError(f'Expected unique {table} columns including {fields}')
    schema = dict.fromkeys(header, 'VARCHAR')
    db.execute(f'''CREATE TEMP TABLE {table} AS SELECT {fields} FROM read_csv(?,
        columns=?, header=true, delim=?, auto_detect=false, strict_mode=true, hive_partitioning=false)''',
        [str(path), schema, delimiter])


def load_blocks(db, blocks: Path, assignments: Path, state: str | None, expected: int) -> dict:
    if state is not None and not re.fullmatch('[0-9]{2}', state):
        raise ValueError('State must be a two-digit FIPS code')
    if expected <= 0:
        raise ValueError('Supply the independent block inventory size for the requested scope')
    _stage(db, blocks, 'counts20', 'GEOID20,POP20,HOUSING20,ALAND20', ',')
    _stage(db, assignments, 'assigned20',
           'GEOID_TABBLOCK_20,GEOID_ZCTA5_20,AREALAND_TABBLOCK_20,AREALAND_PART', '|')
    # Check counts against an independent inventory AND compare the two universes.
    # Land closure alone cannot detect a missing zero-area block.
    size, distinct, invalid = db.execute('''
        SELECT count(*), count(DISTINCT GEOID20), count(*) FILTER (WHERE NOT coalesce(
            regexp_full_match(GEOID20, '[0-9]{15}') AND starts_with(GEOID20, ?)
            AND regexp_full_match(POP20, '[0-9]{1,9}') AND regexp_full_match(HOUSING20, '[0-9]{1,9}')
            AND regexp_full_match(ALAND20, '[0-9]{1,14}'), false)) FROM counts20
    ''', [state or '']).fetchone()
    if invalid or size != expected or size != distinct:
        raise ValueError('Invalid, duplicate or incomplete block counts for this scope')
    if db.execute('''SELECT 1 FROM assigned20 WHERE NOT coalesce(
            regexp_full_match(GEOID_TABBLOCK_20, '[0-9]{15}') AND
            (GEOID_ZCTA5_20 IS NULL OR regexp_full_match(GEOID_ZCTA5_20, '[0-9]{5}')) AND
            regexp_full_match(AREALAND_TABBLOCK_20, '[0-9]{1,14}') AND
            regexp_full_match(AREALAND_PART, '[0-9]{1,14}'), false) LIMIT 1''').fetchone():
        raise ValueError('Invalid block assignment or area')
    db.execute('''CREATE TEMP TABLE scope20 AS SELECT GEOID_TABBLOCK_20 AS id,
          GEOID_ZCTA5_20 AS zcta, AREALAND_TABBLOCK_20::BIGINT AS land, AREALAND_PART::BIGINT AS part
        FROM assigned20 WHERE starts_with(GEOID_TABBLOCK_20, ?)''', [state or ''])
    db.execute('DROP TABLE assigned20')
    joined, invalid = db.execute('''
        SELECT count(*), count(*) FILTER (WHERE id IS NULL OR GEOID20 IS NULL
                OR land <> part OR land <> ALAND20::BIGINT)
        FROM scope20 FULL JOIN counts20 ON id = GEOID20
    ''').fetchone()
    if invalid or joined != expected:
        raise ValueError('Block sets or land areas disagree; require exactly one assignment per block')
    db.execute('''CREATE TEMP TABLE demographics AS SELECT left(id,11) AS tract, zcta,
            sum(POP20::BIGINT)::BIGINT AS population, sum(HOUSING20::BIGINT)::BIGINT AS housing,
            sum(land)::BIGINT AS land
        FROM scope20 JOIN counts20 ON id = GEOID20 GROUP BY 1,2''')
    db.execute('DROP TABLE scope20; DROP TABLE counts20')
    if db.execute('''WITH required AS (SELECT * FROM zparts WHERE starts_with(tract, ?))
        SELECT 1 FROM demographics d FULL JOIN required r
          ON d.tract = r.tract AND d.zcta IS NOT DISTINCT FROM r.zcta
        WHERE d.tract IS NULL OR r.tract IS NULL OR d.land <> r.part LIMIT 1''', [state or '']).fetchone():
        raise ValueError('Block parts do not reconcile to the 2020 tract–ZCTA reference')
    return {'scope': state or 'national', 'blocks': size,
            'caution': '2020 Census population is disclosure protected and includes noise. '
                       'Housing units are not households. No block-level results are exported.'}


def zcta_weights(db, with_counts: bool) -> None:
    # Window over ALL national parts, not just the user's or state's rows. In the
    # reverse direction a cross-state ZCTA can be missing some of its denominator.
    join = ('LEFT JOIN demographics d ON z.tract=d.tract AND z.zcta IS NOT DISTINCT FROM d.zcta'
            if with_counts else '')
    counts = 'd.population, d.housing' if with_counts else 'NULL::BIGINT AS population, NULL::BIGINT AS housing'
    db.execute(f'''CREATE TEMP TABLE zweights AS WITH parts AS (
            SELECT z.*, {counts} FROM zparts z {join})
        SELECT *,
            IF(count(population) OVER t = count(*) OVER t, sum(population) OVER t, NULL)::BIGINT AS tract_population,
            IF(count(housing) OVER t = count(*) OVER t, sum(housing) OVER t, NULL)::BIGINT AS tract_housing,
            IF(zcta IS NOT NULL AND count(population) OVER z = count(*) OVER z,
                sum(population) OVER z, NULL)::BIGINT AS zcta_population,
            IF(zcta IS NOT NULL AND count(housing) OVER z = count(*) OVER z,
                sum(housing) OVER z, NULL)::BIGINT AS zcta_housing
        FROM parts WINDOW t AS (PARTITION BY tract), z AS (PARTITION BY zcta)''')
