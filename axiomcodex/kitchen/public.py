"""Read only approved full releases already staged by the public cache verifier."""
from __future__ import annotations

from .model import Dataset, Source, local_file, quote
from ..answer_packs.inputs import prepare


CDC = 'cdc-places-tracts--research-2025'
WAC = 'lehd-workplace-jobs--research-us-ca'
FAF = 'faf5-freight-flows--research-2018-2024'
PERMITS = 'permit-signals--research-open-terms'
POI = 'poi-intelligence--research-us-'
CDC_CREDIT = ('Source: CDC. This material and links do not imply endorsement by CDC, ATSDR, HHS or the '
              'U.S. Government. Preserve substantive meaning and uncertainty; use no agency marks. '
              'Original material free at https://data.cdc.gov/500-Cities-Places/PLACES-Census-Tract-Data-GIS-Friendly-Format-2025-/yjkw-uj5s '
              'Policy: https://www.cdc.gov/other/agencymaterials.html')
WAC_CREDIT = ('U.S. Census Bureau LEHD Origin-Destination Employment Statistics, LODES8 WAC S000 JT00 '
              'California 2023, release format 8.4, vintage 20251202_1657.')


def citation(item):
    key = item['catalog_id']
    credit = {CDC: CDC_CREDIT, WAC: WAC_CREDIT,
              FAF: 'USDOT BTS, FHWA and Oak Ridge National Laboratory. FAF5.7.1. DOI:10.21949/1529116.',
              PERMITS: 'Seattle Open Data (public domain), Los Angeles Department of Building and Safety (CC BY 4.0).'
              }.get(key, 'Overture Maps Foundation, Places. See included attribution and license notices.')
    return (f"{credit} Axiom Codex projection. {item['license']}. "
            f"https://huggingface.co/datasets/{item['repo_id']}/tree/{item['hf_revision']}")


def release_view(item):
    return 'release_' + item['catalog_id'].replace('-','_')


def add_public(db, catalog, cache, items, *, fetch=False):
    missing = []
    for key, item in items.items():
        if key not in (CDC, WAC, FAF, PERMITS) and not key.startswith(POI):
            continue
        if not cache or (not fetch and not (cache / item['hf_revision']).is_dir()):
            missing.append(key)
            continue
        paths = [local_file(cache / p) for p in prepare(item, cache, fetch=fetch)]
        notices = [local_file(cache / item['hf_revision'] / entry['path'])
                   for entry in item['data_files'] if entry['path'].startswith('LICENSES/')]
        source = Source(key, paths, citation(item),
                        {k: item[k] for k in ('snapshot_id','hf_revision','repo_id','coverage','rows','license')}, notices)
        if source.hashes != [e['sha256'] for prefix in ('data/', 'LICENSES/') for e in item['data_files']
                             if e['path'].startswith(prefix)]:
            raise ValueError('Release changed during staging')
        files = ','.join(quote(str(p)) for p in paths)
        view = release_view(item)
        db.execute(f'CREATE TEMP VIEW {view} AS FROM read_parquet([{files}], hive_partitioning=false)')
        if db.execute(f'SELECT count(*) FROM {view}').fetchall() != [(item['rows'],)]:
            raise ValueError(f'Incomplete release: {key}')

        def add(name, label, vintage, keys, geo, period, fields, note, sql, companions=None, always=()):
            db.execute(f'CREATE TEMP VIEW {name} AS {sql}')
            catalog[name] = Dataset(name, label, name, vintage, keys, geo, period, fields,
                                    note, [source], companions or {}, always)

        if key == CDC:
            measures = {'access2_crudeprev':'Lack of health insurance, adults 18–64 (%, 2023)',
                        'diabetes_crudeprev':'Diagnosed diabetes, adults (%, 2023)',
                        'obesity_crudeprev':'Obesity, adults (%, 2023)'}
            add('places', 'PLACES · tract health', '2023', ['tract_geoid'], 'county_fips', 'release_year',
                measures | {'total_population':'2020 Census population','population_18_plus':'2020 population aged 18+'},
                '2025 release year, not survey year. Model-based prevalence includes 95% intervals; do not sum.',
                f'SELECT * FROM {view}', {k: [k.replace('crudeprev','crude95ci')] for k in measures},
                ('state','county_name','geography_vintage'))
            add('county_population', 'County context · PLACES tracts', '2023', ['county_fips'], 'county_fips',
                'release_year', {'tracts':'Represented tracts','total_population':'2020 population in represented tracts',
                                 'population_18_plus':'2020 adults in represented tracts'},
                '2025 release. Sums over represented tracts, not official county totals. No extrapolation for missing tracts.',
                f'''SELECT county_fips, state, county_name, release_year, count(*) AS tracts,
                    sum(total_population)::BIGINT AS total_population, sum(population_18_plus)::BIGINT AS population_18_plus
                    FROM {view} GROUP BY ALL''', always=('state','county_name'))
        elif key == WAC:
            fields = {'total_jobs':'Jobs at workplaces','jobs_earn_low':'Jobs earning $1,250/month or less',
                      'jobs_earn_mid':'Jobs earning $1,251–$3,333/month','jobs_earn_high':'Jobs earning over $3,333/month',
                      'jobs_naics_manufacturing':'Manufacturing jobs','jobs_naics_retail_trade':'Retail jobs'}
            note = 'California workplaces only. Jobs are not workers or resident employment. Disclosure protection applies.'
            add('workplace', 'Workplace jobs · California blocks', 'LODES8 2020 blocks', ['w_geocode','year'],
                'county_fips', 'year', fields, note, f'SELECT *, left(w_geocode,5) AS county_fips FROM {view}')
            totals = ', '.join(f'sum({k})::BIGINT AS {k}' for k in fields)
            add('county_jobs', 'Employment profiles · California counties', 'LODES8 2020 blocks', ['county_fips','year'],
                'county_fips', 'year', fields, note,
                f'SELECT left(w_geocode,5) AS county_fips, year, {totals} FROM {view} GROUP BY 1,2')
        elif key == FAF:
            add('freight', 'Freight · state corridors', 'FAF5.7.1 state endpoints',
                ['origin_state_fips','destination_state_fips','year'], 'origin_state_fips','year',
                {'tons_thousands':'Thousands of short tons', 'value_million_2017_usd':'Millions of constant 2017 USD',
                 'ton_miles_millions':'Millions of ton-miles'},
                'Filter by origin. Domestic legs, all trade types including within-state. 2024 is preliminary.',
                f'''SELECT origin_state_fips, destination_state_fips, year, estimate_status,
                    fsum(tons_thousands ORDER BY record_id) AS tons_thousands,
                    fsum(value_million_2017_usd ORDER BY record_id) AS value_million_2017_usd,
                    fsum(ton_miles_millions ORDER BY record_id) AS ton_miles_millions
                    FROM {view} GROUP BY ALL''', always=('estimate_status',))
        elif key == PERMITS:
            add('permits','Building permits · issued records','municipal jurisdiction', ['record_id'],
                'jurisdiction_slug','issue_year', {'issued_at':'Reported issue date','unit_count':'Reported units',
                    'estimated_cost_usd':'Estimated project cost (USD)', 'h3_index':'Resolution 8 cell'},
                'Only dated issues; missing, invalid and 1900 placeholder dates excluded. LA ends May 2023. Not completions.',
                f'''SELECT *, year(try_cast(issued_at AS DATE)) AS issue_year FROM {view}
                    WHERE year(try_cast(issued_at AS DATE)) > 1900''')
        else:
            state = key.removeprefix(POI)
            if not (state.isascii() and state.isalpha() and len(state) == 2):
                raise ValueError('Unexpected state release id')
            add('poi_' + state, 'Places · ' + item['coverage'], 'Overture release state partition',
                ['record_id'], 'state_code', 'observation_year',
                {'primary_type':'Primary place category','h3_index':'Resolution 8 cell','confidence':'Source confidence'},
                'Observation year is the snapshot clock, not an opening date or proof of current activity.',
                f"SELECT *, '{state.upper()}' AS state_code, year(observed_at::TIMESTAMP) AS observation_year FROM {view}")
    return missing
