"""Exercise the installed wheel with small, independently hashed Parquet inputs."""
from copy import deepcopy
import hashlib
import io
import json
from pathlib import Path
import re

import duckdb
import pytest

import axiomcodex as axc
from axiomcodex.answer_packs import inputs


@pytest.fixture
def stage(tmp_path, monkeypatch):
    catalog = deepcopy(axc._catalog())
    monkeypatch.setattr(axc, '_catalog', lambda: catalog)

    def write(family, rows, state=None):
        r = axc._resolve(family,state,None)
        fields = axc._fields(r)
        types = {'string':'VARCHAR', 'double':'DOUBLE', 'int64':'BIGINT', 'bool':'BOOLEAN'}
        dest = tmp_path / r['hf_revision'] / r['data_files'][0]['path']
        dest.parent.mkdir(parents=True, exist_ok=True)
        with duckdb.connect() as db:
            cols = ','.join(f'"{f["name"]}" {types[f["type"]]}' for f in fields)
            db.execute(f'CREATE TABLE src ({cols})')
            db.executemany('INSERT INTO src VALUES (' + ','.join('?' for _ in fields) + ')',
                [[row.get(f['name']) for f in fields] for row in rows])
            db.execute('COPY src TO ? (FORMAT PARQUET)',[str(dest)])
        r['rows'] = len(rows)
        for entry in r['data_files']:
            path = tmp_path / r['hf_revision'] / entry['path']
            if path != dest:
                path.parent.mkdir(exist_ok=True)
                path.write_text('Source notice')
            entry['sha256'] = hashlib.sha256(path.read_bytes()).hexdigest()
        return r, dest
    return write


def test_discovery_never_guesses_partition_or_permits_samples(tmp_path):
    assert all(x['kind']=='release' for x in axc.discover())
    samples = [x for x in axc.discover(include_samples=True) if x['kind']=='sample']
    for row in samples:
        assert axc.describe(row['catalog_id'])['kind'] == 'sample'
        with pytest.raises(axc.CatalogError,match='Samples'):
            axc.load(row['catalog_id'],cache=tmp_path,fetch=True)
    for name in ('poi-intelligence','../../other','unknown','permit-signals-commercial'):
        with pytest.raises(axc.CatalogError):
            axc.describe(name)
    for record in axc.discover(include_samples=True):
        assert all(c['definition'] for c in axc.describe(record['catalog_id'])['columns'])
    info = axc.describe('poi-intelligence',state='wa')
    assert info['coverage']=='Washington' and info['hf_revision'] in info['source']['url']
    info['files'].clear()
    assert axc.describe(info['catalog_id'])['files']
    with pytest.raises(axc.CatalogError,match='Revision'):
        axc.load('permit-signals',revision='main',cache=tmp_path)
    with pytest.raises(axc.CatalogError):
        axc.load(info['catalog_id'],state='CA',cache=tmp_path)


def test_offline_fetch_and_read_integrity(tmp_path,stage,monkeypatch):
    r,path = stage('permit-signals',[dict(record_id='a',jurisdiction_slug='seattle-wa',issued_at='2022-01-01')])
    content = path.read_bytes()
    path.unlink()
    urls=[]
    def get(url,timeout):
        urls.append(url)
        return io.BytesIO(content)
    monkeypatch.setattr(inputs.urllib.request,'urlopen',get)
    with pytest.raises(FileNotFoundError):
        axc.load('permit-signals',cache=tmp_path)
    with pytest.raises(ValueError):
        axc.load('permit-signals',cache=tmp_path,fetch='false')
    assert not urls
    with axc.load('permit-signals',cache=tmp_path,fetch=True) as loaded:
        assert len(urls)==1 and f"/resolve/{r['hf_revision']}/" in urls[0]
        assert loaded.relation.project('record_id').fetchall()==[('a',)]
        with pytest.raises(duckdb.Error):
            loaded.relation.query('release', "SELECT * FROM read_csv('/outside-the-cache.csv')").fetchall()
        path.write_bytes(b'untrusted')
        with pytest.raises(ValueError):
            loaded.query(['issued_at'])
    with pytest.raises(ValueError,match='SHA-256'):
        axc.load('permit-signals',cache=tmp_path,fetch=True)
    assert len(urls)==1


def test_disallow_symlinked_entries_and_missing_notices(tmp_path,stage):
    r,path = stage('poi-intelligence',[dict(record_id='a',observed_at='2026-01-01')],'WA')
    target = tmp_path/'other.parquet'
    path.rename(target)
    path.symlink_to(target)
    with pytest.raises(ValueError,match='Cache entry'):
        axc.load(r['catalog_id'],cache=tmp_path)
    path.unlink()
    target.rename(path)
    (tmp_path/r['hf_revision']/r['data_files'][1]['path']).unlink()
    with pytest.raises(FileNotFoundError):
        axc.load(r['catalog_id'],cache=tmp_path)


def test_diagnostic_scopes_city_and_counts_before_join(tmp_path,stage):
    a,b,c = '882aa858dbfffff','882aa858dcfffff','882aa858ddfffff'
    stage('permit-signals',[{'h3_index':v,'jurisdiction_slug':'seattle-wa'} for v in (a,a,b,None)] +
          [{'h3_index':a,'jurisdiction_slug':'los-angeles-ca'}])
    stage('poi-intelligence',[{'h3_index':v,'observed_at':'2026-01-01','status':'open'} for v in (a,a,a,c,'bad')],'WA')
    stage('poi-intelligence',[{'h3_index':a,'observed_at':'2026-01-01'}],'OR')
    with (axc.load('permit-signals',cache=tmp_path) as permits,
          axc.load('poi-intelligence',state='WA',cache=tmp_path) as places,
          axc.load('poi-intelligence',state='OR',cache=tmp_path) as oregon):
        report = axc.check_join(permits,places,on='h3_index')
        assert report.allowed and report.city=='seattle-wa'
        assert report.metrics=={'matched_keys':1,'many_to_many_keys':1,'raw_inner_join_pairs':6,
            'a_missing_issued_at':4,'b_missing_status':0,'a_rows':4,'b_rows':5,
            'a_missing_or_invalid':1,'b_missing_or_invalid':1,'a_repeated_keys':1,'b_repeated_keys':1,
            'a_unmatched_rows':1,'b_unmatched_rows':1}
        assert axc.check_join(places,permits).metrics['b_rows']==4
        assert not axc.check_join(permits,oregon).allowed
        assert not axc.check_join(permits,places,on='record_id').allowed


def test_query_keeps_uncertainty_and_blocks_centroid_join(tmp_path,stage):
    stage('cdc-places-tracts',[dict(tract_geoid='01001020100',county_fips='01001',release_year=2025,
        geography_vintage=2023,diabetes_crudeprev=12.5,diabetes_crude95ci='(10,15)')])
    stage('permit-signals',[dict(record_id='a')])
    with axc.load('cdc-places-tracts',cache=tmp_path) as health, axc.load('permit-signals',cache=tmp_path) as permits:
        assert 'centroid' in axc.check_join(health,permits).warnings[0]
        result = health.query(['diabetes_crudeprev'],view='places',geography='01001')
        assert result['columns'][-1]=='diabetes_crude95ci' and result['rows'][0][-2:]==[12.5,'(10,15)']
        assert result['source']['snapshot'] and result['geography_vintage']=='2023'
        for bad in ({'geography':'1001'},{'end':2022},{'limit':101},{'limit':0}):
            with pytest.raises(axc.CatalogError):
                health.query(['diabetes_crudeprev'],view='places',**bad)
        with pytest.raises(axc.CatalogError):
            health.query(['total_population; SELECT 1'],view='places')


def test_conversion_and_reference_mismatch(tmp_path):
    result = axc.convert('tract-county','tract_geoid,geography_vintage\n01001020100,2020\n01001020100,2022')
    assert result['preview'][1][3]=='01001' and result['quality']['invalid_rows']==1
    with pytest.raises(axc.CatalogError):
        axc.convert('tract-zcta','tract_geoid,geography_vintage\n01001020100,2020')
    (tmp_path/'census-tract-relationship.parquet').write_bytes(b'bad')
    manifest=tmp_path/'manifest.json'
    manifest.write_text('{"format":"axiom-local-geography/1","inputs":[{"sha256":"wrong"}]}')
    with pytest.raises(axc.CatalogError, match='inventory'):
        axc.Converter(refs=tmp_path,manifest=manifest)


SVI = [dict(record_id='a',county_fips='01001',state_fips='01',county_name='Autauga',rpl_themes_overall=0.5),
       dict(record_id='b',county_fips='01003',state_fips='01',county_name='Baldwin',rpl_themes_overall=0.25)]


def test_every_listed_id_resolves_to_itself():
    rows = axc.discover()
    ids = [r['catalog_id'] for r in rows]
    assert len(ids)==len(set(ids)) and {'cdc-svi-counties-2022','permit-signals--research-open-terms'} <= set(ids)
    assert 'cdc-places-counties-2025' in {r['catalog_id'] for r in axc.discover('diabetes county')}
    assert all(axc.describe(name)['catalog_id']==name for name in ids)
    with pytest.raises(axc.CatalogError,match='exact catalog_id'):
        axc.describe('cdc-svi')


def test_series_load_filter_and_refusals(tmp_path,stage):
    r,path = stage('cdc-svi-counties-2022',SVI)
    with axc.load('cdc-svi-counties-2022',cache=tmp_path) as svi:
        view, = svi.views()
        assert view['geography']=='county_fips' and view['geographies']==['01001','01003'] and view['years']==[]
        result = svi.query(['county_name','rpl_themes_overall'],geography='01003')
        assert result['columns']==['county_fips','state_fips','county_name','rpl_themes_overall']
        assert result['rows']==[['01003','01','Baldwin',0.25]]
        assert r['hf_revision'] in result['source']['attribution'] and 'CDC' in result['source']['attribution']
        assert svi.relation.count('*').fetchall()==[(2,)]
        for bad in (dict(geography='1003'),dict(geography="01003' OR 1=1"),dict(start=2022),dict(end=2022)):
            with pytest.raises(axc.CatalogError):
                svi.query(['county_name'],**bad)
        for names in ([],['nope'],['county_name; SELECT 1'],['county_name','county_name'],[['county_name']],'county_name'):
            with pytest.raises(axc.CatalogError):
                svi.query(names)
        path.write_bytes(b'changed')
        with pytest.raises(ValueError):
            svi.query(['county_name'])
    with pytest.raises(ValueError,match='SHA-256'):
        axc.load('cdc-svi-counties-2022',cache=tmp_path,fetch=True)


def test_series_relation_works_before_any_query(tmp_path,stage):
    # DuckDB 2 refuses this if load() leaves a result unread. A query() first would hide it.
    stage('cdc-svi-counties-2022',SVI)
    with axc.load('cdc-svi-counties-2022',cache=tmp_path) as svi:
        assert svi.relation.count('*').fetchall()==[(2,)]


def test_county_join_names_what_is_lost_and_why():
    report = axc.check_county_join('cdc-svi-counties-2020','cdc-svi-counties-2022')
    assert (report.matched,report.left_only,report.right_only,report.lossless)==(3135,8,9,False)
    assert [(r['reason'],r['left_only'],r['right_only']) for r in report.reasons]==[('ct-planning-regions',8,9)]
    assert report.reasons[0]['fix'] and report.reasons[0]['reference'].startswith('https://www2.census.gov/')
    assert {(c['side'],c['county_fips'][:2]) for c in report.lost}=={('left','09'),('right','09')} and len(report.lost)==17
    back = axc.check_county_join('cdc-svi-counties-2022','cdc-svi-counties-2020')
    assert (back.left_only,back.right_only)==(9,8)
    same = axc.check_county_join('cdc-svi-counties-2022','cdc-svi-counties-2022')
    assert same.lossless and not same.lost and not same.reasons


def test_county_join_warns_about_formats_and_repeated_rows():
    report = axc.check_county_join('census-sahie-county','cdc-svi-counties-2022')
    assert report.matched==0 and [r['reason'] for r in report.reasons]==['format'] and not report.lost
    assert 'state_fips || county_fips' in report.reasons[0]['fix']
    assert any(w.startswith('left:') and 'multiplies rows' in w for w in report.warnings)
    assert not any(w.startswith('right:') for w in report.warnings)


def test_county_join_accepts_own_codes_but_never_guesses():
    report = axc.check_county_join(['01001','09001','02261','01001'],'cdc-svi-counties-2022')
    assert (report.matched,report.left_only)==(1,2) and report.sources[0]['county_codes_supplied']==3
    assert {c['county_fips']:c['reason'] for c in report.lost if c['side']=='left'}=={
        '09001':'ct-planning-regions','02261':'ak-valdez-cordova'}
    assert 'Repeated codes' in report.warnings[0]
    for bad in ([],[1001],['1001'],['01001 '],['0100١'],None,7,[None]):
        with pytest.raises(axc.CatalogError):
            axc.check_county_join(bad,'cdc-svi-counties-2022')
    for dataset in ('usgs-earthquakes-2025','unknown'):
        with pytest.raises(axc.CatalogError):
            axc.check_county_join(dataset,'cdc-svi-counties-2022')


def test_catalog_is_complete_and_fits_the_mcp_limit():
    from axiomcodex.tables import Table
    for row in axc._catalog()['releases']:
        fields = axc._fields(row)
        assert fields and all(f['definition'] and f['type'] in ('string','int64','double','bool') for f in fields)
        assert set(row['key_columns'].values()) <= {f['name'] for f in fields} and row['license_urls']
        if 'attribution' in row:
            view = Table('t',row['name'],fields,{},[]).describe(None) | {'geographies':['000000000000']*100}
            assert len(json.dumps({'source':axc._source(row),'views':[view]}))<30000, row['catalog_id']
        widest = sorted((len(json.dumps(f)) for f in fields),reverse=True)[:25]
        assert len(json.dumps(axc.describe(row['catalog_id']) | {'columns':[]}))+sum(widest)<30000, row['catalog_id']


def test_default_cache_is_outside_the_working_directory(tmp_path,monkeypatch):
    monkeypatch.setenv('AXIOMCODEX_CACHE',str(tmp_path/'mine'))
    assert axc.default_cache()==tmp_path/'mine'
    monkeypatch.delenv('AXIOMCODEX_CACHE')
    monkeypatch.setenv('LOCALAPPDATA' if axc.os.name=='nt' else 'XDG_CACHE_HOME',str(tmp_path))
    assert axc.default_cache()==tmp_path/'axiomcodex'


def test_readme_examples_run(tmp_path,stage,monkeypatch):
    stage('cdc-svi-counties-2022',SVI)
    monkeypatch.setenv('AXIOMCODEX_CACHE',str(tmp_path))
    monkeypatch.setattr(inputs.urllib.request,'urlopen',lambda *_,**__: pytest.fail('README example downloaded a file'))
    text = (Path(__file__).parents[1]/'README.md').read_text(encoding='utf-8')
    blocks = re.findall(r'```python\n(.*?)```',text,re.S)
    assert len(blocks)==4
    scope = {'axc':axc}
    for block in blocks:
        exec(block,scope)
    assert scope['svi']._source.paths
    assert f"**{len(axc.discover())} public datasets**" in text
