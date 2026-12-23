"""The public, pinned Axiom Codex catalog. No network access on import or by default."""
from __future__ import annotations

from copy import deepcopy
from functools import cache as memoize
import json
import os
from pathlib import Path

import duckdb

from .kitchen.public import add_public, citation, release_view
from .tables import add_table, series_citation


class CatalogError(ValueError):
    """An unsupported request, with an explanation safe to return to a caller."""


@memoize
def _catalog():
    return json.loads(Path(__file__).with_name('catalog.json').read_text(encoding='utf-8'))


def default_cache() -> Path:
    """Where verified files are kept: AXIOMCODEX_CACHE, else the user's cache directory."""
    if chosen := os.environ.get('AXIOMCODEX_CACHE'):
        return Path(chosen)
    base = os.environ.get('LOCALAPPDATA') if os.name == 'nt' else os.environ.get('XDG_CACHE_HOME')
    return (Path(base) if base else Path.home()/'.cache') / 'axiomcodex'


def _brief(row):
    return {k: row[k] for k in ('catalog_id','family','kind','name','coverage','rows','hf_revision','join_keys')}


def discover(query: str = '', *, include_samples: bool = False) -> list[dict]:
    """Search names, coverage, join keys and column names in the installed release snapshot."""
    if type(query) is not str or len(query) > 120 or type(include_samples) is not bool:
        raise CatalogError('Use a search phrase up to 120 characters and a Boolean sample option.')
    words = query.casefold().split()
    results = []
    for row in _catalog()['releases']:
        if row['kind'] == 'sample' and not include_samples:
            continue
        text = ' '.join([row['catalog_id'], row['name'], row['coverage'], *row['join_keys'],
                         *(f['name'] for f in _fields(row))]).casefold()
        if all(word in text for word in words):
            results.append(deepcopy(_brief(row)))
    return results


def _resolve(dataset, state, revision):
    if type(dataset) is not str or not dataset or len(dataset) > 128:
        raise CatalogError('Choose a family or exact catalog_id from discover.')
    if state is not None and (type(state) is not str or len(state) != 2 or not state.isascii() or not state.isalpha()):
        raise CatalogError('Use a two-letter state code for a single-state release.')
    candidates = [r for r in _catalog()['releases'] if
                  (dataset == r['catalog_id'] or (dataset == r['family'] and r['kind'] == 'release'))
                  and (state is None or r['states'] == [state.upper()])]
    if len(candidates) != 1:
        raise CatalogError('No unique public release. Specify an exact catalog_id or select a single-state partition.')
    row = candidates[0]
    if revision is not None and (type(revision) is not str or revision != row['hf_revision']):
        raise CatalogError('Revision does not match the installed pin. Check describe before continuing.')
    return row


def _fields(row):
    return _catalog()['columns'][row['columns']]


def _is_series(row):
    return 'attribution' in row


def _source(row):
    return {'catalog_id':row['catalog_id'], 'revision':row['hf_revision'], 'snapshot':row['snapshot_id'],
            'url':f"https://huggingface.co/datasets/{row['repo_id']}/tree/{row['hf_revision']}",
            'license':row['license'], 'coverage':row['coverage'], 'source_feeds':list(row['source_feeds']),
            'attribution':(series_citation(row) if _is_series(row) else citation(row) if row['kind']=='release'
                           else row['name'] + ' (sample only)')}


def describe(dataset: str, *, state: str | None = None, revision: str | None = None) -> dict:
    """Describe the exact published field set, whether or not its files are cached."""
    row = _resolve(dataset,state,revision)
    return deepcopy({**_brief(row), 'source':_source(row), 'columns':_fields(row),
                     'column_digest':row['columns_sha256'], 'files':row['data_files'],
                     'key_columns':row['key_columns'], 'license_urls':row['license_urls']})


def _connection(files):
    db = duckdb.connect(config={'threads':2, 'memory_limit':'1GB', 'max_temp_directory_size':'0B',
                                  'autoload_known_extensions':False, 'autoinstall_known_extensions':False})
    if files:
        db.execute('SET allowed_paths = ?', [[str(p) for p in files]])
    db.execute('SET enable_external_access=false')
    db.execute('SET lock_configuration=true')
    return db


class Release:
    """One verified snapshot. Use as a context manager to release the DuckDB connection."""

    def __init__(self, db, row, views):
        self._db = db
        self._row = row
        self._views = views
        self._source = next(iter(views.values())).sources[0]

    @property
    def source(self):
        return _source(self._row)

    @property
    def relation(self) -> duckdb.DuckDBPyRelation:
        """Every published row and column as a lazy DuckDB relation."""
        self._source.verify()
        return self._db.view(release_view(self._row))

    def views(self) -> list[dict]:
        """Selectable columns or measures, with the geographies and years this release holds."""
        self._source.verify()
        return [view.describe(self._db) for view in self._views.values()]

    def query(self, indicators: list[str], *, view: str | None = None, geography: str = '',
              start: int | None = None, end: int | None = None, limit: int = 10) -> dict:
        """Generate and run a bounded SELECT on a named, validated view."""
        if type(limit) is not int or not 1 <= limit <= 100:
            raise CatalogError('Limit must be between 1 and 100.')
        if view is None and len(self._views) == 1:
            view = next(iter(self._views))
        if type(view) is not str or view not in self._views:
            raise CatalogError('Choose a view for this release from views.')
        spec = self._views[view]
        self._source.verify()
        info = spec.describe(self._db)
        years = info['years']
        args = {'dataset':view,'geography':geography,'indicators':indicators,'format':'parquet',
                'start':min(years) if start is None and years else start,
                'end':max(years) if end is None and years else end}
        try:
            sql = spec.query(args,info)
        except ValueError as exc:
            raise CatalogError(str(exc)) from exc
        sql += f' LIMIT {limit}'
        result = self._db.execute(sql)
        rows = result.fetchall()
        self._source.verify()
        return {'source':self.source, 'query':sql, 'selection':args, 'limit':limit,
                'columns':[c[0] for c in result.description], 'rows':[list(r) for r in rows],
                'geography_vintage':spec.vintage, 'note':spec.note, 'view':view}

    def close(self):
        self._db.close()

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()


def load(dataset: str, *, state: str | None = None, revision: str | None = None,
         cache: str | Path | None = None, fetch: bool = False) -> Release:
    """Open one full release. Only fetch=True may download missing files from their pinned Hub URL."""
    if type(fetch) is not bool:
        raise CatalogError('fetch must be a Boolean.')
    row = _resolve(dataset,state,revision)
    if row['kind'] != 'release':
        raise CatalogError('Samples are descriptive only. Select a full public release.')
    root = Path(default_cache() if cache is None else cache).resolve()
    if any(ch in str(root) for ch in '*?[]'):
        raise CatalogError('Cache paths must not contain wildcard characters.')
    files = []
    for artifact in row['data_files']:
        path = root / row['hf_revision'] / artifact['path']
        if path.resolve() != path or not path.is_relative_to(root):
            raise CatalogError('Cache entry is not a direct child of its expected release directory.')
        if path.suffix == '.parquet':
            files.append(path)
    db = _connection(files)
    try:
        views = {}
        key = row['catalog_id']
        if _is_series(row):
            views['table'] = add_table(db,release_view(row),row,_fields(row),root,fetch=fetch)
        elif add_public(db,views,root,{key:row},fetch=fetch):
            raise FileNotFoundError('Full release not staged. Use load(..., fetch=True) explicitly to cache it.')
        if not views:
            raise CatalogError('This release has no reviewed projection.')
        table = db.view(release_view(row))
        types = {'string':'VARCHAR','int64':'BIGINT','double':'DOUBLE','bool':'BOOLEAN'}
        expected = [(f['name'],types[f['type']]) for f in _fields(row)]
        if list(zip(table.columns,map(str,table.types))) != expected:
            raise ValueError('Published column order or types disagree with the release.')
        return Release(db,row,views)
    except BaseException:
        db.close()
        raise


from .conversion import Converter, convert
from .joins import CountyJoinReport, JoinReport, check_county_join, check_join

__all__ = ['CatalogError','Converter','CountyJoinReport','JoinReport','Release','check_county_join','check_join',
           'convert','default_cache','describe','discover','load']
