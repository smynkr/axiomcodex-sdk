"""In-memory geography conversions with optional operator-selected, digest-bound inputs."""
from __future__ import annotations

import json
from pathlib import Path

from . import CatalogError, _connection
from .answer_packs.inputs import digest
from .geography import convert as apply_conversion, routes
from .geography.reference import FAMILIES, prepare


class Converter:
    """Materialize approved references once; requests can supply only CSV data and route choices."""

    def __init__(self, *, refs: Path | str | None = None, manifest: Path | str | None = None):
        if (refs is None) != (manifest is None):
            raise CatalogError('Supply both the reference directory and its trusted Geography pack manifest.')
        paths, options, pins = [], {}, []
        root = None
        if refs is not None:
            root = Path(refs).resolve(strict=True)
            pack = json.loads(Path(manifest).read_text(encoding='utf-8'))
            if pack.get('format') != 'axiom-local-geography/1':
                raise CatalogError('Expected a Geography Converter pack manifest.')
            pins = pack['inputs']
            paths = [root / (slug + '.parquet') for slug,*_ in FAMILIES.values()
                     if (root / (slug + '.parquet')).exists()]
            coverage = pack.get('block_coverage')
            if coverage:
                counts, assignments = root/'counts.csv', root/'tab20_zcta520_tabblock20_natl.txt'
                paths.extend([counts, assignments])
                options = {'blocks':counts, 'assignments':assignments, 'expected_blocks':coverage['blocks'],
                           'state':None if coverage['scope']=='national' else coverage['scope']}
            if not paths or any(p.resolve()!=p or not p.is_file() or any(c in str(p) for c in '*?[]') for p in paths):
                raise CatalogError('Use regular files directly below the reference root.')
            if [digest(p) for p in paths] != [entry['sha256'] for entry in pins]:
                raise CatalogError('References do not match the pack inventory.')
        self._db = _connection(paths)
        try:
            self._reference = prepare(self._db, root, **options)
            if self._reference['inputs'] != pins:
                raise CatalogError('Reference identities do not match the pack inventory.')
        except BaseException:
            self._db.close()
            raise

    def routes(self) -> dict:
        return routes(self._reference)

    def convert(self, route: str, csv_text: str, *, basis: str | None = None) -> dict:
        options = self.routes().get(route)
        if not options or not options['enabled']:
            raise CatalogError('Unavailable geography route; inspect routes and the staged reference pack.')
        if type(csv_text) is not str:
            raise CatalogError('Supply CSV text, never a path.')
        result = apply_conversion(self._db,self._reference,route,
                                  options['bases'][0] if basis is None else basis,csv_text.encode())
        if route == 'point-h3':
            citation = 'H3 point indexing, resolution 8: https://h3geo.org/docs/api/indexing/'
        else:
            citation = ('U.S. Census Bureau geography. https://www.census.gov/programs-surveys/geography.html '
                        'See quality.reference for input snapshots when applicable. No agency endorsement.')
        result['citation'] = citation
        return result

    def close(self):
        self._db.close()

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()


def convert(route: str, csv_text: str, *, basis: str | None = None) -> dict:
    """Index points or extract county prefixes. Use Converter for reference-based routes."""
    with Converter() as converter:
        return converter.convert(route, csv_text, basis=basis)
