"""A bounded view of one public series table: named columns and one key filter, never free SQL."""
from __future__ import annotations

from dataclasses import dataclass

from .answer_packs.inputs import prepare
from .kitchen.model import Source, local_file, quote

VIEW = 'table'
# The finest geography first: a tract file also carries its county and state.
GEOGRAPHIES = ('tract_geoid', 'zcta5', 'county_fips', 'cbsa_code', 'state_fips')
NOTE = ('Values as published. The dataset name and its columns give the year and geography vintage. Look in describe for a margin of error or confidence interval column and '
        'select it with its estimate. Do not add up rates, percentages or medians.')


def series_citation(row):
    folder = row['data_files'][0]['path'].rsplit('/data/', 1)[0]
    return (f"{row['attribution']} Axiom Codex projection. "
            f"https://huggingface.co/datasets/{row['repo_id']}/tree/{row['hf_revision']}/{folder}")


@dataclass
class Table:
    name: str
    title: str
    fields: list[dict]
    key_columns: dict[str, str]
    sources: list[Source]
    vintage: str | None = None
    note: str = NOTE

    @property
    def geography(self):
        return next((self.key_columns[key] for key in GEOGRAPHIES if key in self.key_columns), None)

    def describe(self, db):
        codes = [] if self.geography is None else db.execute(
            f'SELECT DISTINCT "{self.geography}" FROM {self.name} WHERE "{self.geography}" IS NOT NULL ORDER BY 1').fetchall()
        return {'id': VIEW, 'label': self.title, 'kind': 'full', 'note': self.note, 'geography_vintage': self.vintage,
                'keys': sorted(set(self.key_columns.values())), 'geography': self.geography,
                'geographies': [code for code, in codes], 'years': [],
                'indicators': [{'name': f['name'], 'label': f['definition'][:60]} for f in self.fields]}

    def query(self, args, info):
        chosen, names = args['indicators'], {f['name'] for f in self.fields}
        if (not isinstance(chosen, list) or not chosen or len(set(map(str, chosen))) != len(chosen)
                or any(type(c) is not str or c not in names for c in chosen)):
            raise ValueError('Choose published column names from describe')
        if args['start'] is not None or args['end'] is not None:
            raise ValueError('This table has no year filter. Its columns and catalog_id give the period.')
        place = args['geography']
        if type(place) is not str or (place and place not in info['geographies']):
            raise ValueError('Unsupported geography')
        where = f' WHERE "{self.geography}" = {quote(place)}' if place else ''
        columns = dict.fromkeys([*sorted(set(self.key_columns.values())), *chosen])
        return f"SELECT {', '.join(f'{chr(34)}{c}{chr(34)}' for c in columns)} FROM {self.name}{where} ORDER BY ALL"


def add_table(db, name, row, fields, cache, *, fetch=False):
    """Verify the pinned files, then expose them as one relation."""
    paths = [local_file(cache / path) for path in prepare(row, cache, fetch=fetch)]
    source = Source(row['catalog_id'], paths, series_citation(row), {})
    if source.hashes != [entry['sha256'] for entry in row['data_files']]:
        raise ValueError('Release changed during staging')
    files = ','.join(quote(str(path)) for path in paths)
    db.execute(f'CREATE TEMP VIEW {name} AS FROM read_parquet([{files}], hive_partitioning=false)')
    # fetchone() would leave the result open, and DuckDB 2 then refuses other work on this connection.
    if db.execute(f'SELECT count(*) FROM {name}').fetchall() != [(row['rows'],)]:
        raise ValueError(f"Incomplete release: {row['catalog_id']}")
    return Table(name, row['name'], fields, row['key_columns'], [source])
