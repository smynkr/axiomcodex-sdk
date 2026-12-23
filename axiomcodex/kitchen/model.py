"""Only application-defined relations, fields and filters can enter a recipe."""
from __future__ import annotations

from dataclasses import dataclass, field
import hashlib
import json
from pathlib import Path

from ..answer_packs.inputs import digest


def local_file(path: Path) -> Path:
    resolved = path.resolve(strict=True)
    if not resolved.is_file() or any(c in str(resolved) for c in '*?[]'):
        raise ValueError('Select a regular local file without wildcards')
    return resolved


def quote(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def encoded(obj) -> bytes:
    return (json.dumps(obj, sort_keys=True, indent=2, ensure_ascii=False, allow_nan=False) + '\n').encode()


@dataclass
class Source:
    name: str
    paths: list[Path]
    citation: str
    metadata: dict
    notices: list[Path] = field(default_factory=list)
    hashes: list[str] = field(init=False)

    def __post_init__(self):
        self.hashes = self._digests()

    def _digests(self):
        return [digest(p) for p in self.paths + self.notices]

    def verify(self):
        if self._digests() != self.hashes:
            raise ValueError(f'{self.name} changed; reopen the workspace with a consistent inventory')

    def receipt(self):
        return {'name': self.name, 'citation': self.citation, 'sha256': self.hashes, **self.metadata}


@dataclass
class Dataset:
    id: str
    label: str
    family: str
    vintage: str
    keys: list[str]
    geography: str
    period: str
    indicators: dict[str, str]
    note: str
    sources: list[Source]
    companions: dict[str, list[str]] = field(default_factory=dict)
    always: tuple[str, ...] = ()

    @property
    def revision(self):
        return hashlib.sha256(encoded([s.receipt() for s in self.sources])).hexdigest()

    def describe(self, db):
        codes = db.execute(f'SELECT DISTINCT {self.geography} FROM {self.id} ORDER BY 1').fetchall()
        years = db.execute(f'SELECT DISTINCT {self.period} FROM {self.id} ORDER BY 1').fetchall()
        return {'id': self.id, 'label': self.label, 'kind': 'full', 'revision': self.revision,
                'note': self.note, 'geography_vintage': self.vintage, 'keys': self.keys,
                'geography': self.geography, 'geographies': [x for x, in codes if x is not None],
                'years': [y for y, in years if y is not None],
                'indicators': [{'name': k, 'label': v} for k, v in self.indicators.items()]}

    def query(self, args: dict, info: dict):
        if set(args) != {'dataset','geography','start','end','indicators','format'} or args['dataset'] != self.id:
            raise ValueError('Invalid recipe fields')
        geo, start, end = args['geography'], args['start'], args['end']
        fields = args['indicators']
        if (not isinstance(fields, list) or not fields or any(type(f) is not str or f not in self.indicators for f in fields)
                or len(set(fields)) != len(fields) or args['format'] not in ('csv','parquet')):
            raise ValueError('Choose available indicators and a supported format')
        if type(geo) is not str or (geo != '' and geo not in info['geographies']):
            raise ValueError('Unsupported geography')
        if any(type(y) is not int or y not in info['years'] for y in (start,end)) or start > end:
            raise ValueError('Select an available period in chronological order')
        columns = dict.fromkeys([*self.keys, self.geography, self.period, *self.always])
        for f in fields:
            columns[f] = None
            columns.update(dict.fromkeys(self.companions.get(f, [])))
        conditions = f'{self.period} BETWEEN {start} AND {end}'
        if geo:
            conditions += f' AND {self.geography}={quote(geo)}'
        return (f"SELECT {', '.join(columns)} FROM {self.id} WHERE {conditions} "
                f"ORDER BY {', '.join(self.keys)}")
