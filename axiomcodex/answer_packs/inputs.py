"""Read only full, revision-pinned public releases from the dashboard manifest."""
from __future__ import annotations

import hashlib
import re
from pathlib import Path
import tempfile
import urllib.request


def digest(path: Path) -> str:
    with path.open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


def _download(url: str, target: Path, expected: str) -> None:
    target.parent.mkdir(parents=True, exist_ok=True)
    # A failed or interrupted download must never become a cache hit.
    with tempfile.TemporaryDirectory(dir=target.parent) as tmp:
        part = Path(tmp) / 'download'
        sha = hashlib.sha256()
        with urllib.request.urlopen(url, timeout=60) as response, part.open('wb') as output:
            while block := response.read(1024 * 1024):
                if output.tell() + len(block) > 400 * 1024**2:
                    raise ValueError(f'Oversized release file: {target.name}')
                sha.update(block)
                output.write(block)
        if sha.hexdigest() != expected:
            raise ValueError(f'SHA-256 mismatch downloading {target.name}')
        part.rename(target)


def prepare(release: dict, cache: Path, *, fetch: bool = False) -> list[Path]:
    """Return verified cache-relative Parquet paths, checking packaged notices too."""
    if release['kind'] != 'release':
        raise ValueError('Samples cannot be used to compute population totals')
    revision = release['hf_revision']
    base = f"https://huggingface.co/datasets/{release['repo_id']}/resolve/{revision}"
    paths = []
    seen = set()
    for item in release['data_files']:
        name = item['path']
        if name in seen or not re.fullmatch(r'(?:(?:components/[\w-]+/)?data/[\w.-]+\.parquet|LICENSES/[\w.-]+\.txt)', name):
            raise ValueError(f'Unexpected or duplicate release path: {name}')
        seen.add(name)
        relative = Path(revision) / name
        target = cache / relative
        if not target.resolve().is_relative_to(cache.resolve()):
            raise ValueError(f'Path outside cache: {relative}')
        if target.is_file():
            if digest(target) != item['sha256']:
                raise ValueError(f'SHA-256 mismatch: {relative}')
        elif fetch:
            _download(f'{base}/{name}', target, item['sha256'])
        else:
            raise FileNotFoundError(f'{relative} missing from cache; use --fetch')
        if name.endswith('.parquet'):
            paths.append(relative)
    if not paths:
        raise ValueError(f"No Parquet data for {release['catalog_id']}")
    return paths
