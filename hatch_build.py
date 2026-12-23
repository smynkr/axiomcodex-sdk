"""Add the public catalog and the shared data engines when building from the development checkout."""
from __future__ import annotations

import json
from pathlib import Path
import sys
import tempfile

from hatchling.builders.hooks.plugin.interface import BuildHookInterface


class ConsumerBuild(BuildHookInterface):
    def initialize(self, version, build_data):
        # The released source already contains these files.
        if (Path(self.root)/'axiomcodex/catalog.json').is_file():
            return
        sys.path.insert(0, str(Path(self.root).parent))
        from tools.sdk_catalog import generated
        self.bundle = tempfile.TemporaryDirectory()
        path = Path(self.bundle.name) / 'catalog.json'
        catalog, engines = generated()
        path.write_text(json.dumps(catalog, ensure_ascii=False, separators=(',',':')), encoding='utf-8')
        build_data['force_include'].update({str(path): 'axiomcodex/catalog.json', **{str(k): v for k, v in engines.items()}})

    def finalize(self, version, build_data, artifact_path):
        if hasattr(self, 'bundle'):
            self.bundle.cleanup()
