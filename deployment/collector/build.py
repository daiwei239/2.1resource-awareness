"""Build a reproducible source bundle without production configuration or credentials."""
from __future__ import annotations
import argparse
import hashlib
import json
from pathlib import Path
import subprocess
import tarfile
import tempfile
import shutil

p = argparse.ArgumentParser()
p.add_argument('--output', type=Path, required=True)
p.add_argument('--simulator-root', type=Path, required=True)
a = p.parse_args()
root = Path(__file__).resolve().parents[2]
files = list((root / 'backend').rglob('*.py'))
files = [f for f in files if not any(part in {'.venv', '__pycache__', 'outputs', 'runtime', 'test-results'} for part in f.relative_to(root).parts)]
files += [root / 'backend' / 'requirements.txt', root / 'backend' / 'collection-config.example.json', root / 'README.md', root / 'docs' / 'rest-api.md']
files += [f for f in Path(__file__).parent.iterdir() if f.is_file() and f.suffix in {'.py', '.mjs', '.service', '.sh', '.md'}]
revision = subprocess.check_output(['git', '-C', str(root), 'rev-parse', 'HEAD'], text=True).strip()
a.output.parent.mkdir(parents=True, exist_ok=True)
with tempfile.TemporaryDirectory() as temp:
    stage = Path(temp)
    for file in files:
        dest = stage / file.relative_to(root)
        dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(file, dest)
    shutil.copyfile(a.simulator_root / 'integration-config.mjs', stage / 'deployment' / 'collector' / 'integration-config.mjs')
    manifest = {str(f.relative_to(stage)).replace('\\', '/'): hashlib.sha256(f.read_bytes()).hexdigest() for f in sorted(stage.rglob('*')) if f.is_file()}
    (stage / 'bundle-manifest.json').write_text(json.dumps({'source_commit': revision, 'files': manifest}, ensure_ascii=False, indent=2) + '\n', encoding='utf-8')
    with tarfile.open(a.output, 'w:gz') as archive:
        for file in sorted(stage.rglob('*')):
            if file.is_file():
                archive.add(file, arcname=file.relative_to(stage).as_posix())
digest = hashlib.sha256(a.output.read_bytes()).hexdigest()
a.output.with_suffix(a.output.suffix + '.sha256').write_text(digest + '\n', encoding='ascii')
print(json.dumps({'archive': str(a.output), 'sha256': digest, 'files': len(manifest), 'source_commit': revision}))
