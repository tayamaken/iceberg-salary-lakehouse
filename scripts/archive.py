"""Deliver a complete SQLite catalog, manifests, Parquet data and run evidence."""
import hashlib
import json
import sqlite3
from pathlib import Path
from zipfile import ZipFile, ZIP_DEFLATED

root = Path('/app')
out = root / 'output'
out.mkdir(exist_ok=True)
archive = out / 'hw6_iceberg_tables.zip'
connection = sqlite3.connect(root / 'lakehouse/catalog.db')
checkpoint = connection.execute('PRAGMA wal_checkpoint(TRUNCATE)').fetchone()
connection.close()
assert checkpoint[0] == 0, 'Catalog is busy; stop writers before archiving.'
files = sorted(p for directory in ['lakehouse', 'results', 'baseline'] for p in (root / directory).rglob('*') if p.is_file())
manifest = []
with ZipFile(archive, 'w', compression=ZIP_DEFLATED, compresslevel=6) as z:
    for p in files:
        digest = hashlib.sha256(p.read_bytes()).hexdigest()
        manifest.append({'path': str(p.relative_to(root)), 'bytes': p.stat().st_size, 'sha256': digest})
        z.write(p, p.relative_to(root))
    z.writestr('CONTENTS.json', json.dumps(manifest, indent=2))
    z.writestr('RESTORE.txt', 'Extract into a directory mounted at /app in de-hw6-iceberg:1.\nRun: python scripts/verify.py\nIceberg stores absolute file:///app paths; preserve this container mount.\n')
with ZipFile(archive) as z:
    assert z.testzip() is None
info = {'archive': archive.name, 'bytes': archive.stat().st_size, 'files': len(files),
        'sha256': hashlib.sha256(archive.read_bytes()).hexdigest()}
(out / 'archive_info.json').write_text(json.dumps(info, indent=2) + '\n')
print(json.dumps(info, indent=2))
