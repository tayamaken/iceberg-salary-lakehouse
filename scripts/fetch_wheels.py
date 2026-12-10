"""Optional acceleration for large Linux cp312 wheels, using official PyPI hashes."""
import concurrent.futures
import hashlib
import json
import urllib.request
from pathlib import Path

out = Path('/app/vendor')
out.mkdir(exist_ok=True)
for name, version in [('pyarrow', '21.0.0'), ('pandas', '2.3.3'), ('numpy', '2.2.6')]:
    metadata = json.load(urllib.request.urlopen(f'https://pypi.org/pypi/{name}/{version}/json'))
    meta = next(f for f in metadata['urls'] if 'cp312-cp312-manylinux' in f['filename'] and 'x86_64' in f['filename'])
    size, block = meta['size'], 1024 * 1024
    def fetch(start):
        end = min(start + block, size) - 1
        req = urllib.request.Request(meta['url'], headers={'Range': f'bytes={start}-{end}'})
        with urllib.request.urlopen(req, timeout=90) as r:
            assert r.status == 206
            data = r.read()
        assert len(data) == end - start + 1
        return data
    with concurrent.futures.ThreadPoolExecutor(max_workers=24) as pool:
        data = b''.join(pool.map(fetch, range(0, size, block)))
    assert hashlib.sha256(data).hexdigest() == meta['digests']['sha256']
    (out / meta['filename']).write_bytes(data)
    print(meta['filename'], size, flush=True)
