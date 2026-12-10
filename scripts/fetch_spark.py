"""Optional ranged download from official PyPI, verified against its SHA-256."""
import concurrent.futures
import hashlib
import json
import time
import urllib.request
from pathlib import Path

root = Path('/app/tmp/downloads')
root.mkdir(parents=True, exist_ok=True)
meta = json.load(urllib.request.urlopen('https://pypi.org/pypi/pyspark/3.5.7/json', timeout=30))['urls'][0]
size, block = meta['size'], 1024 * 1024
parts = list(range(0, size, block))


def get(start):
    end = min(start + block, size) - 1
    target = root / f'{start:012d}.part'
    if target.exists() and target.stat().st_size == end - start + 1:
        return target
    for attempt in range(5):
        try:
            request = urllib.request.Request(meta['url'], headers={'Range': f'bytes={start}-{end}'})
            with urllib.request.urlopen(request, timeout=90) as response:
                assert response.status == 206
                data = response.read()
            assert len(data) == end - start + 1
            target.write_bytes(data)
            return target
        except Exception:
            if attempt == 4:
                raise
            time.sleep(2)


t = time.monotonic()
with concurrent.futures.ThreadPoolExecutor(max_workers=24) as pool:
    for i, _ in enumerate(pool.map(get, parts), 1):
        if i % 24 == 0:
            print(f'{i}/{len(parts)} MiB, {time.monotonic() - t:.1f}s', flush=True)
out = root / 'pyspark-3.5.7.tar.gz'
digest = hashlib.sha256()
with out.open('wb') as stream:
    for start in parts:
        data = (root / f'{start:012d}.part').read_bytes()
        stream.write(data)
        digest.update(data)
assert digest.hexdigest() == meta['digests']['sha256']
print(out, digest.hexdigest(), flush=True)
