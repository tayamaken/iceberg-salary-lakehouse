"""Publish the explicitly authorized HW6 repository and large release assets.

Uses the existing Git Credential Manager; never writes or prints its token.
Run only when GitHub publication has been requested by the repository owner.
"""
import hashlib
import http.client
import json
import os
from pathlib import Path
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[1]
NAME = 'iceberg-salary-lakehouse'
TAG = 'v1.0.0'
DESCRIPTION = 'Data Engineering HW6: Java vacancy salary Lakehouse with PySpark, Iceberg, SQLite, Spark SQL and snapshot time travel'


def main():
    os.environ['GIT_TERMINAL_PROMPT'] = '0'
    credential = subprocess.run(['git', 'credential', 'fill'], input='protocol=https\nhost=github.com\n\n',
                                text=True, capture_output=True, check=False)
    fields = dict(line.split('=', 1) for line in credential.stdout.splitlines() if '=' in line)
    token = os.environ.get('GH_TOKEN') or os.environ.get('GITHUB_TOKEN') or fields.get('password')
    if not token:
        raise SystemExit('GitHub authentication required; no existing credential found.')
    headers = {'Authorization': 'Bearer ' + token, 'Accept': 'application/vnd.github+json',
               'X-GitHub-Api-Version': '2022-11-28', 'User-Agent': 'de-hw6-publisher'}

    def api(path, payload=None):
        request = urllib.request.Request('https://api.github.com' + path,
            data=json.dumps(payload, ensure_ascii=False).encode('utf-8') if payload is not None else None,
            headers={**headers, 'Content-Type': 'application/json'})
        with urllib.request.urlopen(request, timeout=60) as response:
            return json.load(response)

    user = api('/user')['login']
    if '--check' in sys.argv:
        print('Authenticated GitHub user:', user)
        return
    verification = json.loads((ROOT / 'results/verification.json').read_text(encoding='utf-8'))
    if not verification['passed']:
        raise SystemExit('Cannot publish: lab verification failed.')
    archive_info = json.loads((ROOT / 'output/archive_info.json').read_text(encoding='utf-8'))
    archive = ROOT / 'output' / archive_info['archive']
    digest = hashlib.sha256()
    with archive.open('rb') as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b''):
            digest.update(chunk)
    if archive.stat().st_size != archive_info['bytes'] or digest.hexdigest() != archive_info['sha256']:
        raise SystemExit('Cannot publish: archive size/SHA-256 mismatch.')
    repo_path = f'/repos/{user}/{NAME}'
    try:
        repo = api(repo_path)
        if repo['description'] != DESCRIPTION and repo['size'] != 0:
            raise SystemExit('A different nonempty repository already uses the target name.')
        if repo['private']:
            raise SystemExit('An existing private repository requires an explicit visibility decision.')
    except urllib.error.HTTPError as error:
        if error.code != 404:
            raise
        repo = api('/user/repos', {'name': NAME, 'description': DESCRIPTION, 'private': False, 'auto_init': False})
    print('Repository:', repo['html_url'], flush=True)

    def git(*args, capture=False):
        return subprocess.run(['git', '-c', f'safe.directory={ROOT.as_posix()}', *args], cwd=ROOT,
                              text=True, capture_output=capture, check=True)

    git('branch', '-M', 'main')
    git('add', '.')
    changed = subprocess.run(['git', '-c', f'safe.directory={ROOT.as_posix()}', 'diff', '--cached', '--quiet'], cwd=ROOT)
    if changed.returncode == 1:
        git('commit', '-m', 'Implement HW6 Iceberg salary lakehouse with verified results and report')
    elif changed.returncode != 0:
        raise SystemExit('Cannot inspect staged changes.')
    remotes = git('remote', capture=True).stdout.splitlines()
    if 'origin' in remotes:
        actual = git('remote', 'get-url', 'origin', capture=True).stdout.strip()
        if actual != repo['clone_url']:
            raise SystemExit('Existing origin points to another repository.')
    else:
        git('remote', 'add', 'origin', repo['clone_url'])
    git('push', '-u', 'origin', 'main')
    if '--repository-only' in sys.argv:
        print(json.dumps({'repository': repo['html_url'], 'public': True,
                          'archive_uploaded': False, 'release_created': False}, indent=2), flush=True)
        return

    try:
        release = api(repo_path + '/releases/tags/' + TAG)
    except urllib.error.HTTPError as error:
        if error.code != 404:
            raise
        body = ('Готовая лабораторная работа по пакетной обработке больших данных, вариант Java.\n\n'
                'Код, baseline ДЗ 3, результаты, логи и PDF находятся в репозитории. '
                'Архив содержит SQLite-каталог, Parquet/метаданные Bronze, Silver и Gold, '
                'теги hw3 и threshold10, историю снапшотов и контрольные суммы файлов.\n\n'
                'Результаты: 229 388 строк Bronze; 6 907 Java-вакансий; 159 467 стеков; '
                '0 расхождений с воспроизведённой методикой ДЗ 3; 1 511 дополнительных медиан. '
                '3 теста и 21 проверка пройдены, в том числе проверено восстановление архива.\n\n'
                'Восстановление: распаковать архив в каталог проекта и смонтировать его в /app. '
                'Подробности запуска и проверки — в README. SHA-256 архива: `' + archive_info['sha256'] + '`.')
        release = api(repo_path + '/releases', {'tag_name': TAG, 'target_commitish': 'main',
            'name': 'ДЗ 6 — Iceberg / PySpark Data Lakehouse', 'body': body, 'draft': False, 'prerelease': False})
    assets = [archive, ROOT / 'output/pdf/hw6_iceberg_report.pdf', ROOT / 'output/archive_info.json', ROOT / 'output/SHA256SUMS.txt']
    existing = {asset['name']: asset for asset in api(repo_path + f"/releases/{release['id']}/assets")}
    for path in assets:
        sha = hashlib.sha256(path.read_bytes()).hexdigest()
        if path.name in existing:
            item = existing[path.name]
            if item['size'] == path.stat().st_size and item.get('digest') == 'sha256:' + sha:
                print('Already uploaded:', path.name, flush=True)
                continue
            raise SystemExit('A different release asset already exists: ' + path.name)
        url = release['upload_url'].split('{', 1)[0] + '?name=' + urllib.parse.quote(path.name)
        parsed = urllib.parse.urlsplit(url)
        connection = http.client.HTTPSConnection(parsed.hostname, timeout=180)
        connection.putrequest('POST', parsed.path + '?' + parsed.query)
        for key, value in {**headers, 'Content-Type': 'application/octet-stream', 'Content-Length': str(path.stat().st_size)}.items():
            connection.putheader(key, value)
        connection.endheaders()
        sent, last_report, started = 0, 0, time.monotonic()
        print('Uploading:', path.name, path.stat().st_size, 'bytes', flush=True)
        with path.open('rb') as stream:
            for chunk in iter(lambda: stream.read(1024 * 1024), b''):
                connection.send(chunk)
                sent += len(chunk)
                if sent - last_report >= 16 * 1024 * 1024:
                    print(f'  {sent / 1024**2:.0f} MiB in {time.monotonic() - started:.1f}s', flush=True)
                    last_report = sent
        response = connection.getresponse()
        raw = response.read()
        connection.close()
        if response.status != 201:
            raise RuntimeError(f'Asset upload failed: HTTP {response.status}: ' + raw.decode('utf-8', errors='replace')[:300])
        uploaded = json.loads(raw)
        if uploaded['size'] != path.stat().st_size or uploaded.get('digest') != 'sha256:' + sha:
            raise RuntimeError('Uploaded asset verification failed: ' + path.name)
        print('Verified:', uploaded['browser_download_url'], flush=True)
    published = api(repo_path)
    release = api(repo_path + '/releases/tags/' + TAG)
    print(json.dumps({'repository': published['html_url'], 'public': not published['private'],
                      'default_branch': published['default_branch'], 'release': release['html_url'],
                      'assets': [{'name': a['name'], 'bytes': a['size'], 'url': a['browser_download_url'],
                                  'sha256': a.get('digest')} for a in release['assets']]}, ensure_ascii=False, indent=2), flush=True)


if __name__ == '__main__':
    main()
