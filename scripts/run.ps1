param(
    [string]$Source = 'D:\ITMO\DataEng\rustfs-data\it_vacancies_2024.csv',
    [string]$AsOf = '2026-12-10'
)
$ErrorActionPreference = 'Stop'
$Project = (Resolve-Path (Join-Path $PSScriptRoot '..')).Path
$InputFile = (Resolve-Path -LiteralPath $Source).Path
Push-Location $Project
try {
    docker build -t de-hw6-iceberg:1 .
    if ($LASTEXITCODE -ne 0) { throw 'Docker build failed' }
    docker run --rm --name de-hw6-tests --memory=1200m --mount "type=bind,source=$Project,target=/app" de-hw6-iceberg:1 -m pytest -q tests
    if ($LASTEXITCODE -ne 0) { throw 'Tests failed' }
    docker run --rm --name de-hw6-run --memory=1700m --mount "type=bind,source=$Project,target=/app" --mount "type=bind,source=$InputFile,target=/input/it_vacancies_2024.csv,readonly" de-hw6-iceberg:1 src/pipeline.py --baseline /app/baseline --as-of $AsOf
    if ($LASTEXITCODE -ne 0) { throw 'Pipeline failed; preserve its catalog and use a new --root for another run' }
    docker run --rm --mount "type=bind,source=$Project,target=/app" de-hw6-iceberg:1 scripts/verify.py
    if ($LASTEXITCODE -ne 0) { throw 'Evidence verification failed' }
    docker run --rm --mount "type=bind,source=$Project,target=/app" de-hw6-iceberg:1 report/build_report.py
    if ($LASTEXITCODE -ne 0) { throw 'Report failed' }
    docker run --rm --mount "type=bind,source=$Project,target=/app" de-hw6-iceberg:1 scripts/archive.py
    if ($LASTEXITCODE -ne 0) { throw 'Archive failed' }
} finally { Pop-Location }
