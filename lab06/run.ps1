param(
    [string]$InputFile = "$env:USERPROFILE/Downloads/it_vacancies_2024.csv",
    [string]$EnvFile = "$PSScriptRoot/.env",
    [string]$Warehouse = 's3://vkedu-lab06/warehouse',
    [switch]$Build
)

$ErrorActionPreference = 'Stop'
if (-not (Test-Path -LiteralPath $InputFile)) { throw "CSV not found: $InputFile" }
if (-not (Test-Path -LiteralPath $EnvFile)) { throw 'Create .env using .env.example first' }
$taskInput = (Resolve-Path -LiteralPath $InputFile).Path
$taskRoot = $PSScriptRoot

if ($Build) {
    docker build -t vkedu-lakehouse:lab06 $taskRoot
    if ($LASTEXITCODE -ne 0) { throw 'Image build failed' }
}

New-Item -ItemType Directory -Force "$taskRoot/evidence" | Out-Null
$ErrorActionPreference = 'Continue'
docker run --rm --name vkedu-lab06 --memory 5g --cpus 2 `
    --env-file $EnvFile `
    --mount "type=bind,source=$taskRoot,target=/work" `
    --mount "type=bind,source=$taskInput,target=/input/it_vacancies_2024.csv,readonly" `
    vkedu-lakehouse:lab06 python -u pipeline.py --warehouse $Warehouse 2>&1 |
    Tee-Object -FilePath "$taskRoot/evidence/run.log"
$ErrorActionPreference = 'Stop'
if ($LASTEXITCODE -ne 0) { throw 'Pipeline failed, see evidence/run.log' }

$ErrorActionPreference = 'Continue'
docker run --rm --name vkedu-lab06-verify --memory 2g --cpus 2 `
    --mount "type=bind,source=$taskRoot,target=/work" `
    --mount "type=bind,source=$taskInput,target=/input/it_vacancies_2024.csv,readonly" `
    vkedu-lakehouse:lab06 python -u verify.py `
    --input /input/it_vacancies_2024.csv `
    --gold30 results/gold30.csv --gold10 results/gold10.csv `
    --output evidence/verification.json 2>&1 |
    Tee-Object -FilePath "$taskRoot/evidence/verification.log"
$ErrorActionPreference = 'Stop'
if ($LASTEXITCODE -ne 0) { throw 'Independent verification failed' }
