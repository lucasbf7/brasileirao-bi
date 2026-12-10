. "$PSScriptRoot\env.ps1"

$env:BQ_DATASET = "brasileirao_bi_hml"
$env:BQ_LOCATION = "southamerica-east1"

Write-Host "[HML] Dataset ativo: $env:BQ_DATASET"