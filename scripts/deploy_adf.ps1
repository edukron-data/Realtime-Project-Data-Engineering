# Deploy ADF artifacts to Azure (requires Az PowerShell / Azure CLI)
param(
    [string]$ResourceGroup = "rg-dataflow-medallion",
    [string]$FactoryName = "adf-medallion-factory",
    [string]$Root = "$PSScriptRoot\..\adf"
)

$ErrorActionPreference = "Stop"

Write-Host "Deploying ADF factory: $FactoryName"

# Install ADF extension if needed
az extension add --name datafactory 2>$null

$factoryJson = Get-Content "$Root\factory\adf-medallion-factory.json" -Raw | ConvertFrom-Json
az deployment group create `
    --resource-group $ResourceGroup `
    --template-file "$Root\factory\adf-medallion-factory.json" `
    --parameters factoryName=$FactoryName

$linkedServices = Get-ChildItem "$Root\linkedServices\*.json"
foreach ($ls in $linkedServices) {
    $body = Get-Content $ls.FullName -Raw
    $name = ($body | ConvertFrom-Json).name
    Write-Host "  LinkedService: $name"
    az datafactory linked-service create --factory-name $FactoryName --resource-group $ResourceGroup --name $name --properties $body
}

$datasets = Get-ChildItem "$Root\datasets\*.json"
foreach ($ds in $datasets) {
    $obj = Get-Content $ds.FullName -Raw | ConvertFrom-Json
    Write-Host "  Dataset: $($obj.name)"
}

$pipelines = Get-ChildItem "$Root\pipelines\*.json"
foreach ($pl in $pipelines) {
    $obj = Get-Content $pl.FullName -Raw | ConvertFrom-Json
    Write-Host "  Pipeline: $($obj.name)"
}

Write-Host "Done. Import pipelines via ADF Studio -> Import from JSON or use ARM template export."
