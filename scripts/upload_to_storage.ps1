# Upload generated landing data to Azure Data Lake (medallion container)
param(
    [string]$StorageAccount = "stdataflowmedallion",
    [string]$Container = "medallion",
    [string]$LocalPath = "$PSScriptRoot\..\data\landing"
)

az storage blob upload-batch `
    --account-name $StorageAccount `
    --destination "$Container/landing" `
    --source $LocalPath `
    --pattern "*" `
    --overwrite

Write-Host "Uploaded landing data to abfss://$Container@$StorageAccount.dfs.core.windows.net/landing"
