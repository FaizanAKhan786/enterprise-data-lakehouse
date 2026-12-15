param(
    [Parameter(Mandatory = $true)][string]$ResourceGroup,
    [Parameter(Mandatory = $true)][string]$FactoryName,
    [ValidateSet("dev", "test", "prod")][string]$Environment = "dev"
)

$ErrorActionPreference = "Stop"
$scriptDir = Split-Path -Parent $MyInvocation.MyCommand.Path

Write-Host "Deploying Azure Data Factory artifacts to $FactoryName ($Environment)..."

foreach ($file in Get-ChildItem "$scriptDir\linked_services\*.json") {
    $name = [System.IO.Path]::GetFileNameWithoutExtension($file.Name)
    az datafactory linked-service create --resource-group $ResourceGroup --factory-name $FactoryName --linked-service-name $name --properties "@$($file.FullName)" | Out-Null
}

foreach ($file in Get-ChildItem "$scriptDir\datasets\*.json") {
    $name = [System.IO.Path]::GetFileNameWithoutExtension($file.Name)
    az datafactory dataset create --resource-group $ResourceGroup --factory-name $FactoryName --dataset-name $name --properties "@$($file.FullName)" | Out-Null
}

foreach ($file in Get-ChildItem "$scriptDir\pipelines\*.json") {
    $name = [System.IO.Path]::GetFileNameWithoutExtension($file.Name)
    az datafactory pipeline create --resource-group $ResourceGroup --factory-name $FactoryName --pipeline-name $name --properties "@$($file.FullName)" | Out-Null
}

foreach ($file in Get-ChildItem "$scriptDir\triggers\*.json") {
    $name = [System.IO.Path]::GetFileNameWithoutExtension($file.Name)
    az datafactory trigger create --resource-group $ResourceGroup --factory-name $FactoryName --trigger-name $name --properties "@$($file.FullName)" | Out-Null
}

Write-Host "ADF deployment complete."
