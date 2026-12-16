<#
.SYNOPSIS
  Envia para o Volume do Unity Catalog apenas as fotos/PDFs de cupons que ainda não estão lá.

.DESCRIPTION
  Use junto com o Google Drive para Desktop: a pasta do Drive (ex.: "Cupons") aparece no PC
  como uma pasta local (ex.: G:\Meu Drive\Cupons). O script compara os nomes dos arquivos locais
  com os do Volume e copia somente os novos via Databricks CLI (`databricks fs cp`).
  Duplicatas de conteúdo (mesma foto com outro nome) são tratadas no pipeline pelo hash SHA-256.

.EXAMPLE
  .\scripts\sync_gdrive_to_volume.ps1 -PastaLocal "G:\Meu Drive\Cupons"

.EXAMPLE
  .\scripts\sync_gdrive_to_volume.ps1 -PastaLocal "G:\Meu Drive\Cupons" -RodarJob
  # Depois de enviar, dispara o job do pipeline (bundle precisa estar implantado)
#>
param(
    [Parameter(Mandatory = $true)][string]$PastaLocal,
    [string]$Catalog = "cupons-fiscais-databricks",
    [string]$Profile = "DEFAULT",
    [switch]$RodarJob
)

$ErrorActionPreference = "Stop"
$extensoes = @(".jpg", ".jpeg", ".png", ".pdf")
$destino = "dbfs:/Volumes/$Catalog/landing/cupons_raw"

if (-not (Test-Path -LiteralPath $PastaLocal)) {
    throw "Pasta local não encontrada: $PastaLocal"
}

# Nomes já existentes no Volume
$remotos = @{}
$listagem = databricks fs ls $destino --profile $Profile 2>$null
if ($LASTEXITCODE -ne 0) {
    throw "Não foi possível listar $destino. Rode antes o notebook 00_setup_unity_catalog (ou o job)."
}
foreach ($linha in $listagem) {
    $nome = ($linha -split "\s+")[-1]
    if ($nome) { $remotos[$nome.ToLowerInvariant()] = $true }
}

$locais = Get-ChildItem -LiteralPath $PastaLocal -File -Recurse |
    Where-Object { $extensoes -contains $_.Extension.ToLowerInvariant() }

$novos = @($locais | Where-Object { -not $remotos.ContainsKey($_.Name.ToLowerInvariant()) })
Write-Host "Arquivos locais: $($locais.Count) | já no Volume: $($remotos.Count) | novos: $($novos.Count)"

foreach ($arquivo in $novos) {
    Write-Host "  -> enviando $($arquivo.Name)"
    databricks fs cp $arquivo.FullName "$destino/$($arquivo.Name)" --profile $Profile
    if ($LASTEXITCODE -ne 0) { throw "Falha ao enviar $($arquivo.FullName)" }
}

if ($RodarJob -and $novos.Count -gt 0) {
    $raiz = Split-Path -Parent $PSScriptRoot
    Push-Location $raiz
    try {
        databricks bundle run cupons_fiscais_pipeline -t dev --profile $Profile --no-wait
    } finally {
        Pop-Location
    }
}
Write-Host "Sincronização concluída."
