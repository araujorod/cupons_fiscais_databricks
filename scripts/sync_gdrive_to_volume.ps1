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
$extensoes = @(".jpg", ".jpeg", ".png", ".pdf", ".heic", ".heif")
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
    # `databricks fs ls` imprime um nome por linha (nomes podem conter espaços)
    $nome = $linha.Trim()
    if ($nome) { $remotos[$nome.ToLowerInvariant()] = $true }
}

function Test-Heic([string]$caminho) {
    # Fotos de iPhone podem ser HEIC mesmo com extensão .jpg: verifica a assinatura "ftypheic/heix/mif1"
    $fs = [System.IO.File]::OpenRead($caminho)
    try {
        $buffer = New-Object byte[] 12
        [void]$fs.Read($buffer, 0, 12)
    } finally { $fs.Close() }
    $assinatura = [System.Text.Encoding]::ASCII.GetString($buffer, 4, 8)
    return $assinatura -match '^ftyp(heic|heix|hevc|mif1|msf1)'
}

function Get-NomeDestino($arquivo) {
    # HEIC é convertido para JPEG antes do envio: no Volume ele aparece como <nome>.jpg
    if ($arquivo.Extension -in @(".heic", ".heif") -or (Test-Heic $arquivo.FullName)) {
        return [System.IO.Path]::GetFileNameWithoutExtension($arquivo.Name) + ".jpg"
    }
    return $arquivo.Name
}

$locais = Get-ChildItem -LiteralPath $PastaLocal -File -Recurse |
    Where-Object { $extensoes -contains $_.Extension.ToLowerInvariant() }

$novos = @($locais | Where-Object { -not $remotos.ContainsKey((Get-NomeDestino $_).ToLowerInvariant()) })
Write-Host "Arquivos locais: $($locais.Count) | já no Volume: $($remotos.Count) | novos: $($novos.Count)"

$conversor = Join-Path $PSScriptRoot "converter_heic.py"
foreach ($arquivo in $novos) {
    $nomeDestino = Get-NomeDestino $arquivo
    $origem = $arquivo.FullName
    $temporario = $null
    if ($nomeDestino -ne $arquivo.Name -or (Test-Heic $arquivo.FullName)) {
        # Converte HEIC -> JPEG num arquivo temporário (requer: pip install pillow pillow-heif)
        $temporario = Join-Path ([System.IO.Path]::GetTempPath()) $nomeDestino
        Write-Host "  -> convertendo HEIC para JPEG: $($arquivo.Name)"
        python $conversor $arquivo.FullName $temporario
        if ($LASTEXITCODE -ne 0) { throw "Falha ao converter $($arquivo.FullName). Instale: pip install pillow pillow-heif" }
        $origem = $temporario
    }
    Write-Host "  -> enviando $nomeDestino"
    databricks fs cp $origem "$destino/$nomeDestino" --profile $Profile --overwrite
    $codigo = $LASTEXITCODE
    if ($temporario) { Remove-Item -LiteralPath $temporario -ErrorAction SilentlyContinue }
    if ($codigo -ne 0) { throw "Falha ao enviar $($arquivo.FullName)" }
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
