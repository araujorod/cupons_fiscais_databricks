<#
.SYNOPSIS
  Envia os cupons novos da pasta do Google Drive para o Databricks, roda o pipeline e move os
  arquivos já lidos para a subpasta "Cupons_Lidos" (dentro da própria pasta de entrada), renomeados
  com a data da leitura e o status. No Databricks, o job faz o mesmo no Volume
  (landing/cupons_raw/Cupons_Lidos), com os mesmos nomes.

.DESCRIPTION
  Fluxo:
    1. Envia ao Volume (landing.cupons_raw) os arquivos da pasta de entrada que ainda não estão lá.
       Fotos HEIC do iPhone (mesmo com extensão .jpg) são convertidas para JPEG antes do envio.
    2. Roda o job "cupons_fiscais_pipeline" e espera terminar (pule com -SemJob).
    3. Consulta no Databricks o resultado de cada arquivo e move os já lidos para Cupons_Lidos:
         <AAAA-MM-DD_HHmm da leitura>_<STATUS>_<nome original>
         ex.: 2026-12-15_2158_OK_IMG_0515.jpg
              2026-12-15_2158_ILEGIVEL_PHOTO-2026-12-13.jpg   (fotografe de novo)
              2026-12-15_2158_DUPLICADO_copia.jpg             (mesma foto já enviada antes)
       Arquivos ainda não processados (ex.: além do limite max_cupons) continuam na pasta de entrada.

  Resultado: a raiz da pasta de entrada (ex.: G:\Meu Drive\Cupons) fica só com o que ainda será lido,
  e o histórico fica em G:\Meu Drive\Cupons\Cupons_Lidos.

.EXAMPLE
  .\scripts\sync_gdrive_to_volume.ps1 -PastaLocal "G:\Meu Drive\Cupons"

.EXAMPLE
  .\scripts\sync_gdrive_to_volume.ps1 -PastaLocal "G:\Meu Drive\Cupons" -SemJob
  # Só envia os arquivos; não roda o job nem move nada
#>
param(
    [Parameter(Mandatory = $true)][string]$PastaLocal,
    # Pasta para onde vão os arquivos lidos. Padrão: subpasta "Cupons_Lidos" dentro da pasta de entrada.
    [string]$PastaLidos,
    [string]$Catalog = "cupons_fiscais_databricks",
    [string]$Profile = "DEFAULT",
    # SQL Warehouse usado para consultar o status. Padrão: o primeiro do workspace.
    [string]$WarehouseId,
    [switch]$SemJob
)

# "Continue": a CLI do Databricks escreve progresso no stderr, o que o PowerShell 5.1 trataria como
# erro fatal. Falhas de verdade são detectadas pelo $LASTEXITCODE de cada comando.
$ErrorActionPreference = "Continue"
$extensoes = @(".jpg", ".jpeg", ".png", ".pdf", ".heic", ".heif")
$destino = "dbfs:/Volumes/$Catalog/landing/cupons_raw"
$raizRepo = Split-Path -Parent $PSScriptRoot

if (-not (Test-Path -LiteralPath $PastaLocal)) {
    throw "Pasta local não encontrada: $PastaLocal"
}
$PastaLocal = (Resolve-Path -LiteralPath $PastaLocal).Path
if (-not $PastaLidos) {
    $PastaLidos = Join-Path $PastaLocal "Cupons_Lidos"
}
$PastaLidosNorm = [System.IO.Path]::GetFullPath($PastaLidos).TrimEnd('\') + '\'

# ---------------------------------------------------------------------------------------------
# Funções auxiliares
# ---------------------------------------------------------------------------------------------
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

function Invoke-DatabricksSql([string]$sql) {
    # Executa SQL via Statement Execution API e devolve as linhas (array de arrays)
    if (-not $script:WarehouseId) {
        $warehouses = databricks warehouses list --profile $Profile -o json | ConvertFrom-Json -ErrorAction Stop
        if (-not $warehouses) { throw "Nenhum SQL Warehouse encontrado no workspace." }
        $script:WarehouseId = @($warehouses)[0].id
    }
    $corpo = @{ warehouse_id = $script:WarehouseId; statement = $sql; wait_timeout = "50s";
                on_wait_timeout = "CONTINUE"; format = "JSON_ARRAY"; disposition = "INLINE" } | ConvertTo-Json
    # Passa o JSON por arquivo: o PowerShell 5.1 remove aspas de argumentos de programas externos
    $arquivoJson = [System.IO.Path]::GetTempFileName()
    [System.IO.File]::WriteAllText($arquivoJson, $corpo, (New-Object System.Text.UTF8Encoding $false))
    try {
        $resp = databricks api post /api/2.0/sql/statements --json "@$arquivoJson" --profile $Profile | ConvertFrom-Json -ErrorAction Stop
    } finally { Remove-Item -LiteralPath $arquivoJson -ErrorAction SilentlyContinue }
    while ($resp.status.state -in @("PENDING", "RUNNING")) {
        Start-Sleep -Seconds 3
        $resp = databricks api get "/api/2.0/sql/statements/$($resp.statement_id)" --profile $Profile | ConvertFrom-Json -ErrorAction Stop
    }
    if ($resp.status.state -ne "SUCCEEDED") {
        throw "Consulta falhou: $($resp.status.error.message)"
    }
    if (-not $resp.result.data_array) { return @() }
    return @($resp.result.data_array | Where-Object { $_ -ne $null })
}

function Get-CaminhoLivre([string]$pasta, [string]$nome) {
    # Evita sobrescrever: acrescenta (2), (3)... se o nome já existir
    $caminho = Join-Path $pasta $nome
    $base = [System.IO.Path]::GetFileNameWithoutExtension($nome)
    $ext = [System.IO.Path]::GetExtension($nome)
    $n = 2
    while (Test-Path -LiteralPath $caminho) {
        $caminho = Join-Path $pasta "$base ($n)$ext"
        $n++
    }
    return $caminho
}

# ---------------------------------------------------------------------------------------------
# 1. Envio dos arquivos novos
# ---------------------------------------------------------------------------------------------
$remotos = @{}
$listagem = databricks fs ls $destino --profile $Profile 2>$null | ForEach-Object { "$_" }
if ($LASTEXITCODE -ne 0) {
    throw "Não foi possível listar $destino. Rode antes o notebook 00_setup_unity_catalog (ou o job)."
}
foreach ($linha in $listagem) {
    # `databricks fs ls` imprime um nome por linha (nomes podem conter espaços)
    $nome = $linha.Trim()
    if ($nome) { $remotos[$nome.ToLowerInvariant()] = $true }
}

# Busca recursiva (aceita subpastas), ignorando a pasta de lidos
$locais = @(Get-ChildItem -LiteralPath $PastaLocal -File -Recurse |
    Where-Object { $extensoes -contains $_.Extension.ToLowerInvariant() } |
    Where-Object { -not $_.FullName.StartsWith($PastaLidosNorm, [System.StringComparison]::OrdinalIgnoreCase) })
if ($locais.Count -eq 0) {
    Write-Host "Nenhum cupom na pasta $PastaLocal. Nada a fazer."
    return
}

$novos = @($locais | Where-Object { -not $remotos.ContainsKey((Get-NomeDestino $_).ToLowerInvariant()) })
Write-Host "Arquivos na pasta: $($locais.Count) | já no Volume: $($locais.Count - $novos.Count) | novos: $($novos.Count)"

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
    $remotos[$nomeDestino.ToLowerInvariant()] = $true
}

if ($SemJob) {
    Write-Host "Envio concluído (-SemJob: o job não foi executado e nenhum arquivo foi movido)."
    return
}

# ---------------------------------------------------------------------------------------------
# 2. Execução do pipeline (espera terminar)
# ---------------------------------------------------------------------------------------------
Write-Host "Rodando o job cupons_fiscais_pipeline (pode levar alguns minutos)..."
Push-Location $raizRepo
try {
    databricks bundle run cupons_fiscais_pipeline -t dev --profile $Profile 2>&1 | ForEach-Object {
        if ($_ -is [System.Management.Automation.ErrorRecord]) { $_.Exception.Message } else { "$_" }
    } | Where-Object { $_ -and $_ -ne "System.Management.Automation.RemoteException" } | Out-Host
    $codigoJob = $LASTEXITCODE
} finally {
    Pop-Location
}
if ($codigoJob -ne 0) {
    throw "O job falhou: nenhum arquivo foi movido. Veja a execução no Databricks (Jobs & Pipelines)."
}

# ---------------------------------------------------------------------------------------------
# 3. Move os arquivos já lidos para a pasta de lidos, renomeados
# ---------------------------------------------------------------------------------------------
$sql = @"
SELECT lower(b.file_name)                                                   AS nome,
       c.status_extracao                                                    AS status,
       date_format(from_utc_timestamp(c.processado_em, 'America/Sao_Paulo'), 'yyyy-MM-dd_HHmm') AS lido_em
FROM ``$Catalog``.bronze.cupons_brutos b
LEFT JOIN ``$Catalog``.silver.cupons_cabecalho c USING (file_hash)
"@
$resultado = @{}
foreach ($linha in (Invoke-DatabricksSql $sql)) {
    $resultado[$linha[0]] = @{ status = $linha[1]; lido_em = $linha[2] }
}

if (-not (Test-Path -LiteralPath $PastaLidos)) {
    New-Item -ItemType Directory -Path $PastaLidos -ErrorAction Stop | Out-Null
    Write-Host "Pasta criada: $PastaLidos"
}

$agora = Get-Date -Format "yyyy-MM-dd_HHmm"
$movidos = 0
$pendentes = 0
foreach ($arquivo in $locais) {
    $chave = (Get-NomeDestino $arquivo).ToLowerInvariant()
    if (-not $remotos.ContainsKey($chave)) { $pendentes++; continue }  # não chegou ao Volume

    if ($resultado.ContainsKey($chave)) {
        $info = $resultado[$chave]
        if (-not $info.status) { $pendentes++; continue }  # na Bronze, mas ainda não extraído
        $prefixo = "$($info.lido_em)_$($info.status)"
    } else {
        # Está no Volume mas não na Bronze depois de um job bem-sucedido: o conteúdo (hash) é
        # idêntico a um arquivo já enviado antes, então o pipeline o ignorou.
        $prefixo = "${agora}_DUPLICADO"
    }

    $novoCaminho = Get-CaminhoLivre $PastaLidos "${prefixo}_$($arquivo.Name)"
    Move-Item -LiteralPath $arquivo.FullName -Destination $novoCaminho -ErrorAction Stop
    Write-Host "  -> movido: $($arquivo.Name)  =>  $(Split-Path -Leaf $novoCaminho)"
    $movidos++
}

Write-Host "Concluído: $movidos arquivo(s) movido(s) para $PastaLidos | $pendentes aguardando leitura em $PastaLocal."
