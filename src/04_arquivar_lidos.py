# Databricks notebook source
# MAGIC %md
# MAGIC # 04 · Arquivamento dos cupons já lidos (Volume + Google Drive)
# MAGIC
# MAGIC Move os arquivos já processados para a subpasta `Cupons_Lidos`, renomeados com a data da leitura e o
# MAGIC status, **no Volume e no Google Drive**, com o mesmo padrão de nome:
# MAGIC
# MAGIC ```
# MAGIC <AAAA-MM-DD_HHmm da leitura>_<STATUS>_<nome original>
# MAGIC ex.: 2026-12-15_2157_OK_IMG_0515.jpg
# MAGIC ```
# MAGIC
# MAGIC Assim a raiz do Volume e a pasta `Cupons` do Drive contêm **só o que ainda será lido**.
# MAGIC
# MAGIC | Situação do arquivo | Ação |
# MAGIC |---|---|
# MAGIC | Na Bronze e com status na Silver | Move para `Cupons_Lidos` como `<data>_<STATUS>_<nome>`; no Volume, atualiza `file_path` na Bronze/Silver |
# MAGIC | Mesmo conteúdo (hash) de outro arquivo já ingerido | Move como `<data>_DUPLICADO_<nome>` |
# MAGIC | Ainda não ingerido ou ainda sem status (ex.: além de `max_cupons`) | Permanece onde está |
# MAGIC
# MAGIC A ingestão Bronze ignora a subpasta `Cupons_Lidos`, então nada é reprocessado.
# MAGIC Roda como **última** tarefa do job: se algum teste de qualidade falhar, nada é movido.

# COMMAND ----------

# MAGIC %pip install -q google-auth

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

import re
from datetime import datetime, timezone
from zoneinfo import ZoneInfo

from pyspark.sql import functions as F

dbutils.widgets.text("catalog", "cupons_fiscais_databricks")
dbutils.widgets.text("gdrive_pasta", "Cupons")
dbutils.widgets.text("gdrive_pasta_id", "")
catalog = dbutils.widgets.get("catalog").strip()
gdrive_pasta = dbutils.widgets.get("gdrive_pasta").strip()
gdrive_pasta_id = dbutils.widgets.get("gdrive_pasta_id").strip()


def fq(schema: str, objeto: str) -> str:
    """Nome totalmente qualificado com crases (aceita qualquer nome de catálogo)."""
    return f"`{catalog}`.`{schema}`.`{objeto}`"


BRONZE = fq("bronze", "cupons_brutos")
CABECALHO = fq("silver", "cupons_cabecalho")
CONTROLE = fq("landing", "gdrive_arquivos")
RAIZ = f"/Volumes/{catalog}/landing/cupons_raw"
PASTA_LIDOS = f"{RAIZ}/Cupons_Lidos"
EXTENSOES_VALIDAS = re.compile(r"\.(jpe?g|png|pdf)$", re.IGNORECASE)
AGORA = datetime.now(ZoneInfo("America/Sao_Paulo")).strftime("%Y-%m-%d_%H%M")

dbutils.fs.mkdirs(PASTA_LIDOS)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Volume: raiz → `Cupons_Lidos`

# COMMAND ----------


def caminho_livre(pasta: str, nome: str) -> str:
    """Evita sobrescrever: acrescenta (2), (3)... se o nome já existir no destino."""
    existentes = {f.name for f in dbutils.fs.ls(pasta)}
    base, ext = (nome.rsplit(".", 1) + [""])[:2]
    candidato, n = nome, 2
    while candidato in existentes:
        candidato = f"{base} ({n}).{ext}" if ext else f"{base} ({n})"
        n += 1
    return f"{pasta}/{candidato}"


# Arquivos de cupom na raiz do Volume (não recursivo: Cupons_Lidos fica de fora)
arquivos_raiz = [f for f in dbutils.fs.ls(RAIZ) if not f.isDir() and EXTENSOES_VALIDAS.search(f.name)]
print(f"Arquivos na raiz do Volume: {len(arquivos_raiz)}")

caminhos_atualizados = []  # (file_hash, novo_caminho) dos arquivos originais arquivados
if arquivos_raiz:
    # Hash de cada arquivo da raiz, comparado com a Bronze (por hash) e com a Silver (status)
    (
        spark.read.format("binaryFile")
        .load([f"{RAIZ}/{f.name}" for f in arquivos_raiz])
        .select(
            F.element_at(F.split("path", "/"), -1).alias("nome_raiz"),
            F.sha2("content", 256).alias("file_hash"),
        )
        .createOrReplaceTempView("arquivos_raiz")
    )
    situacao = spark.sql(
        f"""
        SELECT r.nome_raiz, r.file_hash,
               b.file_name AS nome_na_bronze,
               c.status_extracao,
               date_format(from_utc_timestamp(c.processado_em, 'America/Sao_Paulo'), 'yyyy-MM-dd_HHmm') AS lido_em
        FROM arquivos_raiz r
        LEFT JOIN {BRONZE} b ON b.file_hash = r.file_hash
        LEFT JOIN {CABECALHO} c ON c.file_hash = r.file_hash
        """
    ).collect()

    for linha in situacao:
        if linha.nome_na_bronze is None:
            continue  # ainda não ingerido na Bronze
        if linha.nome_na_bronze != linha.nome_raiz:
            prefixo = f"{AGORA}_DUPLICADO"  # mesmo conteúdo de um arquivo já ingerido com outro nome
        elif linha.status_extracao is None:
            continue  # ingerido, mas ainda sem extração (ex.: além do limite max_cupons)
        else:
            prefixo = f"{linha.lido_em}_{linha.status_extracao}"

        destino = caminho_livre(PASTA_LIDOS, f"{prefixo}_{linha.nome_raiz}")
        dbutils.fs.mv(f"{RAIZ}/{linha.nome_raiz}", destino)
        print(f"Volume: {linha.nome_raiz}  =>  Cupons_Lidos/{destino.rsplit('/', 1)[-1]}")
        if not prefixo.endswith("_DUPLICADO"):
            caminhos_atualizados.append((linha.file_hash, f"dbfs:{destino}"))

# Mantém file_path da Bronze e da Silver apontando para onde o arquivo está agora
if caminhos_atualizados:
    spark.createDataFrame(caminhos_atualizados, "file_hash STRING, novo_caminho STRING") \
        .createOrReplaceTempView("caminhos_atualizados")
    for tabela in (BRONZE, CABECALHO):
        spark.sql(
            f"""
            MERGE INTO {tabela} t
            USING caminhos_atualizados s ON t.file_hash = s.file_hash
            WHEN MATCHED THEN UPDATE SET t.file_path = s.novo_caminho
            """
        )

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Google Drive: `Cupons` → `Cupons/Cupons_Lidos`
# MAGIC Para cada arquivo baixado do Drive e ainda não movido lá (`landing.gdrive_arquivos`), usa o mesmo
# MAGIC prefixo do Volume. Também conclui movimentações que tenham falhado em execuções anteriores.

# COMMAND ----------

from gdrive_utils import (  # noqa: E402
    CHAVE_SECRETS, ESCOPO_SECRETS, PASTA_LIDOS as PASTA_LIDOS_DRIVE, criar_sessao, localizar_pasta,
    mover_e_renomear, obter_ou_criar_subpasta,
)

try:
    chave = dbutils.secrets.get(ESCOPO_SECRETS, CHAVE_SECRETS)
except Exception:
    dbutils.notebook.exit("Google Drive não configurado: arquivamento feito apenas no Volume")

pendentes_drive = spark.sql(
    f"""
    SELECT g.drive_file_id, g.drive_nome, g.nome_volume,
           CASE WHEN c.status_extracao IS NOT NULL THEN concat(
             date_format(from_utc_timestamp(c.processado_em, 'America/Sao_Paulo'), 'yyyy-MM-dd_HHmm'),
             '_', c.status_extracao) END AS prefixo
    FROM {CONTROLE} g
    LEFT JOIN {BRONZE} b ON b.file_name = g.nome_volume
    LEFT JOIN {CABECALHO} c ON c.file_hash = b.file_hash
    WHERE g.movido_no_drive_em IS NULL
    """
).collect()
print(f"Arquivos do Drive ainda não arquivados lá: {len(pendentes_drive)}")
if not pendentes_drive:
    dbutils.notebook.exit("Nada a arquivar no Google Drive")

# Duplicados não entram na Bronze: o prefixo vem do nome dado no Volume ("<data>_DUPLICADO_<nome>")
arquivados_volume = [f.name for f in dbutils.fs.ls(PASTA_LIDOS)]


def prefixo_duplicado(nome_volume: str):
    padrao = re.compile(r"^(\d{4}-\d{2}-\d{2}_\d{4}_DUPLICADO)_" + re.escape(nome_volume) + "$")
    for nome in arquivados_volume:
        achou = padrao.match(nome)
        if achou:
            return achou.group(1)
    return None


sessao = criar_sessao(chave)
pasta_id = gdrive_pasta_id or localizar_pasta(sessao, gdrive_pasta)
lidos_id = obter_ou_criar_subpasta(sessao, PASTA_LIDOS_DRIVE, pasta_id)

movidos = []  # (drive_file_id, nome_final)
for linha in pendentes_drive:
    prefixo = linha.prefixo or prefixo_duplicado(linha.nome_volume)
    if not prefixo:
        continue  # ainda não lido: continua na pasta Cupons
    novo_nome = f"{prefixo}_{linha.drive_nome}"
    try:
        mover_e_renomear(sessao, linha.drive_file_id, novo_nome, de=pasta_id, para=lidos_id)
        print(f"Drive: {linha.drive_nome}  =>  {PASTA_LIDOS_DRIVE}/{novo_nome}")
    except Exception as erro:  # ex.: arquivo apagado/movido manualmente no Drive
        status = getattr(getattr(erro, "response", None), "status_code", None)
        if status == 404:
            print(f"Drive: {linha.drive_nome} não existe mais na pasta (removido manualmente?)")
            novo_nome = "NAO_ENCONTRADO_NO_DRIVE"
        else:
            print(f"Drive: falha ao mover {linha.drive_nome} ({erro}); nova tentativa na próxima execução")
            continue
    movidos.append((linha.drive_file_id, novo_nome, datetime.now(timezone.utc)))

if movidos:
    spark.createDataFrame(movidos, "drive_file_id STRING, nome_final STRING, movido_em TIMESTAMP") \
        .createOrReplaceTempView("movidos_drive")
    spark.sql(
        f"""
        MERGE INTO {CONTROLE} t
        USING movidos_drive s ON t.drive_file_id = s.drive_file_id
        WHEN MATCHED THEN UPDATE SET t.movido_no_drive_em = s.movido_em, t.nome_lido_drive = s.nome_final
        """
    )
print(f"Arquivados no Drive: {len(movidos)}")
