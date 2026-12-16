# Databricks notebook source
# MAGIC %md
# MAGIC # 04 · Arquivamento dos cupons já lidos
# MAGIC
# MAGIC Move os arquivos já processados da raiz do Volume `landing.cupons_raw` para a subpasta
# MAGIC `Cupons_Lidos`, renomeados como no Google Drive:
# MAGIC
# MAGIC ```
# MAGIC <AAAA-MM-DD_HHmm da leitura>_<STATUS>_<nome original>
# MAGIC ex.: 2026-12-15_2157_OK_IMG_0515.jpg
# MAGIC ```
# MAGIC
# MAGIC Assim a raiz do Volume (e a pasta `Cupons` do Drive) contém **só o que ainda será lido**.
# MAGIC
# MAGIC | Situação do arquivo na raiz | Ação |
# MAGIC |---|---|
# MAGIC | Na Bronze e com status na Silver | Move para `Cupons_Lidos` como `<data>_<STATUS>_<nome>` e atualiza `file_path` na Bronze/Silver |
# MAGIC | Mesmo conteúdo (hash) de outro arquivo já ingerido | Move como `<data>_DUPLICADO_<nome>` |
# MAGIC | Ainda não ingerido ou ainda sem status (ex.: além de `max_cupons`) | Permanece na raiz |
# MAGIC
# MAGIC A ingestão Bronze ignora a subpasta `Cupons_Lidos`, então nada é reprocessado.
# MAGIC Roda como **última** tarefa do job: se algum teste de qualidade falhar, nada é movido.

# COMMAND ----------

import re
from datetime import datetime
from zoneinfo import ZoneInfo

from pyspark.sql import functions as F

dbutils.widgets.text("catalog", "cupons_fiscais_databricks")
catalog = dbutils.widgets.get("catalog").strip()


def fq(schema: str, objeto: str) -> str:
    """Nome totalmente qualificado com crases (aceita qualquer nome de catálogo)."""
    return f"`{catalog}`.`{schema}`.`{objeto}`"


BRONZE = fq("bronze", "cupons_brutos")
CABECALHO = fq("silver", "cupons_cabecalho")
RAIZ = f"/Volumes/{catalog}/landing/cupons_raw"
PASTA_LIDOS = f"{RAIZ}/Cupons_Lidos"
EXTENSOES_VALIDAS = re.compile(r"\.(jpe?g|png|pdf)$", re.IGNORECASE)

dbutils.fs.mkdirs(PASTA_LIDOS)

# COMMAND ----------

# Arquivos de cupom na raiz do Volume (não recursivo: Cupons_Lidos fica de fora)
arquivos_raiz = [
    f for f in dbutils.fs.ls(RAIZ)
    if not f.isDir() and EXTENSOES_VALIDAS.search(f.name)
]
print(f"Arquivos na raiz do Volume: {len(arquivos_raiz)}")
if not arquivos_raiz:
    dbutils.notebook.exit("Nada a arquivar")

# COMMAND ----------

# Hash de cada arquivo da raiz, comparado com a Bronze (por hash) e com a Silver (status)
hashes = (
    spark.read.format("binaryFile")
    .load([f"{RAIZ}/{f.name}" for f in arquivos_raiz])
    .select(
        F.element_at(F.split("path", "/"), -1).alias("nome_raiz"),
        F.sha2("content", 256).alias("file_hash"),
    )
)
hashes.createOrReplaceTempView("arquivos_raiz")

situacao = spark.sql(
    f"""
    SELECT r.nome_raiz,
           r.file_hash,
           b.file_name AS nome_na_bronze,
           c.status_extracao,
           date_format(from_utc_timestamp(c.processado_em, 'America/Sao_Paulo'), 'yyyy-MM-dd_HHmm') AS lido_em
    FROM arquivos_raiz r
    LEFT JOIN {BRONZE} b ON b.file_hash = r.file_hash
    LEFT JOIN {CABECALHO} c ON c.file_hash = r.file_hash
    """
).collect()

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


agora = datetime.now(ZoneInfo("America/Sao_Paulo")).strftime("%Y-%m-%d_%H%M")
caminhos_atualizados = []  # (file_hash, novo_caminho) dos arquivos originais arquivados
pendentes = 0

for linha in situacao:
    origem = f"{RAIZ}/{linha.nome_raiz}"
    if linha.nome_na_bronze is None:
        pendentes += 1  # ainda não ingerido na Bronze
        continue
    if linha.nome_na_bronze != linha.nome_raiz:
        prefixo = f"{agora}_DUPLICADO"  # mesmo conteúdo de um arquivo já ingerido com outro nome
    elif linha.status_extracao is None:
        pendentes += 1  # ingerido, mas ainda sem extração (ex.: além do limite max_cupons)
        continue
    else:
        prefixo = f"{linha.lido_em}_{linha.status_extracao}"

    destino = caminho_livre(PASTA_LIDOS, f"{prefixo}_{linha.nome_raiz}")
    dbutils.fs.mv(origem, destino)
    print(f"movido: {linha.nome_raiz}  =>  {destino.rsplit('/', 1)[-1]}")
    if not prefixo.endswith("_DUPLICADO"):
        caminhos_atualizados.append((linha.file_hash, f"dbfs:{destino}"))

print(f"Arquivados: {len(situacao) - pendentes} | aguardando leitura: {pendentes}")

# COMMAND ----------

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
