# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Ingestão incremental → Bronze
# MAGIC
# MAGIC Lê **somente os arquivos novos** do Volume `landing.cupons_raw` (abastecido a partir da pasta do Google Drive)
# MAGIC usando **Auto Loader** (`cloudFiles` + `binaryFile`) e grava em `bronze.cupons_brutos`.
# MAGIC
# MAGIC Duas camadas de idempotência:
# MAGIC 1. **Checkpoint do Auto Loader**: cada arquivo (caminho) é lido uma única vez.
# MAGIC 2. **`MERGE ... ON file_hash`**: a mesma foto enviada de novo com outro nome (SHA-256 igual) não é duplicada.
# MAGIC
# MAGIC Roda em compute **Serverless** com `trigger(availableNow=True)`: processa o que houver e encerra.

# COMMAND ----------

dbutils.widgets.text("catalog", "cupons_fiscais_databricks")
catalog = dbutils.widgets.get("catalog").strip()


def fq(schema: str, objeto: str) -> str:
    """Nome totalmente qualificado com crases (aceita qualquer nome de catálogo)."""
    return f"`{catalog}`.`{schema}`.`{objeto}`"


TABELA_BRONZE = fq("bronze", "cupons_brutos")
ORIGEM = f"/Volumes/{catalog}/landing/cupons_raw"
CHECKPOINT = f"/Volumes/{catalog}/bronze/checkpoints/cupons_brutos"

print(f"Origem:     {ORIGEM}\nDestino:    {TABELA_BRONZE}\nCheckpoint: {CHECKPOINT}")

# COMMAND ----------

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

# Extensões aceitas (comparação sem diferenciar maiúsculas/minúsculas: IMG_001.JPG também entra)
EXTENSOES_VALIDAS = r"\.(jpe?g|png|pdf)$"

stream = (
    spark.readStream.format("cloudFiles")
    .option("cloudFiles.format", "binaryFile")
    .option("recursiveFileLookup", "true")  # aceita subpastas (ex.: organizadas por mês)
    .load(ORIGEM)
    .where(F.lower(F.col("path")).rlike(EXTENSOES_VALIDAS))
    # Cupons_Lidos guarda os arquivos já processados (notebook 04): nunca reingerir
    .where(~F.col("path").contains("/Cupons_Lidos/"))
    .select(
        F.sha2(F.col("content"), 256).alias("file_hash"),
        F.col("path").alias("file_path"),
        F.element_at(F.split(F.col("path"), "/"), -1).alias("file_name"),
        F.col("modificationTime").alias("modification_time"),
        F.col("length").alias("file_size"),
        F.col("content"),
        F.current_timestamp().alias("ingested_at"),
    )
)

# COMMAND ----------


def upsert_bronze(lote: DataFrame, batch_id: int) -> None:
    """Insere apenas hashes ainda inexistentes na Bronze (idempotente por conteúdo)."""
    # Dentro do mesmo lote, se a mesma imagem vier duplicada, mantém a primeira versão
    janela = Window.partitionBy("file_hash").orderBy("modification_time", "file_path")
    lote_unico = (
        lote.withColumn("_rn", F.row_number().over(janela)).where("_rn = 1").drop("_rn")
    )
    nome_view = f"lote_bronze_{batch_id}"
    lote_unico.createOrReplaceTempView(nome_view)
    lote.sparkSession.sql(
        f"""
        MERGE INTO {TABELA_BRONZE} AS alvo
        USING {nome_view} AS origem
          ON alvo.file_hash = origem.file_hash
        WHEN NOT MATCHED THEN INSERT *
        """
    )


query = (
    stream.writeStream.foreachBatch(upsert_bronze)
    .option("checkpointLocation", CHECKPOINT)
    .trigger(availableNow=True)
    .queryName("ingestao_cupons_bronze")
    .start()
)
query.awaitTermination()

# COMMAND ----------

resumo = spark.sql(
    f"""
    SELECT count(*)                AS total_arquivos,
           max(ingested_at)        AS ultima_ingestao,
           round(sum(file_size) / 1024 / 1024, 2) AS tamanho_mb
    FROM {TABELA_BRONZE}
    """
)
display(resumo)
