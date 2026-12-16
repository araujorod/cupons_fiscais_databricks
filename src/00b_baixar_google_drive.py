# Databricks notebook source
# MAGIC %md
# MAGIC # 00b · Google Drive → Volume (100% na nuvem)
# MAGIC
# MAGIC Copia as fotos/PDFs novos da pasta **Cupons** do Google Drive para o Volume `landing.cupons_raw`,
# MAGIC sem depender de nenhum computador ligado.
# MAGIC
# MAGIC - Autenticação: **conta de serviço** do Google, com a chave JSON no Databricks Secrets
# MAGIC   (escopo `cupons_fiscais`, chave `gdrive_service_account`). A pasta do Drive precisa estar
# MAGIC   compartilhada com o e-mail da conta de serviço como **Editor**.
# MAGIC - Só lê a raiz da pasta: a subpasta `Cupons_Lidos` (histórico) fica de fora.
# MAGIC - Idempotente: cada arquivo do Drive (pelo ID) é baixado **uma única vez** (tabela `landing.gdrive_arquivos`).
# MAGIC - Fotos **HEIC** do iPhone (mesmo com extensão `.jpg`) são convertidas para JPEG.
# MAGIC - Se o segredo não existir, a etapa é ignorada e o pipeline segue com o que já estiver no Volume
# MAGIC   (upload manual continua funcionando).
# MAGIC
# MAGIC Depois da leitura pela IA, o notebook `04_arquivar_lidos` move o arquivo no Drive para `Cupons/Cupons_Lidos`.

# COMMAND ----------

# MAGIC %pip install -q google-auth pillow-heif

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

from datetime import datetime, timezone

from gdrive_utils import (
    CHAVE_SECRETS, ESCOPO_SECRETS, baixar, converter_para_jpeg, criar_sessao, eh_heic,
    listar_cupons, localizar_pasta, nome_no_volume,
)

dbutils.widgets.text("catalog", "cupons_fiscais_databricks")
dbutils.widgets.text("gdrive_pasta", "Cupons")
dbutils.widgets.text("gdrive_pasta_id", "")

catalog = dbutils.widgets.get("catalog").strip()
gdrive_pasta = dbutils.widgets.get("gdrive_pasta").strip()
gdrive_pasta_id = dbutils.widgets.get("gdrive_pasta_id").strip()

RAIZ = f"/Volumes/{catalog}/landing/cupons_raw"
CONTROLE = f"`{catalog}`.`landing`.`gdrive_arquivos`"
BRONZE = f"`{catalog}`.`bronze`.`cupons_brutos`"

try:
    chave = dbutils.secrets.get(ESCOPO_SECRETS, CHAVE_SECRETS)
except Exception:
    dbutils.notebook.exit(
        f"Google Drive não configurado (segredo {ESCOPO_SECRETS}/{CHAVE_SECRETS} ausente): etapa ignorada"
    )

sessao = criar_sessao(chave)
pasta_id = gdrive_pasta_id or localizar_pasta(sessao, gdrive_pasta)
print(f"Pasta do Drive: {gdrive_pasta} ({pasta_id})")

# COMMAND ----------

arquivos_drive = listar_cupons(sessao, pasta_id)
ja_baixados = {r.drive_file_id for r in spark.table(CONTROLE).select("drive_file_id").collect()}
novos = [a for a in arquivos_drive if a["id"] not in ja_baixados]
print(f"Arquivos na pasta do Drive: {len(arquivos_drive)} | já baixados antes: {len(arquivos_drive) - len(novos)} | novos: {len(novos)}")
if not novos:
    dbutils.notebook.exit("Nenhum arquivo novo no Google Drive")

# COMMAND ----------

# Nomes já usados (raiz do Volume, Bronze e controle): um nome repetido ganharia o mesmo caminho de um
# arquivo antigo, e o Auto Loader o ignoraria. Nesses casos o nome recebe um sufixo com parte do ID do Drive.
nomes_usados = {f.name.lower() for f in dbutils.fs.ls(RAIZ) if not f.isDir()}
nomes_usados |= {r.file_name.lower() for r in spark.table(BRONZE).select("file_name").collect() if r.file_name}
nomes_usados |= {r.nome_volume.lower() for r in spark.table(CONTROLE).select("nome_volume").collect() if r.nome_volume}

registros = []
for arquivo in novos:
    nome = nome_no_volume(arquivo["name"])
    if nome.lower() in nomes_usados:
        base, _, ext = nome.rpartition(".")
        nome = f"{base} (gd-{arquivo['id'][:6]}).{ext}"
    conteudo = baixar(sessao, arquivo["id"])
    convertido = eh_heic(conteudo)
    if convertido:
        conteudo = converter_para_jpeg(conteudo)
    with open(f"{RAIZ}/{nome}", "wb") as destino:
        destino.write(conteudo)
    nomes_usados.add(nome.lower())
    registros.append((arquivo["id"], arquivo["name"], nome, convertido, datetime.now(timezone.utc)))
    print(f"baixado: {arquivo['name']}  ->  {nome}{'  (HEIC convertido para JPEG)' if convertido else ''}")

# COMMAND ----------

spark.createDataFrame(
    registros,
    "drive_file_id STRING, drive_nome STRING, nome_volume STRING, convertido_heic BOOLEAN, baixado_em TIMESTAMP",
).createOrReplaceTempView("novos_downloads")

spark.sql(
    f"""
    MERGE INTO {CONTROLE} t
    USING novos_downloads s ON t.drive_file_id = s.drive_file_id
    WHEN NOT MATCHED THEN INSERT (drive_file_id, drive_nome, nome_volume, convertido_heic, baixado_em)
      VALUES (s.drive_file_id, s.drive_nome, s.nome_volume, s.convertido_heic, s.baixado_em)
    """
)
print(f"{len(registros)} arquivo(s) copiados do Google Drive para {RAIZ}")
