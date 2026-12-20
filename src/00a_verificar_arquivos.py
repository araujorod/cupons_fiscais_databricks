# Databricks notebook source
# MAGIC %md
# MAGIC # 00a · Há arquivos para ler?
# MAGIC
# MAGIC Primeira tarefa do job. Decide se o restante do pipeline precisa rodar, para que uma execução sem
# MAGIC nada novo termine em segundos, sem ligar OCR, IA, Gold, testes e arquivamento.
# MAGIC
# MAGIC Conta como trabalho pendente:
# MAGIC - **Google Drive**: arquivos aceitos (`jpg`, `jpeg`, `png`, `pdf`, `heic`, `heif`) na raiz da pasta `Cupons`
# MAGIC   que ainda não foram baixados (tabela `landing.gdrive_arquivos`). A subpasta `Cupons_Lidos` fica de fora.
# MAGIC - **Volume**: arquivos aceitos em `landing/cupons_raw` fora de `Cupons_Lidos` (upload manual ou arquivos
# MAGIC   que uma execução anterior não chegou a arquivar).
# MAGIC
# MAGIC O resultado vai para o task value `executar` (`"true"`/`"false"`), lido pela `condition_task`
# MAGIC `tem_arquivos` no `databricks.yml`. Os parâmetros `forcar_execucao = true` ou `reprocessar_erros = true`
# MAGIC sempre liberam a execução. Na dúvida (catálogo ainda não criado, erro ao consultar o Drive), o pipeline roda.

# COMMAND ----------

# MAGIC %pip install -q google-auth

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

import re

from gdrive_utils import CHAVE_SECRETS, ESCOPO_SECRETS, criar_sessao, listar_cupons, localizar_pasta

dbutils.widgets.text("catalog", "cupons_fiscais_databricks")
dbutils.widgets.text("gdrive_pasta", "Cupons")
dbutils.widgets.text("gdrive_pasta_id", "")
dbutils.widgets.dropdown("reprocessar_erros", "false", ["false", "true"])
dbutils.widgets.dropdown("forcar_execucao", "false", ["false", "true"])

catalog = dbutils.widgets.get("catalog").strip()
gdrive_pasta = dbutils.widgets.get("gdrive_pasta").strip()
gdrive_pasta_id = dbutils.widgets.get("gdrive_pasta_id").strip()
reprocessar_erros = dbutils.widgets.get("reprocessar_erros").strip().lower() == "true"
forcar_execucao = dbutils.widgets.get("forcar_execucao").strip().lower() == "true"

RAIZ = f"/Volumes/{catalog}/landing/cupons_raw"
CONTROLE = f"`{catalog}`.`landing`.`gdrive_arquivos`"
# Mesmas extensões aceitas pela ingestão Bronze (01_ingestao_gdrive_bronze)
EXTENSOES_VOLUME = re.compile(r"\.(jpe?g|png|pdf)$", re.IGNORECASE)


def decidir(executar: bool, motivo: str) -> None:
    dbutils.jobs.taskValues.set(key="executar", value="true" if executar else "false")
    dbutils.notebook.exit(f"{'Executar' if executar else 'Pular'} o pipeline: {motivo}")


# COMMAND ----------

if forcar_execucao or reprocessar_erros:
    decidir(True, "execução forçada por parâmetro")

# COMMAND ----------

# Volume: arquivos ainda fora de Cupons_Lidos (inclui subpastas, como a ingestão Bronze)


def pendentes_no_volume(caminho: str) -> list[str]:
    encontrados = []
    for item in dbutils.fs.ls(caminho):
        if item.isDir():
            if item.name.rstrip("/") != "Cupons_Lidos":
                encontrados += pendentes_no_volume(item.path)
        elif EXTENSOES_VOLUME.search(item.name):
            encontrados.append(item.name)
    return encontrados


try:
    no_volume = pendentes_no_volume(RAIZ)
except Exception as erro:  # Volume ainda não existe: primeira execução, o setup precisa rodar
    decidir(True, f"Volume {RAIZ} indisponível ({type(erro).__name__})")

print(f"Arquivos pendentes no Volume: {len(no_volume)}")
if no_volume:
    decidir(True, f"{len(no_volume)} arquivo(s) pendente(s) no Volume")

# COMMAND ----------

# Google Drive: arquivos aceitos na raiz da pasta que ainda não foram baixados
try:
    chave = dbutils.secrets.get(ESCOPO_SECRETS, CHAVE_SECRETS)
except Exception:
    decidir(False, "nada no Volume e Google Drive não configurado")

try:
    sessao = criar_sessao(chave)
    pasta_id = gdrive_pasta_id or localizar_pasta(sessao, gdrive_pasta)
    arquivos_drive = listar_cupons(sessao, pasta_id)
    ja_baixados = {r.drive_file_id for r in spark.table(CONTROLE).select("drive_file_id").collect()}
except Exception as erro:  # na dúvida roda: a tarefa de download mostra o erro de verdade
    decidir(True, f"não foi possível consultar o Google Drive ({type(erro).__name__}: {erro})")

novos = [a["name"] for a in arquivos_drive if a["id"] not in ja_baixados]
print(f"Pasta do Drive: {gdrive_pasta} ({pasta_id}) | arquivos aceitos: {len(arquivos_drive)} | novos: {len(novos)}")
for nome in novos[:20]:
    print(f"  novo: {nome}")

if novos:
    decidir(True, f"{len(novos)} arquivo(s) novo(s) no Google Drive")
decidir(False, "nenhum arquivo novo no Google Drive nem pendente no Volume")
