# Databricks notebook source
# MAGIC %md
# MAGIC # 03a · Fornecedores e dicionário de produtos (Silver)
# MAGIC
# MAGIC A IA lê o mesmo estabelecimento e o mesmo produto de jeitos diferentes em cada cupom
# MAGIC ("UMB" e "VMB SUPERMERCADOS", "CENOURA" e "CENDURA", CNPJ com um dígito a mais...). Este notebook
# MAGIC cria as referências que a Gold usa para juntar tudo:
# MAGIC
# MAGIC | Objeto | Conteúdo |
# MAGIC |---|---|
# MAGIC | `silver.fornecedores` | Dados públicos da Receita (BrasilAPI) de cada CNPJ, consultados uma única vez |
# MAGIC | `silver.vw_fornecedores` | Um fornecedor por CNPJ, com o nome de exibição (ajuste manual > nome fantasia > razão social > nome mais lido nos cupons) |
# MAGIC | `silver.vw_itens_produto` | A chave de produto de cada item lido |
# MAGIC | `silver.produtos_dicionario` | Um produto por chave, com o nome canônico (ajuste manual > nome mais frequente) |
# MAGIC | `silver.vw_produtos_sugestoes` | Pares de produtos com nomes parecidos, para revisar (usa `ai_similarity` só quando consultada) |
# MAGIC
# MAGIC **Chave do produto**, na ordem:
# MAGIC 1. `GTIN:` código de barras válido (EAN/UPC), igual em qualquer loja. Um código lido pela metade
# MAGIC    (`891025123064`) é ligado ao único código válido já visto que termina com ele (`7891025123064`).
# MAGIC 2. `LOJA:` código interno da loja (3 a 14 dígitos), junto com a raiz do CNPJ da rede.
# MAGIC 3. `DESC:` a descrição limpa, quando não há código.
# MAGIC
# MAGIC A consulta à BrasilAPI pode ser desligada com o parâmetro `consultar_brasilapi = false`. Se a API falhar,
# MAGIC o pipeline segue com o nome lido nos cupons e tenta de novo na próxima execução.

# COMMAND ----------

import time
from datetime import datetime, timezone

import requests
from pyspark.sql.types import IntegerType, StringType, StructField, StructType, TimestampType

dbutils.widgets.text("catalog", "cupons_fiscais_databricks")
dbutils.widgets.dropdown("consultar_brasilapi", "true", ["true", "false"])

catalog = dbutils.widgets.get("catalog").strip()
consultar_brasilapi = dbutils.widgets.get("consultar_brasilapi").strip().lower() == "true"

spark.sql(f"USE CATALOG `{catalog}`")

URL_BRASILAPI = "https://brasilapi.com.br/api/cnpj/v1/{cnpj}"
MAX_CONSULTAS_POR_EXECUCAO = 30   # a BrasilAPI é gratuita: poucas consultas por execução, com pausa entre elas
PAUSA_SEGUNDOS = 1.0
MAX_TENTATIVAS = 10               # depois disso o CNPJ com erro deixa de ser consultado

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Fornecedores: consulta à BrasilAPI
# MAGIC Consulta os CNPJs (já corrigidos por `silver.cnpj_do_cupom`) que ainda não têm cadastro, e os que deram
# MAGIC erro antes. CNPJ alfanumérico ainda pode não ser aceito pela API: nesse caso fica com o nome do cupom.

# COMMAND ----------

pendentes = [
    r.cnpj
    for r in spark.sql(f"""
        SELECT DISTINCT silver.cnpj_do_cupom(c.cnpj_emitente, c.chave_acesso) AS cnpj
        FROM silver.cupons_cabecalho c
        WHERE silver.cnpj_do_cupom(c.cnpj_emitente, c.chave_acesso) IS NOT NULL
        EXCEPT
        SELECT cnpj FROM silver.fornecedores
        WHERE status_consulta IN ('OK', 'NAO_ENCONTRADO') OR tentativas >= {MAX_TENTATIVAS}
        ORDER BY cnpj
    """).collect()
]
print(f"CNPJs sem cadastro: {len(pendentes)}")


def consultar(sessao: requests.Session, cnpj: str) -> dict:
    """Uma linha de silver.fornecedores. Nunca lança exceção: falhas viram status ERRO."""
    linha = {"cnpj": cnpj, "cnpj_raiz": cnpj[:8], "consultado_em": datetime.now(timezone.utc)}
    for tentativa in range(3):
        try:
            resposta = sessao.get(URL_BRASILAPI.format(cnpj=cnpj), timeout=20)
        except requests.RequestException as erro:
            linha.update(status_consulta="ERRO", mensagem_erro=f"{type(erro).__name__}: {erro}"[:500])
            time.sleep(2 * (tentativa + 1))
            continue
        if resposta.status_code == 200:
            d = resposta.json()
            texto = lambda chave: (str(d.get(chave)).strip() or None) if d.get(chave) is not None else None
            # Só dados da empresa: qsa (sócios), e-mail e telefone ficam de fora de propósito
            linha.update(
                razao_social=texto("razao_social"),
                nome_fantasia=texto("nome_fantasia"),
                municipio=texto("municipio"),
                uf=texto("uf"),
                cnae_fiscal=texto("cnae_fiscal"),
                cnae_descricao=texto("cnae_fiscal_descricao"),
                situacao_cadastral=texto("descricao_situacao_cadastral"),
                matriz_filial=texto("descricao_identificador_matriz_filial"),
                status_consulta="OK",
                mensagem_erro=None,
            )
            return linha
        if resposta.status_code == 404:
            linha.update(status_consulta="NAO_ENCONTRADO", mensagem_erro="CNPJ não encontrado na BrasilAPI")
            return linha
        linha.update(status_consulta="ERRO", mensagem_erro=f"HTTP {resposta.status_code}: {resposta.text[:300]}")
        if resposta.status_code not in (429, 500, 502, 503, 504):
            return linha
        time.sleep(3 * (tentativa + 1))
    return linha


resultados = []
if not consultar_brasilapi:
    print("Consulta à BrasilAPI desligada (consultar_brasilapi = false): os nomes vêm dos cupons.")
elif pendentes:
    sessao = requests.Session()
    sessao.headers["User-Agent"] = "cupons-fiscais-databricks (pipeline de financas pessoais)"
    for cnpj in pendentes[:MAX_CONSULTAS_POR_EXECUCAO]:
        resultados.append(consultar(sessao, cnpj))
        time.sleep(PAUSA_SEGUNDOS)

# COMMAND ----------

ESQUEMA_FORNECEDORES = StructType([
    StructField("cnpj", StringType(), False),
    StructField("cnpj_raiz", StringType()),
    StructField("razao_social", StringType()),
    StructField("nome_fantasia", StringType()),
    StructField("municipio", StringType()),
    StructField("uf", StringType()),
    StructField("cnae_fiscal", StringType()),
    StructField("cnae_descricao", StringType()),
    StructField("situacao_cadastral", StringType()),
    StructField("matriz_filial", StringType()),
    StructField("status_consulta", StringType()),
    StructField("mensagem_erro", StringType()),
    StructField("tentativas", IntegerType()),
    StructField("consultado_em", TimestampType()),
])

if resultados:
    linhas = [{**{c.name: None for c in ESQUEMA_FORNECEDORES}, **r, "tentativas": 1} for r in resultados]
    spark.createDataFrame(linhas, ESQUEMA_FORNECEDORES).createOrReplaceTempView("consultas_brasilapi")
    # Um erro nunca apaga um cadastro que já estava OK
    spark.sql("""
        MERGE INTO silver.fornecedores f
        USING consultas_brasilapi n ON f.cnpj = n.cnpj
        WHEN MATCHED AND n.status_consulta = 'ERRO' THEN UPDATE SET
          f.status_consulta = CASE WHEN f.status_consulta = 'OK' THEN 'OK' ELSE 'ERRO' END,
          f.mensagem_erro   = n.mensagem_erro,
          f.tentativas      = coalesce(f.tentativas, 0) + 1,
          f.consultado_em   = n.consultado_em
        WHEN MATCHED THEN UPDATE SET
          f.cnpj_raiz = n.cnpj_raiz, f.razao_social = n.razao_social, f.nome_fantasia = n.nome_fantasia,
          f.municipio = n.municipio, f.uf = n.uf, f.cnae_fiscal = n.cnae_fiscal, f.cnae_descricao = n.cnae_descricao,
          f.situacao_cadastral = n.situacao_cadastral, f.matriz_filial = n.matriz_filial,
          f.status_consulta = n.status_consulta, f.mensagem_erro = n.mensagem_erro,
          f.tentativas = coalesce(f.tentativas, 0) + 1, f.consultado_em = n.consultado_em
        WHEN NOT MATCHED THEN INSERT *
    """)

for r in resultados:
    print(f"{r['cnpj']}: {r['status_consulta']} · {r.get('razao_social') or r.get('mensagem_erro')}")
if len(pendentes) > len(resultados) and consultar_brasilapi:
    print(f"{len(pendentes) - len(resultados)} CNPJ(s) ficam para a próxima execução.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Fornecedores: nome de exibição
# MAGIC Todo CNPJ dos cupons aparece aqui, tenha ou não cadastro na Receita. O nome de exibição vem do ajuste
# MAGIC manual, do nome fantasia, da razão social (sem LTDA, S.A. etc.) ou, por último, do nome mais lido nos cupons.

# COMMAND ----------

spark.sql("""
CREATE OR REPLACE VIEW silver.vw_fornecedores
COMMENT 'Um fornecedor por CNPJ (corrigido), com o nome de exibição e os dados da Receita'
AS
WITH cupons AS (
  SELECT silver.cnpj_do_cupom(cnpj_emitente, chave_acesso)          AS cnpj,
         nullif(upper(trim(nome_estabelecimento)), '')               AS nome,
         processado_em
  FROM silver.cupons_cabecalho
  WHERE status_extracao = 'OK'
),
nomes AS (
  SELECT cnpj, nome, count(*) AS vezes, max(processado_em) AS ultima
  FROM cupons
  WHERE cnpj IS NOT NULL AND nome IS NOT NULL
  GROUP BY ALL
),
por_cnpj AS (
  SELECT cnpj,
         max_by(nome, struct(vezes, length(nome), ultima)) AS nome_cupom,
         array_sort(collect_set(nome))                     AS nomes_lidos
  FROM nomes
  GROUP BY cnpj
),
todos AS (
  SELECT DISTINCT cnpj FROM cupons WHERE cnpj IS NOT NULL
),
manual AS (
  SELECT cnpj, max_by(nome_exibicao, criado_em) AS nome_exibicao
  FROM silver.fornecedores_ajuste_manual
  GROUP BY cnpj
),
base AS (
  SELECT t.cnpj,
         substr(t.cnpj, 1, 8)                                                         AS cnpj_raiz,
         nullif(upper(trim(m.nome_exibicao)), '')                                     AS nome_manual,
         nullif(upper(trim(f.nome_fantasia)), '')                                     AS nome_fantasia,
         nullif(trim(regexp_replace(regexp_replace(upper(f.razao_social),
                 '[\\\\s,.-]+(LTDA|S\\\\.?/?A|EIRELI|ME|EPP)\\\\.?$', ''),
                 '\\\\s+-\\\\s+', ' ')), '')                                             AS nome_razao,
         p.nome_cupom,
         p.nomes_lidos,
         f.razao_social, f.municipio, f.uf, f.cnae_fiscal, f.cnae_descricao,
         f.situacao_cadastral, f.matriz_filial, f.status_consulta, f.consultado_em
  FROM todos t
  LEFT JOIN silver.fornecedores f USING (cnpj)
  LEFT JOIN por_cnpj p USING (cnpj)
  LEFT JOIN manual m USING (cnpj)
)
SELECT
  cnpj,
  cnpj_raiz,
  coalesce(nome_manual, nome_fantasia, nome_razao, nome_cupom, 'NÃO IDENTIFICADO')   AS nome_exibicao,
  CASE WHEN nome_manual   IS NOT NULL THEN 'MANUAL'
       WHEN nome_fantasia IS NOT NULL THEN 'RECEITA_NOME_FANTASIA'
       WHEN nome_razao    IS NOT NULL THEN 'RECEITA_RAZAO_SOCIAL'
       WHEN nome_cupom    IS NOT NULL THEN 'CUPOM'
       ELSE 'NENHUM' END                                                              AS origem_nome,
  razao_social,
  nome_fantasia,
  municipio,
  uf,
  cnae_fiscal,
  cnae_descricao,
  situacao_cadastral,
  matriz_filial,
  nome_cupom,
  nomes_lidos,
  status_consulta,
  consultado_em
FROM base
""")

display(spark.sql("SELECT cnpj, nome_exibicao, origem_nome, nomes_lidos FROM silver.vw_fornecedores ORDER BY cnpj"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Dicionário de produtos

# COMMAND ----------

spark.sql("""
CREATE OR REPLACE VIEW silver.vw_itens_produto
COMMENT 'Chave de produto (GTIN, código da loja ou descrição) de cada item lido'
AS
WITH itens AS (
  SELECT i.file_hash,
         i.numero_item,
         i.descricao_produto,
         i.processado_em,
         silver.cnpj_do_cupom(c.cnpj_emitente, c.chave_acesso)                         AS cnpj,
         regexp_replace(coalesce(i.codigo_produto, ''), '[^0-9]', '')                    AS codigo,
         silver.limpar_descricao(coalesce(i.descricao_normalizada, i.descricao_produto)) AS descricao_limpa
  FROM silver.cupons_itens i
  JOIN silver.cupons_cabecalho c USING (file_hash)
),
classificados AS (
  SELECT *,
         -- GTIN-13 começado em 2 é de circulação restrita (peso/preço da própria loja): não identifica o produto
         silver.gtin_valido(codigo) AND NOT (length(codigo) = 13 AND codigo LIKE '2%') AS gtin_ok
  FROM itens
),
gtins AS (
  SELECT DISTINCT lpad(codigo, 14, '0') AS gtin14, codigo
  FROM classificados
  WHERE gtin_ok AND length(codigo) >= 13
),
-- Código lido pela metade: o único GTIN de 13/14 dígitos já visto que termina com ele
parciais AS (
  SELECT c.codigo, min(g.gtin14) AS gtin14
  FROM (SELECT DISTINCT codigo FROM classificados WHERE length(codigo) BETWEEN 8 AND 12) c
  JOIN gtins g ON g.codigo LIKE concat('%', c.codigo) AND g.codigo <> c.codigo
  GROUP BY c.codigo
  HAVING count(DISTINCT g.gtin14) = 1
)
SELECT
  i.file_hash,
  i.numero_item,
  i.cnpj,
  i.codigo,
  i.descricao_produto,
  i.descricao_limpa,
  i.processado_em,
  CASE
    WHEN p.gtin14 IS NOT NULL                       THEN concat('GTIN:', p.gtin14)
    WHEN i.gtin_ok                                  THEN concat('GTIN:', lpad(i.codigo, 14, '0'))
    WHEN length(i.codigo) BETWEEN 3 AND 14
     AND i.cnpj IS NOT NULL                         THEN concat('LOJA:', substr(i.cnpj, 1, 8), ':', i.codigo)
    WHEN i.descricao_limpa IS NOT NULL              THEN concat('DESC:', i.descricao_limpa)
    ELSE concat('ITEM:', i.file_hash, ':', i.numero_item)
  END AS chave_produto
FROM classificados i
LEFT JOIN parciais p ON p.codigo = i.codigo
""")

# COMMAND ----------

# Recriada a cada execução: o nome canônico muda sozinho quando aparece uma leitura mais frequente.
# Ajustes manuais ficam em silver.produtos_ajuste_manual e valem por chave_produto ou por produto_auto.
spark.sql("""
CREATE OR REPLACE TABLE silver.produtos_dicionario
COMMENT 'Dicionário de produtos: um nome canônico por chave (GTIN, código da loja ou descrição)'
AS
WITH nomes AS (
  SELECT chave_produto, descricao_limpa, count(*) AS vezes, max(processado_em) AS ultima
  FROM silver.vw_itens_produto
  WHERE descricao_limpa IS NOT NULL
  GROUP BY ALL
),
auto AS (
  SELECT chave_produto,
         -- o nome mais lido; no empate, o mais completo e depois o mais recente
         max_by(descricao_limpa, struct(vezes, length(descricao_limpa), ultima)) AS produto_auto
  FROM nomes
  GROUP BY chave_produto
),
itens AS (
  SELECT chave_produto,
         count(*)                                  AS qtd_itens,
         array_sort(collect_set(descricao_produto)) AS descricoes_lidas,
         max(processado_em)                        AS ultimo_processamento
  FROM silver.vw_itens_produto
  GROUP BY chave_produto
),
manual AS (
  SELECT de, max_by(upper(trim(para)), criado_em) AS para
  FROM silver.produtos_ajuste_manual
  GROUP BY de
)
SELECT
  i.chave_produto,
  split_part(i.chave_produto, ':', 1)                                    AS tipo_chave,
  a.produto_auto,
  coalesce(mc.para, ma.para, a.produto_auto, i.descricoes_lidas[0])      AS produto_canonico,
  (mc.para IS NOT NULL OR ma.para IS NOT NULL)                           AS ajustado_manualmente,
  i.descricoes_lidas,
  i.qtd_itens,
  i.ultimo_processamento,
  current_timestamp()                                                    AS atualizado_em
FROM itens i
LEFT JOIN auto a USING (chave_produto)
LEFT JOIN manual mc ON mc.de = i.chave_produto
LEFT JOIN manual ma ON ma.de = a.produto_auto
""")

# COMMAND ----------

# Sob demanda: ai_similarity só roda quando alguém consulta a view (nunca no job).
# Compara só nomes cuja primeira palavra é igual ou difere em 1 letra, para não comparar tudo com tudo.
spark.sql("""
CREATE OR REPLACE VIEW silver.vw_produtos_sugestoes
COMMENT 'Pares de produtos com nomes parecidos para revisar (ai_similarity roda quando a view é consultada)'
AS
WITH p AS (
  SELECT produto_canonico, split_part(produto_canonico, ' ', 1) AS primeira_palavra,
         sum(qtd_itens) AS qtd_itens, array_sort(collect_set(chave_produto)) AS chaves
  FROM silver.produtos_dicionario
  GROUP BY produto_canonico
)
SELECT
  a.produto_canonico                                              AS produto_a,
  b.produto_canonico                                              AS produto_b,
  a.qtd_itens                                                     AS itens_a,
  b.qtd_itens                                                     AS itens_b,
  levenshtein(a.produto_canonico, b.produto_canonico)             AS distancia,
  round(ai_similarity(a.produto_canonico, b.produto_canonico), 3) AS similaridade,
  a.chaves                                                        AS chaves_a,
  b.chaves                                                        AS chaves_b
FROM p a
JOIN p b
  ON a.produto_canonico < b.produto_canonico
 AND levenshtein(a.primeira_palavra, b.primeira_palavra) <= 1
""")

# COMMAND ----------

display(spark.sql("""
    SELECT tipo_chave, count(*) AS chaves, count(DISTINCT produto_canonico) AS produtos, sum(qtd_itens) AS itens
    FROM silver.produtos_dicionario GROUP BY tipo_chave ORDER BY chaves DESC
"""))
