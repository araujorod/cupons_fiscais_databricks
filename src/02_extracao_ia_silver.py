# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Extração com IA → Silver
# MAGIC
# MAGIC Fluxo para cada arquivo **ainda não processado** (anti-join da Bronze com a Silver pelo `file_hash`):
# MAGIC
# MAGIC 1. **OCR / leitura do documento** com `ai_parse_document` (imagem ou PDF → texto).
# MAGIC 2. **Estruturação + categorização** com `ai_query` usando *Structured Outputs*
# MAGIC    (`responseFormat` do tipo `json_schema`, `strict`): cabeçalho + lista de itens + categoria de cada item.
# MAGIC    *Fallback:* se o OCR não devolver texto útil (foto escura, cupom térmico apagado), a própria imagem é
# MAGIC    enviada ao modelo multimodal (`files => content`).
# MAGIC 3. **Validação e qualidade**: tipagem, normalização de CNPJ/chave de acesso e `flag_divergencia_valor`.
# MAGIC 4. **Gravação idempotente** (`MERGE`) em `silver.cupons_itens` e depois em `silver.cupons_cabecalho`.
# MAGIC
# MAGIC **Tratamento de erros:** todo arquivo processado ganha uma linha no cabeçalho com `status_extracao`
# MAGIC (`OK`, `ILEGIVEL`, `ERRO_PARSE`, `ERRO_IA`, `JSON_INVALIDO`). Assim uma imagem ilegível nunca trava o
# MAGIC pipeline e nunca é reprocessada infinitamente. Erros transitórios (`ERRO_IA`, `JSON_INVALIDO`) podem ser
# MAGIC reprocessados rodando com `reprocessar_erros = true`.
# MAGIC
# MAGIC **Custo:** cada chamada de IA é cobrada por token. Os resultados são materializados em tabelas de staging
# MAGIC para que o modelo seja chamado **uma única vez por arquivo** em cada execução.

# COMMAND ----------

import json
import re

dbutils.widgets.text("catalog", "cupons_fiscais_databricks")
dbutils.widgets.text("modelo_ia", "system.ai.llama-4-maverick")
dbutils.widgets.dropdown("reprocessar_erros", "false", ["false", "true"])
dbutils.widgets.text("max_cupons", "200")

catalog = dbutils.widgets.get("catalog").strip()
modelo_ia = dbutils.widgets.get("modelo_ia").strip()
reprocessar_erros = dbutils.widgets.get("reprocessar_erros").strip().lower() == "true"
max_cupons = int(dbutils.widgets.get("max_cupons"))

# O endpoint do ai_query precisa ser um literal SQL: validamos para evitar injeção de SQL
if not re.fullmatch(r"[\w.\-]+", modelo_ia):
    raise ValueError(f"Nome de modelo inválido: {modelo_ia!r}")


def fq(schema: str, objeto: str) -> str:
    """Nome totalmente qualificado com crases (aceita qualquer nome de catálogo)."""
    return f"`{catalog}`.`{schema}`.`{objeto}`"


def sql_lit(texto: str) -> str:
    """Converte uma string Python em literal SQL seguro."""
    return "'" + texto.replace("\\", "\\\\").replace("'", "\\'") + "'"


BRONZE = fq("bronze", "cupons_brutos")
CABECALHO = fq("silver", "cupons_cabecalho")
ITENS = fq("silver", "cupons_itens")
STG_PARSE = fq("silver", "stg_extracao_parse")  # staging: resultado do ai_parse_document
STG_IA = fq("silver", "stg_extracao_ia")  # staging: resposta bruta do ai_query

print(f"Catálogo: {catalog} | Modelo: {modelo_ia} | Reprocessar erros: {reprocessar_erros} | Máx.: {max_cupons}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Schema de saída (JSON Schema) e prompt

# COMMAND ----------

CATEGORIAS = [
    "Alimentação/Mercado",
    "Padaria",
    "Hortifruti",
    "Açougue",
    "Bebidas",
    "Limpeza",
    "Higiene/Farmácia",
    "Combustível",
    "Restaurante/Lanche",
    "Outros",
]


def _texto_ou_nulo(descricao: str) -> dict:
    return {"type": ["string", "null"], "description": descricao}


def _numero_ou_nulo(descricao: str) -> dict:
    return {"type": ["number", "null"], "description": descricao}


SCHEMA_ITEM = {
    "type": "object",
    "properties": {
        "codigo_produto": _texto_ou_nulo("Código do produto (EAN ou código interno)"),
        "descricao_produto": {"type": "string", "description": "Descrição exatamente como impressa"},
        "descricao_normalizada": {"type": "string", "description": "Nome padronizado do produto"},
        "quantidade": _numero_ou_nulo("Quantidade (pode ser fracionada)"),
        "unidade": _texto_ou_nulo("UN, KG, G, LT, ML, PC, CX, PCT, DZ..."),
        "valor_unitario": _numero_ou_nulo("Preço unitário"),
        "valor_total_item": _numero_ou_nulo("Valor total da linha, antes de descontos"),
        "categoria_ia": {"type": "string", "enum": CATEGORIAS},
    },
    "required": [
        "codigo_produto", "descricao_produto", "descricao_normalizada", "quantidade",
        "unidade", "valor_unitario", "valor_total_item", "categoria_ia",
    ],
    "additionalProperties": False,
}

SCHEMA_CUPOM = {
    "type": "object",
    "properties": {
        "legivel": {"type": "boolean", "description": "false se não for um cupom fiscal ou estiver ilegível"},
        "chave_acesso": _texto_ou_nulo("Chave de acesso com 44 dígitos, somente números"),
        "cnpj_emitente": _texto_ou_nulo("CNPJ do estabelecimento emissor"),
        "nome_estabelecimento": _texto_ou_nulo("Razão social ou nome fantasia"),
        "data_emissao": _texto_ou_nulo("Data/hora de emissão no formato AAAA-MM-DD HH:MM:SS"),
        "valor_subtotal": _numero_ou_nulo("Subtotal antes dos descontos"),
        "valor_desconto": _numero_ou_nulo("Total de descontos"),
        "valor_total": _numero_ou_nulo("Valor total a pagar"),
        "forma_pagamento": _texto_ou_nulo("Ex.: Dinheiro, Cartão de Crédito, Cartão de Débito, PIX, Vale Alimentação"),
        "itens": {"type": "array", "items": SCHEMA_ITEM},
    },
    "required": [
        "legivel", "chave_acesso", "cnpj_emitente", "nome_estabelecimento", "data_emissao",
        "valor_subtotal", "valor_desconto", "valor_total", "forma_pagamento", "itens",
    ],
    "additionalProperties": False,
}

RESPONSE_FORMAT = json.dumps(
    {"type": "json_schema", "json_schema": {"name": "cupom_fiscal", "strict": True, "schema": SCHEMA_CUPOM}},
    ensure_ascii=False,
)

# Mesmo schema em DDL, para o from_json
DDL_CUPOM = (
    "legivel BOOLEAN, chave_acesso STRING, cnpj_emitente STRING, nome_estabelecimento STRING, "
    "data_emissao STRING, valor_subtotal DOUBLE, valor_desconto DOUBLE, valor_total DOUBLE, "
    "forma_pagamento STRING, itens ARRAY<STRUCT<codigo_produto: STRING, descricao_produto: STRING, "
    "descricao_normalizada: STRING, quantidade: DOUBLE, unidade: STRING, valor_unitario: DOUBLE, "
    "valor_total_item: DOUBLE, categoria_ia: STRING>>"
)

REGRAS = f"""Você é um especialista em cupons fiscais brasileiros (NFC-e, CF-e SAT e cupom fiscal ECF).
Extraia os dados do cupom e responda SOMENTE com o JSON no schema fornecido.

Regras:
- No cupom os valores usam vírgula decimal (ex.: 1.234,56). Devolva números JSON com ponto (1234.56).
- DATAS: cupons brasileiros imprimem datas como DD/MM/AA ou DD/MM/AAAA (dia primeiro, depois mês, depois ano). Ex.: 13/12/26 = 13 de dezembro de 2026, NUNCA 2013. Prefira a data completa (com ano de 4 dígitos) da linha da NFC-e/SAT ou da autorização no rodapé, quando existir.
- data_emissao no formato AAAA-MM-DD HH:MM:SS.
- chave_acesso: 44 dígitos, normalmente impressa em blocos de 4 perto do QR Code. Devolva só os números; use null se não estiver completa e legível.
- cnpj_emitente: CNPJ do estabelecimento emissor (nunca o CPF do consumidor).
- As linhas de item costumam seguir o padrão: Nº CÓDIGO DESCRIÇÃO QTD UN x VL.UNIT VL.TOTAL. Inclua TODOS os itens, na ordem do cupom.
- valor_total_item é o valor impresso na linha do item (antes de descontos). Descontos de item ou do cupom vão somados em valor_desconto.
- Linhas "DESCONTO", "ACRESCIMO" ou "-x%  R$ -0,40" logo abaixo de um produto NÃO são itens: são o desconto daquele produto (o valor seguinte na linha costuma ser o valor líquido). Não as transforme em itens e não repita o produto por causa delas.
- Produtos iguais comprados em linhas separadas (ex.: 4 iogurtes em 4 linhas) são itens separados: inclua uma entrada por linha impressa, nem mais nem menos.
- Use a linha "Qtde. total de itens" e "Valor a pagar"/"Você economizou" do cupom para conferir: a quantidade de itens extraídos deve bater com a quantidade impressa, e soma dos itens - descontos deve bater com o total.
- Itens cancelados não devem ser incluídos.
- quantidade pode ser fracionada (ex.: 0,456 KG). unidade sempre em maiúsculas.
- descricao_normalizada: nome do produto por extenso, sem abreviações, em MAIÚSCULAS e sem acentos, no padrão TIPO + VARIANTE + TAMANHO + MARCA (se identificável). Ex.: "ARROZ BRANCO TIPO 1 5KG CAMIL". Use sempre o mesmo padrão para o mesmo produto.
- categoria_ia: escolha a categoria mais adequada entre: {", ".join(CATEGORIAS)}. Em posto de combustível use Combustível; refeições e lanches prontos use Restaurante/Lanche.
- Se o conteúdo não for um cupom fiscal ou estiver ilegível, devolva legivel=false, itens=[] e os demais campos null.
- Nunca invente valores: informação ausente vira null."""

PROMPT_TEXTO = REGRAS + (
    "\n\nA imagem anexada (quando houver) é a foto original do cupom: use-a para tirar dúvidas, pois o OCR "
    "abaixo pode ter colunas desalinhadas ou caracteres trocados.\n\nTEXTO EXTRAÍDO DO CUPOM (OCR):\n"
)
PROMPT_IMAGEM = REGRAS + "\n\nA imagem anexada é a foto do cupom fiscal."

AI_QUERY_OPCOES = (
    f"responseFormat => {sql_lit(RESPONSE_FORMAT)}, "
    "failOnError => false, "
    "modelParameters => named_struct('temperature', CAST(0.0 AS DOUBLE), 'max_tokens', 8000)"
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Seleção dos arquivos pendentes (LEFT ANTI JOIN pelo `file_hash`)

# COMMAND ----------

# Status que podem ser reprocessados sob demanda (falhas potencialmente transitórias)
status_reprocessaveis = "('ERRO_IA', 'JSON_INVALIDO')" if reprocessar_erros else "('__nenhum__')"

pendentes = spark.sql(
    f"""
    SELECT b.file_hash, b.file_path, b.file_name, b.content
    FROM {BRONZE} b
    LEFT ANTI JOIN (
        SELECT file_hash FROM {CABECALHO}
        WHERE status_extracao NOT IN {status_reprocessaveis}
    ) s
      ON b.file_hash = s.file_hash
    ORDER BY b.ingested_at
    LIMIT {max_cupons}
    """
)
pendentes.createOrReplaceTempView("pendentes")

qtd_pendentes = pendentes.count()
print(f"Arquivos pendentes nesta execução: {qtd_pendentes}")
if qtd_pendentes == 0:
    dbutils.notebook.exit("Nada a processar")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. OCR com `ai_parse_document` (materializado em staging)

# COMMAND ----------

SQL_PARSE = f"""
    CREATE OR REPLACE TABLE {STG_PARSE} AS
    WITH parse AS (
      SELECT file_hash, file_path, file_name,
             CASE WHEN lower(file_name) RLIKE '\\\\.pdf$' THEN 'pdf' ELSE 'imagem' END AS tipo_arquivo,
             ai_parse_document(content, map('version', '2.0', 'descriptionElementTypes', '')) AS parsed
      FROM pendentes
    )
    SELECT file_hash, file_path, file_name, tipo_arquivo,
           -- concatena o conteúdo de todos os elementos (textos, tabelas...) reconhecidos
           concat_ws('\\n', transform(
               variant_get(parsed, '$.document.elements', 'ARRAY<VARIANT>'),
               e -> variant_get(e, '$.content', 'STRING'))) AS texto_ocr,
           CASE WHEN parsed IS NULL THEN 'ai_parse_document retornou NULL'
                ELSE nullif(nullif(to_json(parsed:error_status), '[]'), 'null')
           END AS erro_parse,
           current_timestamp() AS parse_em
    FROM parse
    """

# Contorno: se o ai_parse_document estiver BLOQUEADO no workspace (PERMISSION_DENIED,
# "Access to this model is disabled"), o OCR fica vazio e as fotos seguem pelo caminho
# multimodal IMAGEM_SEM_OCR (ai_query com files => content). PDFs terminam como ERRO_PARSE.
# Qualquer outro erro (instabilidade, timeout...) continua falhando o job: o retry da task e a
# próxima execução tentam de novo com OCR, em vez de degradar a leitura sem necessidade.
MARCA_SEM_OCR = "ai_parse_document indisponível"
SINAIS_BLOQUEIO = ("PERMISSION_DENIED", "disabled for your workspace")

try:
    spark.sql(SQL_PARSE)
except Exception as e:  # noqa: BLE001
    if not any(sinal in str(e) for sinal in SINAIS_BLOQUEIO):
        raise
    msg_erro = next((linha for linha in str(e).splitlines() if "PERMISSION_DENIED" in linha), str(e))[:500]
    print(f"AVISO: ai_parse_document indisponível; usando somente leitura multimodal. Erro: {msg_erro}")
    spark.sql(
        f"""
        CREATE OR REPLACE TABLE {STG_PARSE} AS
        SELECT file_hash, file_path, file_name,
               CASE WHEN lower(file_name) RLIKE '\\\\.pdf$' THEN 'pdf' ELSE 'imagem' END AS tipo_arquivo,
               CAST(NULL AS STRING) AS texto_ocr,
               {sql_lit(MARCA_SEM_OCR + ': ' + msg_erro)} AS erro_parse,
               current_timestamp() AS parse_em
        FROM pendentes
        """
    )
display(spark.sql(f"SELECT file_name, tipo_arquivo, length(texto_ocr) AS caracteres, erro_parse FROM {STG_PARSE}"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Estruturação com `ai_query` + Structured Outputs
# MAGIC - `TEXTO+IMAGEM`: foto com OCR de pelo menos 50 caracteres → texto **e** foto vão para o modelo,
# MAGIC   que usa a imagem para corrigir colunas desalinhadas ou caracteres trocados pelo OCR.
# MAGIC - `TEXTO`: PDF com texto → só o texto vai para o modelo.
# MAGIC - `IMAGEM`: OCR vazio/curto em foto → a própria imagem vai para o modelo multimodal.
# MAGIC - `IMAGEM_SEM_OCR`: mesmo caminho, mas porque o `ai_parse_document` está bloqueado no workspace
# MAGIC   (modo degradado; aparece como aviso nos testes de qualidade e no e-mail de leitura).
# MAGIC - `NENHUM`: PDF sem texto aproveitável → não chama a IA (marcado como `ERRO_PARSE`/`ILEGIVEL`).

# COMMAND ----------

MIN_CARACTERES_OCR = 50

spark.sql(
    f"""
    CREATE OR REPLACE TABLE {STG_IA} AS
    -- (a) caminho principal em fotos: texto do OCR + a própria foto (o modelo confere um com o outro)
    SELECT p.file_hash, 'TEXTO+IMAGEM' AS metodo_extracao,
           ai_query('{modelo_ia}', concat({sql_lit(PROMPT_TEXTO)}, p.texto_ocr),
                    files => b.content, {AI_QUERY_OPCOES}) AS resposta
    FROM {STG_PARSE} p
    JOIN pendentes b ON b.file_hash = p.file_hash
    WHERE length(trim(coalesce(p.texto_ocr, ''))) >= {MIN_CARACTERES_OCR}
      AND p.tipo_arquivo = 'imagem'

    UNION ALL

    -- (a') PDFs com texto: somente o texto (o modelo multimodal não recebe PDF como imagem)
    SELECT file_hash, 'TEXTO' AS metodo_extracao,
           ai_query('{modelo_ia}', concat({sql_lit(PROMPT_TEXTO)}, texto_ocr), {AI_QUERY_OPCOES}) AS resposta
    FROM {STG_PARSE}
    WHERE length(trim(coalesce(texto_ocr, ''))) >= {MIN_CARACTERES_OCR}
      AND tipo_arquivo = 'pdf'

    UNION ALL

    -- (b) fallback multimodal: a foto vai direto para o modelo
    SELECT p.file_hash,
           CASE WHEN p.erro_parse LIKE '{MARCA_SEM_OCR}%' THEN 'IMAGEM_SEM_OCR' ELSE 'IMAGEM' END AS metodo_extracao,
           ai_query('{modelo_ia}', {sql_lit(PROMPT_IMAGEM)}, files => b.content, {AI_QUERY_OPCOES}) AS resposta
    FROM {STG_PARSE} p
    JOIN pendentes b ON b.file_hash = p.file_hash
    WHERE length(trim(coalesce(p.texto_ocr, ''))) < {MIN_CARACTERES_OCR}
      AND p.tipo_arquivo = 'imagem'

    UNION ALL

    -- (c) sem texto e sem possibilidade de fallback (PDF): não chama a IA
    SELECT file_hash, 'NENHUM' AS metodo_extracao,
           CAST(NULL AS STRUCT<result: STRING, errorMessage: STRING>) AS resposta
    FROM {STG_PARSE}
    WHERE length(trim(coalesce(texto_ocr, ''))) < {MIN_CARACTERES_OCR}
      AND tipo_arquivo = 'pdf'
    """
)
display(spark.sql(f"SELECT metodo_extracao, count(*) AS qtd, count(resposta.errorMessage) AS erros FROM {STG_IA} GROUP BY ALL"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Validação, tipagem e status de qualidade

# COMMAND ----------

spark.sql(
    f"""
    CREATE OR REPLACE TEMP VIEW extracao AS
    SELECT p.file_hash, p.file_path, p.file_name, p.texto_ocr, p.erro_parse,
           i.metodo_extracao,
           i.resposta.result       AS resposta_ia,
           i.resposta.errorMessage AS erro_ia,
           from_json(i.resposta.result, '{DDL_CUPOM}') AS j
    FROM {STG_PARSE} p
    JOIN {STG_IA} i USING (file_hash)
    """
)

spark.sql(
    """
    CREATE OR REPLACE TEMP VIEW extracao_status AS
    SELECT *,
      CASE
        WHEN metodo_extracao = 'NENHUM'
             THEN CASE WHEN erro_parse IS NOT NULL THEN 'ERRO_PARSE' ELSE 'ILEGIVEL' END
        WHEN erro_ia IS NOT NULL THEN 'ERRO_IA'
        WHEN resposta_ia IS NULL OR try_parse_json(resposta_ia) IS NULL OR j.legivel IS NULL THEN 'JSON_INVALIDO'
        WHEN NOT j.legivel OR (coalesce(size(j.itens), 0) = 0 AND j.valor_total IS NULL) THEN 'ILEGIVEL'
        ELSE 'OK'
      END AS status_extracao
    FROM extracao
    """
)

# Itens: somente de cupons com status OK. Valores numéricos arredondados e tipados.
spark.sql(
    f"""
    CREATE OR REPLACE TEMP VIEW itens_novos AS
    SELECT file_hash,
           CAST(pos + 1 AS INT)                                            AS numero_item,
           nullif(trim(item.codigo_produto), '')                           AS codigo_produto,
           nullif(trim(item.descricao_produto), '')                        AS descricao_produto,
           upper(nullif(trim(item.descricao_normalizada), ''))             AS descricao_normalizada,
           CAST(round(item.quantidade, 3) AS DECIMAL(12,3))                AS quantidade,
           upper(nullif(trim(item.unidade), ''))                           AS unidade,
           CAST(round(item.valor_unitario, 3) AS DECIMAL(12,3))            AS valor_unitario,
           CAST(round(item.valor_total_item, 2) AS DECIMAL(12,2))          AS valor_total_item,
           CASE WHEN item.categoria_ia IN ({", ".join(sql_lit(c) for c in CATEGORIAS)})
                THEN item.categoria_ia ELSE 'Outros' END                   AS categoria_ia,
           current_timestamp()                                             AS processado_em
    FROM extracao_status
    LATERAL VIEW posexplode(j.itens) x AS pos, item
    WHERE status_extracao = 'OK'
    """
)

spark.sql(
    """
    CREATE OR REPLACE TEMP VIEW cabecalho_novo AS
    WITH soma AS (
      SELECT file_hash, count(*) AS qtd_itens, sum(valor_total_item) AS soma_itens
      FROM itens_novos GROUP BY file_hash
    ),
    base AS (
      SELECT e.*,
        -- chave de acesso: apenas dígitos e exatamente 44
        CASE WHEN regexp_replace(j.chave_acesso, '[^0-9]', '') RLIKE '^[0-9]{44}$'
             THEN regexp_replace(j.chave_acesso, '[^0-9]', '') END       AS chave_acesso_ok,
        nullif(regexp_replace(j.cnpj_emitente, '[^0-9]', ''), '')        AS cnpj_ok,
        -- Data plausível: NFC-e/SAT só existem a partir de ~2015 e o cupom não pode ser do futuro.
        -- Datas fora disso (ex.: 13/12/26 lido como 2013-12-26) viram NULL em vez de poluir a Gold.
        coalesce(
          try_to_timestamp(j.data_emissao, 'yyyy-MM-dd HH:mm:ss'),
          try_to_timestamp(j.data_emissao, "yyyy-MM-dd'T'HH:mm:ss"),
          try_to_timestamp(j.data_emissao, 'yyyy-MM-dd HH:mm'),
          try_to_timestamp(j.data_emissao, 'dd/MM/yyyy HH:mm:ss'),
          try_to_timestamp(j.data_emissao, 'dd/MM/yyyy HH:mm'),
          try_to_timestamp(j.data_emissao, 'yyyy-MM-dd'),
          try_to_timestamp(j.data_emissao, 'dd/MM/yyyy')
        )                                                                AS data_emissao_ok
      FROM extracao_status e
    )
    SELECT b.file_hash, b.file_path, b.file_name,
           b.chave_acesso_ok                                         AS chave_acesso,
           b.cnpj_ok                                                 AS cnpj_emitente,
           nullif(trim(b.j.nome_estabelecimento), '')                AS nome_estabelecimento,
           CASE WHEN b.data_emissao_ok >= TIMESTAMP '2015-01-01'
                 AND b.data_emissao_ok <= current_timestamp() + INTERVAL 1 DAY
                THEN b.data_emissao_ok END                           AS data_emissao,
           CAST(round(b.j.valor_subtotal, 2) AS DECIMAL(12,2))       AS valor_subtotal,
           CAST(round(CASE WHEN b.status_extracao = 'OK' THEN coalesce(b.j.valor_desconto, 0)
                           ELSE b.j.valor_desconto END, 2) AS DECIMAL(12,2)) AS valor_desconto,
           CAST(round(b.j.valor_total, 2) AS DECIMAL(12,2))          AS valor_total,
           nullif(trim(b.j.forma_pagamento), '')                     AS forma_pagamento,
           CAST(coalesce(s.qtd_itens, 0) AS INT)                     AS qtd_itens,
           CAST(s.soma_itens AS DECIMAL(12,2))                       AS soma_itens,
           -- Qualidade: soma dos itens - descontos deve bater com o total (tolerância R$ 0,05)
           CASE WHEN b.status_extracao = 'OK' THEN
             coalesce(abs(s.soma_itens - coalesce(b.j.valor_desconto, 0) - b.j.valor_total) > 0.05, true)
           END                                                       AS flag_divergencia_valor,
           b.metodo_extracao,
           b.status_extracao,
           CASE b.status_extracao
             WHEN 'ERRO_IA'       THEN b.erro_ia
             WHEN 'ERRO_PARSE'    THEN b.erro_parse
             WHEN 'JSON_INVALIDO' THEN 'Resposta da IA não pôde ser convertida para o schema esperado'
             WHEN 'ILEGIVEL'      THEN coalesce(b.erro_parse, 'Cupom ilegível ou não reconhecido como cupom fiscal')
           END                                                       AS mensagem_erro,
           '{modelo}'                                                AS modelo_ia,
           b.texto_ocr,
           b.resposta_ia,
           current_timestamp()                                       AS processado_em
    FROM base b
    LEFT JOIN soma s USING (file_hash)
    """.replace("{modelo}", modelo_ia)
)

display(spark.sql("SELECT status_extracao, metodo_extracao, count(*) AS qtd FROM cabecalho_novo GROUP BY ALL"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Gravação idempotente
# MAGIC Ordem proposital: **itens primeiro, cabeçalho por último**. O cabeçalho funciona como "marcador de
# MAGIC concluído": se a execução cair no meio, o arquivo continua pendente e é refeito por inteiro na próxima.

# COMMAND ----------

# 5.1 Itens: upsert pela chave (file_hash, numero_item)
spark.sql(
    f"""
    MERGE INTO {ITENS} AS t
    USING itens_novos AS s
      ON t.file_hash = s.file_hash AND t.numero_item = s.numero_item
    WHEN MATCHED THEN UPDATE SET *
    WHEN NOT MATCHED THEN INSERT *
    """
)

# 5.2 Remove itens "órfãos" de arquivos reprocessados (ex.: antes tinha 12 itens, agora 11)
spark.sql(
    f"""
    DELETE FROM {ITENS} AS t
    WHERE t.file_hash IN (SELECT file_hash FROM cabecalho_novo)
      AND NOT EXISTS (
        SELECT 1 FROM itens_novos n
        WHERE n.file_hash = t.file_hash AND n.numero_item = t.numero_item
      )
    """
)

# 5.3 Cabeçalho: upsert pelo file_hash (1 linha por arquivo, inclusive com erro)
spark.sql(
    f"""
    MERGE INTO {CABECALHO} AS t
    USING cabecalho_novo AS s
      ON t.file_hash = s.file_hash
    WHEN MATCHED THEN UPDATE SET *
    WHEN NOT MATCHED THEN INSERT *
    """
)

# COMMAND ----------

display(
    spark.sql(
        f"""
        SELECT status_extracao, count(*) AS cupons,
               sum(CASE WHEN flag_divergencia_valor THEN 1 ELSE 0 END) AS com_divergencia,
               max(processado_em) AS ultimo_processamento
        FROM {CABECALHO}
        GROUP BY status_extracao
        ORDER BY cupons DESC
        """
    )
)
