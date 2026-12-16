-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 03 · Modelagem analítica → Gold
-- MAGIC
-- MAGIC Tabelas otimizadas para **Databricks AI/BI Dashboards** (recriadas a cada execução; o volume de dados
-- MAGIC pessoal é pequeno, então recalcular tudo é barato e garante consistência total com a Silver).
-- MAGIC
-- MAGIC | Objeto | Conteúdo |
-- MAGIC |---|---|
-- MAGIC | `gold.vw_cupons_validos` | Cupons com status OK, sem duplicidade (mesmo cupom fotografado 2x) |
-- MAGIC | `gold.vw_itens_validos` | Itens dos cupons válidos, enriquecidos com data e estabelecimento |
-- MAGIC | `gold.gastos_mensais` | Total gasto, descontos, nº de cupons e ticket médio por mês e estabelecimento |
-- MAGIC | `gold.gastos_por_categoria` | Total e % de participação por categoria e mês |
-- MAGIC | `gold.evolucao_preco_produtos` | Preço unitário mín/médio/máx por produto, estabelecimento e mês (inflação pessoal) |

-- COMMAND ----------

CREATE WIDGET TEXT catalog DEFAULT 'cupons-fiscais-databricks';

-- COMMAND ----------

USE CATALOG IDENTIFIER('`' || :catalog || '`');

-- COMMAND ----------

-- Base: um cupom por chave de acesso. Se a chave não foi lida, o próprio arquivo (hash) é a chave.
-- Em caso de duplicidade, fica o processamento mais recente.
CREATE OR REPLACE VIEW gold.vw_cupons_validos
COMMENT 'Cupons extraídos com sucesso (status OK), deduplicados por chave de acesso'
AS
SELECT
  c.*,
  coalesce(c.chave_acesso, c.file_hash)                         AS cupom_id,
  coalesce(c.nome_estabelecimento, 'NÃO IDENTIFICADO')          AS estabelecimento,
  CAST(date_trunc('MONTH', c.data_emissao) AS DATE)             AS mes_referencia
FROM silver.cupons_cabecalho c
WHERE c.status_extracao = 'OK'
  AND c.data_emissao IS NOT NULL
QUALIFY row_number() OVER (
  PARTITION BY coalesce(c.chave_acesso, c.file_hash)
  ORDER BY c.processado_em DESC, c.file_hash
) = 1;

-- COMMAND ----------

CREATE OR REPLACE VIEW gold.vw_itens_validos
COMMENT 'Itens dos cupons válidos com data, mês e estabelecimento'
AS
SELECT
  i.*,
  c.cupom_id,
  c.data_emissao,
  c.mes_referencia,
  c.estabelecimento,
  c.cnpj_emitente,
  coalesce(i.descricao_normalizada, upper(i.descricao_produto)) AS produto
FROM silver.cupons_itens i
JOIN gold.vw_cupons_validos c ON c.file_hash = i.file_hash;

-- COMMAND ----------

-- 1) Gastos mensais por estabelecimento
CREATE OR REPLACE TABLE gold.gastos_mensais
COMMENT 'Gasto total, descontos, quantidade de cupons e ticket médio por ano/mês e estabelecimento'
AS
SELECT
  year(mes_referencia)                              AS ano,
  month(mes_referencia)                             AS mes,
  mes_referencia,
  estabelecimento,
  cnpj_emitente,
  CAST(sum(valor_total) AS DECIMAL(14,2))           AS total_gasto,
  CAST(sum(valor_desconto) AS DECIMAL(14,2))        AS total_descontos,
  count(DISTINCT cupom_id)                          AS qtd_cupons,
  CAST(sum(valor_total) / count(DISTINCT cupom_id) AS DECIMAL(14,2)) AS ticket_medio,
  sum(CASE WHEN flag_divergencia_valor THEN 1 ELSE 0 END) AS cupons_com_divergencia
FROM gold.vw_cupons_validos
GROUP BY ALL;

-- COMMAND ----------

-- 2) Gastos por categoria (com % de participação no mês)
CREATE OR REPLACE TABLE gold.gastos_por_categoria
COMMENT 'Gasto por categoria (classificada pela IA) e mês, com percentual de participação no mês'
AS
WITH por_categoria AS (
  SELECT
    mes_referencia,
    categoria_ia,
    sum(valor_total_item)          AS total_gasto,
    count(*)                       AS qtd_itens,
    count(DISTINCT cupom_id)       AS qtd_cupons
  FROM gold.vw_itens_validos
  GROUP BY ALL
)
SELECT
  year(mes_referencia)                                    AS ano,
  month(mes_referencia)                                   AS mes,
  mes_referencia,
  categoria_ia,
  CAST(total_gasto AS DECIMAL(14,2))                      AS total_gasto,
  qtd_itens,
  qtd_cupons,
  CAST(round(100 * total_gasto / sum(total_gasto) OVER (PARTITION BY mes_referencia), 2) AS DECIMAL(5,2))
                                                          AS percentual_participacao
FROM por_categoria;

-- COMMAND ----------

-- 3) Evolução de preço dos produtos (inflação pessoal)
CREATE OR REPLACE TABLE gold.evolucao_preco_produtos
COMMENT 'Preço unitário mínimo/médio/máximo por produto normalizado, estabelecimento e mês'
AS
WITH mensal AS (
  SELECT
    produto,
    unidade,
    categoria_ia,
    estabelecimento,
    mes_referencia,
    min(valor_unitario)                    AS preco_minimo,
    avg(valor_unitario)                    AS preco_medio,
    max(valor_unitario)                    AS preco_maximo,
    count(*)                               AS qtd_compras,
    sum(quantidade)                        AS quantidade_total
  FROM gold.vw_itens_validos
  WHERE valor_unitario > 0
  GROUP BY ALL
)
SELECT
  produto,
  unidade,
  categoria_ia,
  estabelecimento,
  year(mes_referencia)                     AS ano,
  month(mes_referencia)                    AS mes,
  mes_referencia,
  CAST(preco_minimo AS DECIMAL(12,3))      AS preco_minimo,
  CAST(preco_medio AS DECIMAL(12,3))       AS preco_medio,
  CAST(preco_maximo AS DECIMAL(12,3))      AS preco_maximo,
  qtd_compras,
  CAST(quantidade_total AS DECIMAL(14,3))  AS quantidade_total,
  CAST(lag(preco_medio) OVER w AS DECIMAL(12,3)) AS preco_medio_anterior,
  -- variação % do preço médio em relação à compra anterior (mês anterior com compra) no mesmo estabelecimento
  CAST(round(100 * (preco_medio / lag(preco_medio) OVER w - 1), 2) AS DECIMAL(9,2)) AS variacao_percentual
FROM mensal
WINDOW w AS (PARTITION BY produto, unidade, estabelecimento ORDER BY mes_referencia);

-- COMMAND ----------

SELECT 'gastos_mensais' AS tabela, count(*) AS linhas FROM gold.gastos_mensais
UNION ALL SELECT 'gastos_por_categoria', count(*) FROM gold.gastos_por_categoria
UNION ALL SELECT 'evolucao_preco_produtos', count(*) FROM gold.evolucao_preco_produtos;
