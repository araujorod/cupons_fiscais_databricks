-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Testes de qualidade de dados
-- MAGIC
-- MAGIC Cada verificação conta **violações**. Regras *bloqueantes* fazem o job falhar (`raise_error`);
-- MAGIC regras *informativas* apenas aparecem no relatório (ex.: divergência de valor, que pode vir de
-- MAGIC arredondamentos do próprio cupom).

-- COMMAND ----------

CREATE WIDGET TEXT catalog DEFAULT 'cupons_fiscais_databricks';

-- COMMAND ----------

USE CATALOG IDENTIFIER('`' || :catalog || '`');

-- COMMAND ----------

CREATE OR REPLACE TEMP VIEW resultado_testes AS

-- Duplicidade
SELECT 'bronze: file_hash duplicado' AS teste, true AS bloqueante, count(*) AS violacoes
FROM (SELECT file_hash FROM bronze.cupons_brutos GROUP BY file_hash HAVING count(*) > 1)

UNION ALL
SELECT 'silver.cabecalho: file_hash duplicado', true, count(*)
FROM (SELECT file_hash FROM silver.cupons_cabecalho GROUP BY file_hash HAVING count(*) > 1)

UNION ALL
SELECT 'silver.itens: (file_hash, numero_item) duplicado', true, count(*)
FROM (SELECT file_hash, numero_item FROM silver.cupons_itens GROUP BY ALL HAVING count(*) > 1)

-- Integridade referencial
UNION ALL
SELECT 'silver.itens: item sem cabeçalho OK (órfão)', true, count(*)
FROM silver.cupons_itens i
LEFT ANTI JOIN (SELECT file_hash FROM silver.cupons_cabecalho WHERE status_extracao = 'OK') c
  ON i.file_hash = c.file_hash

UNION ALL
SELECT 'silver.cabecalho: arquivo sem origem na bronze', true, count(*)
FROM silver.cupons_cabecalho c
LEFT ANTI JOIN bronze.cupons_brutos b ON b.file_hash = c.file_hash

-- Domínios
UNION ALL
SELECT 'silver.cabecalho: status_extracao fora do domínio', true, count(*)
FROM silver.cupons_cabecalho
WHERE status_extracao IS NULL
   OR status_extracao NOT IN ('OK', 'ILEGIVEL', 'ERRO_PARSE', 'ERRO_IA', 'JSON_INVALIDO')

UNION ALL
SELECT 'silver.itens: categoria_ia fora do domínio', true, count(*)
FROM silver.cupons_itens
WHERE categoria_ia IS NULL OR categoria_ia NOT IN (
  'Alimentação/Mercado', 'Padaria', 'Hortifruti', 'Açougue', 'Bebidas', 'Limpeza',
  'Higiene/Farmácia', 'Combustível', 'Restaurante/Lanche', 'Outros')

UNION ALL
SELECT 'silver.cabecalho: chave_acesso com formato inválido', true, count(*)
FROM silver.cupons_cabecalho
WHERE chave_acesso IS NOT NULL AND NOT chave_acesso RLIKE '^[0-9]{44}$'

-- Campos obrigatórios (somente cupons OK)
UNION ALL
SELECT 'silver.cabecalho: cupom OK sem valor_total', true, count(*)
FROM silver.cupons_cabecalho WHERE status_extracao = 'OK' AND valor_total IS NULL

UNION ALL
SELECT 'silver.cabecalho: cupom OK sem data_emissao', false, count(*)
FROM silver.cupons_cabecalho WHERE status_extracao = 'OK' AND data_emissao IS NULL

UNION ALL
SELECT 'silver.cabecalho: cupom OK sem estabelecimento', false, count(*)
FROM silver.cupons_cabecalho WHERE status_extracao = 'OK' AND nome_estabelecimento IS NULL

UNION ALL
SELECT 'silver.itens: item sem descrição ou valor', true, count(*)
FROM silver.cupons_itens WHERE descricao_produto IS NULL OR valor_total_item IS NULL

-- Integridade matemática
UNION ALL
SELECT 'silver.itens: quantidade x valor_unitario <> valor_total_item (> R$ 0,05)', false, count(*)
FROM silver.cupons_itens
WHERE quantidade IS NOT NULL AND valor_unitario IS NOT NULL AND valor_total_item IS NOT NULL
  AND abs(quantidade * valor_unitario - valor_total_item) > 0.05

UNION ALL
SELECT 'silver.cabecalho: soma dos itens diverge do total (flag_divergencia_valor)', false, count(*)
FROM silver.cupons_cabecalho WHERE flag_divergencia_valor

UNION ALL
SELECT 'silver.cabecalho: valores negativos', true, count(*)
FROM silver.cupons_cabecalho WHERE valor_total < 0 OR valor_desconto < 0

-- Fornecedores
UNION ALL
SELECT 'silver.fornecedores: cnpj duplicado', true, count(*)
FROM (SELECT cnpj FROM silver.fornecedores GROUP BY cnpj HAVING count(*) > 1)

UNION ALL
SELECT 'silver.fornecedores: cnpj com dígito verificador inválido', true, count(*)
FROM silver.fornecedores WHERE NOT silver.cnpj_valido(cnpj)

UNION ALL
SELECT 'gold.vw_cupons_validos: CNPJ com mais de um nome de estabelecimento', true, count(*)
FROM (SELECT cnpj_emitente FROM gold.vw_cupons_validos WHERE cnpj_emitente IS NOT NULL
      GROUP BY cnpj_emitente HAVING count(DISTINCT estabelecimento) > 1)

UNION ALL
SELECT 'silver.cabecalho: cupom OK sem CNPJ confiável (nem pela chave de acesso)', false, count(*)
FROM silver.cupons_cabecalho
WHERE status_extracao = 'OK' AND silver.cnpj_do_cupom(cnpj_emitente, chave_acesso) IS NULL

UNION ALL
SELECT 'silver.cabecalho: chave de acesso com dígito verificador inválido', false, count(*)
FROM silver.cupons_cabecalho
WHERE chave_acesso IS NOT NULL AND NOT silver.chave_acesso_valida(chave_acesso)

UNION ALL
SELECT 'silver.vw_fornecedores: fornecedor sem cadastro da Receita (nome vem do cupom)', false, count(*)
FROM silver.vw_fornecedores WHERE origem_nome IN ('CUPOM', 'NENHUM')

-- Dicionário de produtos
UNION ALL
SELECT 'silver.produtos_dicionario: chave_produto duplicada', true, count(*)
FROM (SELECT chave_produto FROM silver.produtos_dicionario GROUP BY chave_produto HAVING count(*) > 1)

UNION ALL
SELECT 'silver.itens: item sem produto no dicionário', true, count(*)
FROM silver.vw_itens_produto p
LEFT ANTI JOIN silver.produtos_dicionario d ON d.chave_produto = p.chave_produto

UNION ALL
SELECT 'silver.produtos_ajuste_manual: ajuste que não corresponde a nenhum produto', false, count(*)
FROM silver.produtos_ajuste_manual a
WHERE NOT EXISTS (SELECT 1 FROM silver.produtos_dicionario d
                  WHERE d.chave_produto = a.de OR d.produto_auto = a.de)

-- Modo degradado: fotos lidas só pela imagem porque o ai_parse_document estava indisponível
UNION ALL
SELECT 'silver.cabecalho: foto lida sem OCR (ai_parse_document bloqueado) nas últimas 24h', false, count(*)
FROM silver.cupons_cabecalho
WHERE metodo_extracao = 'IMAGEM_SEM_OCR' AND processado_em >= current_timestamp() - INTERVAL 24 HOURS;

-- COMMAND ----------

-- Relatório completo
SELECT teste,
       CASE WHEN bloqueante THEN 'BLOQUEANTE' ELSE 'informativo' END AS tipo,
       violacoes,
       CASE WHEN violacoes = 0 THEN '✅' WHEN bloqueante THEN '❌' ELSE '⚠️' END AS resultado
FROM resultado_testes
ORDER BY bloqueante DESC, violacoes DESC;

-- COMMAND ----------

-- Visão geral do processamento
SELECT status_extracao,
       count(*)                                                   AS arquivos,
       round(100 * count(*) / sum(count(*)) OVER (), 1)           AS percentual,
       sum(CASE WHEN flag_divergencia_valor THEN 1 ELSE 0 END)    AS com_divergencia
FROM silver.cupons_cabecalho
GROUP BY status_extracao;

-- COMMAND ----------

-- Falha o job se qualquer regra bloqueante tiver violações
SELECT CASE
         WHEN sum(violacoes) FILTER (WHERE bloqueante) > 0
         THEN raise_error(concat('Testes de qualidade falharam: ',
                array_join(collect_list(CASE WHEN bloqueante AND violacoes > 0
                                             THEN concat(teste, ' (', violacoes, ')') END), '; ')))
         ELSE 'Todos os testes bloqueantes passaram'
       END AS resultado
FROM resultado_testes;
