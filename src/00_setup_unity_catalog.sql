-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 00 · Setup do Unity Catalog
-- MAGIC
-- MAGIC Cria (de forma idempotente) toda a estrutura de governança do projeto:
-- MAGIC
-- MAGIC | Objeto | Finalidade |
-- MAGIC |---|---|
-- MAGIC | Catálogo `cupons_fiscais_databricks` | Isola todo o projeto (parâmetro `catalog`; use `workspace` se o seu workspace não permitir criar catálogos) |
-- MAGIC | Schemas `landing`, `bronze`, `silver`, `gold` | Camadas da arquitetura Medallion |
-- MAGIC | Volume `landing.cupons_raw` | Onde as fotos/PDFs dos cupons são depositados |
-- MAGIC | Volume `bronze.checkpoints` | Checkpoint do Auto Loader (controle de arquivos já lidos) |
-- MAGIC | Tabelas Bronze/Silver | Criadas com schema explícito para que o pipeline nunca dependa de inferência |
-- MAGIC | Funções `silver.cnpj_valido`, `chave_acesso_valida`, `gtin_valido`, `cnpj_candidatos`, `cnpj_do_cupom`, `limpar_descricao` | Validação dos dígitos verificadores e limpeza dos textos lidos pela IA |
-- MAGIC | Tabelas `silver.fornecedores`, `fornecedores_ajuste_manual`, `produtos_ajuste_manual` | Cadastro de fornecedores (BrasilAPI) e correções manuais de nomes |
-- MAGIC
-- MAGIC > O nome do catálogo é sempre montado entre crases, para aceitar qualquer valor no parâmetro `catalog`.
-- MAGIC > Aqui usamos `IDENTIFIER()` com o parâmetro do widget, e depois `USE CATALOG` para trabalhar com nomes relativos.

-- COMMAND ----------

CREATE WIDGET TEXT catalog DEFAULT 'cupons_fiscais_databricks';

-- COMMAND ----------

-- Cria o catálogo (ignorado se já existir). Se o seu workspace não permitir,
-- rode o job com catalog = workspace: o catálogo padrão já existe e o comando vira no-op.
CREATE CATALOG IF NOT EXISTS IDENTIFIER('`' || :catalog || '`')
COMMENT 'Finanças pessoais: cupons fiscais (NFC-e/SAT) extraídos com IA nativa do Databricks';

-- COMMAND ----------

USE CATALOG IDENTIFIER('`' || :catalog || '`');

-- COMMAND ----------

-- Camadas Medallion
CREATE SCHEMA IF NOT EXISTS landing COMMENT 'Arquivos brutos (imagens/PDFs) recebidos do Google Drive';
CREATE SCHEMA IF NOT EXISTS bronze  COMMENT 'Cópia fiel dos arquivos + metadados e hash SHA-256';
CREATE SCHEMA IF NOT EXISTS silver  COMMENT 'Cupons estruturados pela IA (cabeçalho + itens) com status de qualidade';
CREATE SCHEMA IF NOT EXISTS gold    COMMENT 'Tabelas analíticas para AI/BI Dashboards';

-- COMMAND ----------

-- Managed Volumes
CREATE VOLUME IF NOT EXISTS landing.cupons_raw
COMMENT 'Depósito das fotos (.jpg/.jpeg/.png) e PDFs dos cupons fiscais';

CREATE VOLUME IF NOT EXISTS bronze.checkpoints
COMMENT 'Checkpoints do Auto Loader (Structured Streaming)';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Tabelas Bronze e Silver
-- MAGIC A chave natural de tudo é o `file_hash` (SHA-256 do conteúdo): a mesma foto enviada duas vezes,
-- MAGIC mesmo com nomes diferentes, gera o mesmo hash e nunca é duplicada.

-- COMMAND ----------

CREATE TABLE IF NOT EXISTS bronze.cupons_brutos (
  file_hash         STRING    NOT NULL COMMENT 'SHA-256 do conteúdo binário (chave de idempotência)',
  file_path         STRING             COMMENT 'Caminho completo no Volume',
  file_name         STRING             COMMENT 'Nome do arquivo',
  modification_time TIMESTAMP          COMMENT 'Data de modificação do arquivo no Volume',
  file_size         BIGINT             COMMENT 'Tamanho em bytes',
  content           BINARY             COMMENT 'Conteúdo binário da imagem/PDF',
  ingested_at       TIMESTAMP          COMMENT 'Momento da ingestão na Bronze'
)
CLUSTER BY (file_hash)
COMMENT 'Bronze: arquivos de cupons fiscais lidos incrementalmente via Auto Loader';

-- COMMAND ----------

CREATE TABLE IF NOT EXISTS silver.cupons_cabecalho (
  file_hash              STRING    NOT NULL COMMENT 'Chave: SHA-256 do arquivo de origem',
  file_path              STRING             COMMENT 'Caminho do arquivo de origem',
  file_name              STRING             COMMENT 'Nome do arquivo de origem',
  chave_acesso           STRING             COMMENT 'Chave de acesso NFC-e/SAT (44 dígitos) quando legível',
  cnpj_emitente          STRING             COMMENT 'CNPJ do emitente (somente dígitos)',
  nome_estabelecimento   STRING             COMMENT 'Razão social / nome fantasia',
  data_emissao           TIMESTAMP          COMMENT 'Data/hora de emissão do cupom',
  valor_subtotal         DECIMAL(12,2)      COMMENT 'Subtotal antes dos descontos',
  valor_desconto         DECIMAL(12,2)      COMMENT 'Descontos totais do cupom',
  valor_total            DECIMAL(12,2)      COMMENT 'Valor total pago',
  forma_pagamento        STRING             COMMENT 'Forma(s) de pagamento',
  qtd_itens              INT                COMMENT 'Quantidade de itens extraídos',
  soma_itens             DECIMAL(12,2)      COMMENT 'Soma de valor_total_item dos itens extraídos',
  flag_divergencia_valor BOOLEAN            COMMENT 'TRUE se |soma_itens - desconto - valor_total| > R$ 0,05',
  metodo_extracao        STRING             COMMENT 'TEXTO+IMAGEM (OCR + foto), TEXTO (PDF), IMAGEM (só foto), IMAGEM_SEM_OCR (só foto, OCR bloqueado) ou NENHUM',
  status_extracao        STRING             COMMENT 'OK | ILEGIVEL | ERRO_PARSE | ERRO_IA | JSON_INVALIDO',
  mensagem_erro          STRING             COMMENT 'Detalhe do erro, quando houver',
  modelo_ia              STRING             COMMENT 'Endpoint/modelo usado no ai_query',
  texto_ocr              STRING             COMMENT 'Texto extraído pelo ai_parse_document',
  resposta_ia            STRING             COMMENT 'JSON bruto devolvido pela IA (auditoria)',
  processado_em          TIMESTAMP          COMMENT 'Momento do processamento na Silver'
)
CLUSTER BY (file_hash)
COMMENT 'Silver: cabeçalho dos cupons fiscais (1 linha por arquivo, inclusive os com erro)';

-- COMMAND ----------

CREATE TABLE IF NOT EXISTS silver.cupons_itens (
  file_hash             STRING    NOT NULL COMMENT 'Chave do cupom (FK para cupons_cabecalho)',
  numero_item           INT       NOT NULL COMMENT 'Sequência do item no cupom (1..n)',
  codigo_produto        STRING             COMMENT 'Código do produto (EAN/código interno)',
  descricao_produto     STRING             COMMENT 'Descrição como impressa no cupom',
  descricao_normalizada STRING             COMMENT 'Descrição padronizada pela IA (para comparar preços ao longo do tempo)',
  quantidade            DECIMAL(12,3)      COMMENT 'Quantidade',
  unidade               STRING             COMMENT 'Unidade (UN, KG, LT, ...)',
  valor_unitario        DECIMAL(12,3)      COMMENT 'Preço unitário',
  valor_total_item      DECIMAL(12,2)      COMMENT 'Valor total da linha',
  categoria_ia          STRING             COMMENT 'Categoria atribuída pela IA',
  processado_em         TIMESTAMP          COMMENT 'Momento do processamento na Silver'
)
CLUSTER BY (file_hash)
COMMENT 'Silver: itens dos cupons fiscais';

-- COMMAND ----------

-- Controle da integração com o Google Drive: cada arquivo do Drive (pelo ID) é baixado uma única vez,
-- e depois de lido é movido no Drive para Cupons/Cupons_Lidos.
CREATE TABLE IF NOT EXISTS landing.gdrive_arquivos (
  drive_file_id       STRING    NOT NULL COMMENT 'ID do arquivo no Google Drive (chave)',
  drive_nome          STRING             COMMENT 'Nome original no Drive',
  nome_volume         STRING             COMMENT 'Nome gravado em landing/cupons_raw (HEIC vira .jpg)',
  convertido_heic     BOOLEAN            COMMENT 'TRUE se a foto era HEIC e foi convertida para JPEG',
  baixado_em          TIMESTAMP          COMMENT 'Quando foi copiado do Drive para o Volume',
  movido_no_drive_em  TIMESTAMP          COMMENT 'Quando foi movido para Cupons_Lidos no Drive',
  nome_lido_drive     STRING             COMMENT 'Nome final em Cupons_Lidos no Drive'
)
COMMENT 'Controle dos arquivos baixados do Google Drive';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Funções de validação e limpeza
-- MAGIC A IA às vezes lê um dígito a mais, troca letras ou corta o nome. Os dígitos verificadores do CNPJ,
-- MAGIC da chave de acesso e do código de barras (GTIN/EAN) mostram se o número lido é possível.
-- MAGIC A chave de acesso traz o CNPJ do emitente nas posições 7 a 20, com dígito verificador próprio:
-- MAGIC quando ela é válida, é a fonte mais confiável do CNPJ.

-- COMMAND ----------

-- CNPJ: 14 posições e os 2 dígitos verificadores (módulo 11). Aceita o CNPJ alfanumérico (julho/2026):
-- cada posição vale o código ASCII menos 48, o que para os dígitos dá o próprio número.
CREATE OR REPLACE FUNCTION silver.cnpj_valido(cnpj STRING)
RETURNS BOOLEAN
COMMENT 'TRUE se o CNPJ tem 14 posições e os dígitos verificadores conferem (aceita o CNPJ alfanumérico)'
RETURN
  coalesce(cnpj RLIKE '^[0-9A-Z]{12}[0-9]{2}$', false)
  AND cnpj NOT RLIKE '^(.)\\1{13}$'
  AND try_cast(substr(cnpj, 13, 1) AS INT) =
      (11 - aggregate(sequence(1, 12), 0, (s, i) ->
              s + (ascii(substr(cnpj, i, 1)) - 48) * element_at(array(5, 4, 3, 2, 9, 8, 7, 6, 5, 4, 3, 2), i)) % 11) % 11 % 10
  AND try_cast(substr(cnpj, 14, 1) AS INT) =
      (11 - aggregate(sequence(1, 13), 0, (s, i) ->
              s + (ascii(substr(cnpj, i, 1)) - 48) * element_at(array(6, 5, 4, 3, 2, 9, 8, 7, 6, 5, 4, 3, 2), i)) % 11) % 11 % 10;

-- COMMAND ----------

-- Chave de acesso NFC-e/SAT: 44 dígitos, o último é o verificador (módulo 11, pesos 2 a 9 da direita para a esquerda)
CREATE OR REPLACE FUNCTION silver.chave_acesso_valida(chave STRING)
RETURNS BOOLEAN
COMMENT 'TRUE se a chave de acesso tem 44 dígitos e o dígito verificador confere'
RETURN
  coalesce(chave RLIKE '^[0-9]{44}$', false)
  AND try_cast(substr(chave, 44, 1) AS INT) =
      (11 - aggregate(sequence(1, 43), 0, (s, i) ->
              s + try_cast(substr(chave, 44 - i, 1) AS INT) * (2 + (i - 1) % 8)) % 11) % 11 % 10;

-- COMMAND ----------

-- Código de barras GTIN-8/12/13/14 (EAN/UPC): dígito verificador módulo 10, pesos 3 e 1
CREATE OR REPLACE FUNCTION silver.gtin_valido(codigo STRING)
RETURNS BOOLEAN
COMMENT 'TRUE se o código é um GTIN (EAN-8, UPC-A, EAN-13 ou GTIN-14) com dígito verificador correto'
RETURN
  coalesce(codigo RLIKE '^([0-9]{8}|[0-9]{12,14})$', false)
  AND codigo NOT RLIKE '^0+$'
  AND try_cast(substr(lpad(codigo, 14, '0'), 14, 1) AS INT) =
      (10 - aggregate(sequence(1, 13), 0, (s, k) ->
              s + try_cast(substr(lpad(codigo, 14, '0'), k, 1) AS INT) * if(k % 2 = 1, 3, 1)) % 10) % 10;

-- COMMAND ----------

-- CNPJs possíveis para um CNPJ lido com um dígito a mais (15 dígitos): tira cada dígito e fica com os válidos.
-- A validação é repetida aqui dentro porque uma função do Unity Catalog não pode ser chamada dentro de um lambda.
CREATE OR REPLACE FUNCTION silver.cnpj_candidatos(cnpj STRING)
RETURNS ARRAY<STRING>
COMMENT 'CNPJs válidos obtidos ao tirar um dígito de um CNPJ lido com 15 dígitos'
RETURN
  array_distinct(filter(
    transform(sequence(1, 15), i -> concat(substr(regexp_replace(cnpj, '[^0-9]', ''), 1, i - 1),
                                           substr(regexp_replace(cnpj, '[^0-9]', ''), i + 1))),
    x -> length(x) = 14
         AND try_cast(substr(x, 13, 1) AS INT) =
             (11 - aggregate(sequence(1, 12), 0, (s, k) ->
                     s + (ascii(substr(x, k, 1)) - 48) * element_at(array(5, 4, 3, 2, 9, 8, 7, 6, 5, 4, 3, 2), k)) % 11) % 11 % 10
         AND try_cast(substr(x, 14, 1) AS INT) =
             (11 - aggregate(sequence(1, 13), 0, (s, k) ->
                     s + (ascii(substr(x, k, 1)) - 48) * element_at(array(6, 5, 4, 3, 2, 9, 8, 7, 6, 5, 4, 3, 2), k)) % 11) % 11 % 10));

-- COMMAND ----------

-- CNPJ mais confiável do cupom, nesta ordem:
--   1. o CNPJ de dentro da chave de acesso, se a chave for válida;
--   2. o CNPJ lido, se for válido;
--   3. o CNPJ lido com um dígito a mais (15 dígitos), se tirar um dígito der exatamente um CNPJ válido.
-- Sem nenhum desses, devolve NULL.
CREATE OR REPLACE FUNCTION silver.cnpj_do_cupom(cnpj STRING, chave STRING)
RETURNS STRING
COMMENT 'CNPJ do emitente corrigido pela chave de acesso e pelos dígitos verificadores (NULL se não der para confiar)'
RETURN
  CASE
    WHEN silver.chave_acesso_valida(chave) AND silver.cnpj_valido(substr(chave, 7, 14))
      THEN substr(chave, 7, 14)
    WHEN silver.cnpj_valido(regexp_replace(upper(cnpj), '[^0-9A-Z]', ''))
      THEN regexp_replace(upper(cnpj), '[^0-9A-Z]', '')
    WHEN length(regexp_replace(cnpj, '[^0-9]', '')) = 15 AND size(silver.cnpj_candidatos(cnpj)) = 1
      THEN silver.cnpj_candidatos(cnpj)[0]
  END;

-- COMMAND ----------

-- Descrição do produto para agrupar: maiúsculas, sem acento, sem código no começo
-- ("664 BATATA DOCE kg") e sem unidade solta no fim (KG, UN, PECA, ...).
CREATE OR REPLACE FUNCTION silver.limpar_descricao(descricao STRING)
RETURNS STRING
COMMENT 'Descrição padronizada para agrupar produtos (sem acentos, código inicial e unidade final)'
RETURN
  nullif(trim(regexp_replace(regexp_replace(regexp_replace(
    translate(upper(descricao), 'ÁÀÂÃÄÉÈÊËÍÌÎÏÓÒÔÕÖÚÙÛÜÇÑ', 'AAAAAEEEEIIIIOOOOOUUUUCN'),
    '^[^A-Z0-9]*([0-9]+\\s+)?', ''),
    '(\\s+(KG|UN|UND|UNID|PC|PCT|PECA|MACO|BDJ|CX))+$', ''),
    '\\s+', ' ')), '');

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Fornecedores e ajustes manuais
-- MAGIC `silver.fornecedores` guarda os dados públicos da Receita Federal (via BrasilAPI) de cada CNPJ, uma consulta
-- MAGIC por CNPJ. Só ficam os dados da empresa: sócios, e-mail e telefone não são gravados.
-- MAGIC As tabelas `*_ajuste_manual` recebem correções feitas à mão e nunca são apagadas pelo pipeline.

-- COMMAND ----------

CREATE TABLE IF NOT EXISTS silver.fornecedores (
  cnpj                STRING    NOT NULL COMMENT 'CNPJ completo, 14 posições (chave)',
  cnpj_raiz           STRING             COMMENT '8 primeiras posições: identifica a empresa (todas as filiais)',
  razao_social        STRING             COMMENT 'Razão social na Receita Federal',
  nome_fantasia       STRING             COMMENT 'Nome fantasia na Receita Federal (pode vir vazio)',
  municipio           STRING             COMMENT 'Município do estabelecimento',
  uf                  STRING             COMMENT 'UF do estabelecimento',
  cnae_fiscal         STRING             COMMENT 'CNAE da atividade principal',
  cnae_descricao      STRING             COMMENT 'Descrição da atividade principal',
  situacao_cadastral  STRING             COMMENT 'Situação na Receita (ATIVA, BAIXADA, ...)',
  matriz_filial       STRING             COMMENT 'MATRIZ ou FILIAL',
  status_consulta     STRING             COMMENT 'OK | NAO_ENCONTRADO | ERRO',
  mensagem_erro       STRING             COMMENT 'Detalhe do erro da última consulta, quando houver',
  tentativas          INT                COMMENT 'Quantas vezes o CNPJ foi consultado',
  consultado_em       TIMESTAMP          COMMENT 'Momento da última consulta'
)
COMMENT 'Silver: cadastro dos fornecedores pelo CNPJ (dados públicos da Receita Federal via BrasilAPI)';

-- COMMAND ----------

CREATE TABLE IF NOT EXISTS silver.fornecedores_ajuste_manual (
  cnpj           STRING    NOT NULL COMMENT 'CNPJ completo, 14 posições',
  nome_exibicao  STRING    NOT NULL COMMENT 'Nome que deve aparecer no dashboard e no Genie',
  observacao     STRING             COMMENT 'Motivo do ajuste',
  criado_em      TIMESTAMP          COMMENT 'Quando o ajuste foi feito (vale o mais recente)'
)
COMMENT 'Nome de exibição definido à mão para um fornecedor (tem prioridade sobre a Receita e os cupons)';

-- COMMAND ----------

CREATE TABLE IF NOT EXISTS silver.produtos_ajuste_manual (
  de          STRING    NOT NULL COMMENT 'chave_produto ou produto_auto do dicionário que será renomeado',
  para        STRING    NOT NULL COMMENT 'Nome canônico do produto',
  observacao  STRING             COMMENT 'Motivo do ajuste',
  criado_em   TIMESTAMP          COMMENT 'Quando o ajuste foi feito (vale o mais recente)'
)
COMMENT 'Nome canônico definido à mão para produtos do dicionário (une nomes diferentes do mesmo produto)';

-- COMMAND ----------

SHOW TABLES IN silver;
