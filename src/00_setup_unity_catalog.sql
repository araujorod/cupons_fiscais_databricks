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

SHOW TABLES IN silver;
