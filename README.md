# 🧾 Cupons Fiscais → Databricks

**Pipeline de dados ponta a ponta para finanças pessoais:** fotografe o cupom fiscal, mande pelo WhatsApp
para uma pasta do Google Drive e, minutos depois, tenha seus gastos organizados por mês, estabelecimento,
categoria e até a **evolução do preço de cada produto** (sua inflação pessoal), tudo extraído por
**IA nativa do Databricks**.

Construído para o **Databricks Free Edition**: 100% **Serverless**, governado pelo **Unity Catalog**,
organizado em **Arquitetura Medallion** (Bronze → Silver → Gold) e implantado com **Databricks Asset Bundles**.

---

## Sumário

1. [Visão geral](#1-visão-geral)
2. [Arquitetura](#2-arquitetura)
3. [Tecnologias e decisões de projeto](#3-tecnologias-e-decisões-de-projeto)
4. [Estrutura do repositório](#4-estrutura-do-repositório)
5. [Modelo de dados (dicionário)](#5-modelo-de-dados-dicionário)
6. [Etapas do pipeline em detalhe](#6-etapas-do-pipeline-em-detalhe)
7. [A extração com IA](#7-a-extração-com-ia)
8. [Idempotência: por que nada duplica](#8-idempotência-por-que-nada-duplica)
9. [Tratamento de erros e status de extração](#9-tratamento-de-erros-e-status-de-extração)
10. [Qualidade de dados](#10-qualidade-de-dados)
11. [Camada Gold e dashboards](#11-camada-gold-e-dashboards)
12. [Guia de instalação em 5 passos](#12-guia-de-instalação-em-5-passos)
13. [Operação do dia a dia](#13-operação-do-dia-a-dia)
14. [Parâmetros e configuração](#14-parâmetros-e-configuração)
15. [Custos, cotas e privacidade](#15-custos-cotas-e-privacidade)
16. [Troubleshooting](#16-troubleshooting)
17. [Validação realizada](#17-validação-realizada)
18. [Próximos passos](#18-próximos-passos)

---

## 1. Visão geral

### O problema
Cupons fiscais têm muita informação útil (onde, quando, o quê, quanto e por quanto cada item foi comprado),
mas ficam esquecidos na carteira ou viram fotos soltas no celular. Digitar isso numa planilha é inviável.

### A solução
| Etapa | O que acontece |
|---|---|
| 📱 Captura | Você fotografa o cupom e compartilha pelo WhatsApp para a pasta `Cupons` do Google Drive |
| 🔄 Download | O job do Databricks, agendado de hora em hora, baixa as fotos novas da pasta pela **API do Google Drive** (conta de serviço) para um **Volume** do Unity Catalog. Nenhum computador precisa estar ligado |
| 🥉 Bronze | O **Auto Loader** lê os arquivos novos e guarda o binário + hash SHA-256 |
| 🥈 Silver | `ai_parse_document` faz o OCR e `ai_query` estrutura o cupom em JSON validado por schema (cabeçalho, itens, categoria) |
| 🥇 Gold | Tabelas prontas para dashboard: gasto mensal, gasto por categoria, evolução de preços |
| ✅ Testes | Regras de qualidade (duplicidades, nulos, matemática) rodam ao final de cada execução |

### O que você consegue responder com os dados
- Quanto gastei por mês? Em qual mercado? Qual meu ticket médio?
- Qual a participação de **Hortifruti**, **Açougue**, **Limpeza**... no meu orçamento?
- O **arroz 5 kg** que compro subiu quanto nos últimos meses? Em qual mercado está mais barato?
- Quanto economizei em descontos?

---

## 2. Arquitetura

```mermaid
flowchart LR
    subgraph Captura
        A[📱 Foto do cupom<br/>WhatsApp] --> B[☁️ Google Drive<br/>pasta Cupons]
        B -->|API do Google Drive<br/>conta de serviço| D
    end

    subgraph UC["Unity Catalog · cupons_fiscais_databricks"]
        D[(📁 Volume<br/>landing.cupons_raw)]
        D -->|Auto Loader<br/>binaryFile| E[(🥉 bronze.cupons_brutos)]
        E -->|ai_parse_document<br/>+ ai_query| F[(🥈 silver.cupons_cabecalho)]
        E --> G[(🥈 silver.cupons_itens)]
        F --> H[(🥇 gold.gastos_mensais)]
        G --> I[(🥇 gold.gastos_por_categoria)]
        G --> J[(🥇 gold.evolucao_preco_produtos)]
    end

    H & I & J --> K[📊 AI/BI Dashboard]
```

### Orquestração (Databricks Job, Serverless)

```mermaid
flowchart LR
    S[00 setup_unity_catalog] --> D[00b baixar_google_drive] --> B[01 ingestao_bronze] --> SV[02 extracao_ia_silver] --> GD[03 modelagem_gold] --> T[testes_qualidade] --> A[04 arquivar_lidos]
```

Um único job (`cupons_fiscais_pipeline`) executa as 7 tarefas em sequência, **agendado de hora em hora**. Cada tarefa é um notebook e
todas rodam em **compute Serverless**: não há cluster para configurar.

---

## 3. Tecnologias e decisões de projeto

| Tema | Escolha | Por quê |
|---|---|---|
| Plataforma | Databricks **Free Edition** | Gratuito, com Unity Catalog, Serverless e AI Functions |
| Compute | **Serverless** (notebooks como tasks de job) | O Free Edition não oferece clusters clássicos; sem `dbutils.fs.mount` nem `apt-get` |
| Governança | **Unity Catalog**: catálogo, schemas, Managed Volumes | Permissões, linhagem e organização centralizadas |
| Armazenamento | **Delta Lake** com *liquid clustering* (`CLUSTER BY file_hash`) | `MERGE` eficiente pela chave de idempotência |
| Ingestão | **Auto Loader** (`cloudFiles`, formato `binaryFile`) com `trigger(availableNow=True)` | Leitura incremental com checkpoint; o modo `availableNow` é o suportado em Serverless |
| OCR | `ai_parse_document` | Função nativa, sem chave de API, lê imagem e PDF |
| Estruturação | `ai_query` com **Structured Outputs** (`responseFormat` = `json_schema`, `strict`) | O modelo é obrigado a seguir o schema, inclusive o `enum` de categorias |
| Modelo | `system.ai.llama-4-maverick` (configurável) | Disponível no Free Edition e **multimodal**, o que permite o fallback lendo a imagem diretamente |
| Deploy | **Databricks Asset Bundles** (`databricks.yml`) | Infraestrutura como código, versionada no Git |
| Integração com o Drive | **API do Google Drive** chamada pelo próprio job, com **conta de serviço** e chave no **Databricks Secrets** | Roda 100% na nuvem (sem PC ligado). O conector nativo (Lakeflow Connect) normalmente não existe no Free Edition |

### Nome do catálogo
O catálogo se chama `cupons_fiscais_databricks`, igual ao repositório. Por usar apenas letras e `_`, ele
pode ser escrito em SQL sem crases:

```sql
SELECT * FROM cupons_fiscais_databricks.gold.gastos_mensais;
```

Os notebooks ainda assim montam os nomes com crases (`USE CATALOG IDENTIFIER('`' || :catalog || '`')` no SQL e
a função `fq(schema, tabela)` no PySpark), o que permite usar qualquer nome no parâmetro `catalog`.
Caminhos de Volume: `/Volumes/cupons_fiscais_databricks/landing/cupons_raw`.

---

## 4. Estrutura do repositório

```text
cupons_fiscais_databricks/
├── README.md                           # Este documento
├── databricks.yml                      # Asset Bundle: variáveis, job serverless, agendamento, dashboard, target prod
├── genie/
│   ├── gerar_genie_space.py            # Gera a configuração do espaço Genie
│   └── financas_cupons.genie.json      # serialized_space (fontes, sinônimos, exemplos, instruções)
├── dashboards/
│   └── financas_cupons.lvdash.json     # Dashboard AI/BI (Visão geral, Inflação pessoal, Filtros)
├── .gitignore                          # Ignora .databricks/ e QUALQUER imagem/PDF (dados pessoais)
├── src/
│   ├── 00_setup_unity_catalog.sql      # Catálogo, schemas, volumes e tabelas Bronze/Silver
│   ├── 00b_baixar_google_drive.py      # Google Drive (API, conta de serviço) → Volume; converte HEIC
│   ├── gdrive_utils.py                 # Funções da API do Google Drive (listar, baixar, mover, HEIC)
│   ├── 01_ingestao_gdrive_bronze.py    # Auto Loader binaryFile → bronze.cupons_brutos (MERGE por hash)
│   ├── 02_extracao_ia_silver.py        # OCR + IA + validação → silver.cupons_cabecalho / cupons_itens
│   ├── 03_modelagem_analitica_gold.sql # Views base + 3 tabelas Gold
│   └── 04_arquivar_lidos.py            # Move os arquivos lidos para landing/cupons_raw/Cupons_Lidos
└── tests/
    └── test_data_quality.sql           # Regras de qualidade (bloqueantes e informativas)
```

Os arquivos de `src/` e `tests/` estão no **formato fonte de notebook** do Databricks (cabeçalho
`# Databricks notebook source` / `-- Databricks notebook source` e separadores `COMMAND ----------`).
Assim, são ao mesmo tempo legíveis no Git, executáveis como tasks de job e importáveis pela UI.

---

## 5. Modelo de dados (dicionário)

### Objetos criados

| Schema | Objeto | Tipo | Descrição |
|---|---|---|---|
| `landing` | `cupons_raw` | Managed Volume | Raiz: fotos `.jpg/.jpeg/.png` e `.pdf` **ainda não lidas**. Subpasta `Cupons_Lidos/`: arquivos já processados, renomeados `<data>_<STATUS>_<nome>` |
| `bronze` | `checkpoints` | Managed Volume | Checkpoint do Auto Loader |
| `bronze` | `cupons_brutos` | Tabela Delta | Binário + metadados + hash |
| `silver` | `cupons_cabecalho` | Tabela Delta | 1 linha por arquivo processado (inclusive com erro) |
| `silver` | `cupons_itens` | Tabela Delta | Itens dos cupons OK |
| `landing` | `gdrive_arquivos` | Tabela Delta | Controle do Drive: cada arquivo (pelo ID) baixado uma única vez, e quando/como foi movido para `Cupons_Lidos` |
| `silver` | `stg_extracao_parse`, `stg_extracao_ia` | Tabelas Delta | Staging da última execução (auditoria/depuração) |
| `gold` | `vw_cupons_validos`, `vw_itens_validos` | Views | Base deduplicada para as tabelas Gold |
| `gold` | `gastos_mensais`, `gastos_por_categoria`, `evolucao_preco_produtos` | Tabelas Delta | Consumo em dashboards |

### `bronze.cupons_brutos`
| Coluna | Tipo | Descrição |
|---|---|---|
| `file_hash` | STRING | **Chave.** SHA-256 do conteúdo binário |
| `file_path` | STRING | Caminho completo no Volume |
| `file_name` | STRING | Nome do arquivo |
| `modification_time` | TIMESTAMP | Data de modificação do arquivo |
| `file_size` | BIGINT | Tamanho em bytes |
| `content` | BINARY | Conteúdo da imagem/PDF |
| `ingested_at` | TIMESTAMP | Momento da ingestão |

### `silver.cupons_cabecalho`
| Coluna | Tipo | Descrição |
|---|---|---|
| `file_hash` | STRING | **Chave.** Liga com a Bronze e com os itens |
| `file_path`, `file_name` | STRING | Origem |
| `chave_acesso` | STRING | Chave NFC-e/SAT, **somente se tiver exatamente 44 dígitos** |
| `cnpj_emitente` | STRING | CNPJ do emissor, só dígitos |
| `nome_estabelecimento` | STRING | Razão social / nome fantasia |
| `data_emissao` | TIMESTAMP | Data/hora de emissão |
| `valor_subtotal` | DECIMAL(12,2) | Subtotal antes dos descontos |
| `valor_desconto` | DECIMAL(12,2) | Descontos (0 quando não houver, em cupons OK) |
| `valor_total` | DECIMAL(12,2) | Valor pago |
| `forma_pagamento` | STRING | PIX, crédito, débito, dinheiro... |
| `qtd_itens` | INT | Quantidade de itens extraídos |
| `soma_itens` | DECIMAL(12,2) | Soma de `valor_total_item` |
| `flag_divergencia_valor` | BOOLEAN | `true` se `abs(soma_itens − desconto − total) > 0,05` |
| `metodo_extracao` | STRING | `TEXTO+IMAGEM` (OCR + foto), `TEXTO` (PDF), `IMAGEM` (só a foto) ou `NENHUM` |
| `status_extracao` | STRING | `OK`, `ILEGIVEL`, `ERRO_PARSE`, `ERRO_IA`, `JSON_INVALIDO` |
| `mensagem_erro` | STRING | Detalhe da falha |
| `modelo_ia` | STRING | Endpoint usado |
| `texto_ocr` | STRING | Texto bruto do `ai_parse_document` (auditoria) |
| `resposta_ia` | STRING | JSON bruto devolvido pelo modelo (auditoria) |
| `processado_em` | TIMESTAMP | Momento do processamento |

### `silver.cupons_itens`
| Coluna | Tipo | Descrição |
|---|---|---|
| `file_hash` | STRING | **Chave (1/2).** Cupom de origem |
| `numero_item` | INT | **Chave (2/2).** Posição do item no cupom (1..n) |
| `codigo_produto` | STRING | EAN ou código interno |
| `descricao_produto` | STRING | Texto exatamente como impresso (`ARROZ T1 CAMIL 5KG`) |
| `descricao_normalizada` | STRING | Nome padronizado pela IA (`ARROZ BRANCO TIPO 1 5KG CAMIL`) |
| `quantidade` | DECIMAL(12,3) | Quantidade (aceita fração: `0,450 KG`) |
| `unidade` | STRING | `UN`, `KG`, `LT`, `ML`, `G`, `PC`, `CX`, `PCT`, `DZ`... |
| `valor_unitario` | DECIMAL(12,3) | Preço unitário |
| `valor_total_item` | DECIMAL(12,2) | Valor da linha (antes de descontos) |
| `categoria_ia` | STRING | Uma das 10 categorias (ver [seção 7](#7-a-extração-com-ia)) |
| `processado_em` | TIMESTAMP | Momento do processamento |

### Relacionamentos
```mermaid
erDiagram
    CUPONS_BRUTOS ||--o| CUPONS_CABECALHO : "file_hash"
    CUPONS_CABECALHO ||--o{ CUPONS_ITENS : "file_hash"
    CUPONS_BRUTOS {
        string file_hash PK
        binary content
    }
    CUPONS_CABECALHO {
        string file_hash PK
        string chave_acesso
        string status_extracao
        decimal valor_total
    }
    CUPONS_ITENS {
        string file_hash PK
        int numero_item PK
        string descricao_normalizada
        string categoria_ia
    }
```

---

## 6. Etapas do pipeline em detalhe

### 00 · `src/00_setup_unity_catalog.sql`
- Cria o catálogo com `CREATE CATALOG IF NOT EXISTS`. O nome vem do parâmetro `catalog`; se o workspace
  não permitir criar catálogos, use `workspace`.
- Cria os schemas `landing`, `bronze`, `silver` e `gold`.
- Cria os volumes `landing.cupons_raw` e `bronze.checkpoints`.
- Cria as tabelas Bronze e Silver com **schema explícito**, comentários em cada coluna e `CLUSTER BY (file_hash)`.
- Tudo é `IF NOT EXISTS`: a tarefa roda em toda execução do job sem efeito colateral.

### 00b · `src/00b_baixar_google_drive.py`
1. Lê a chave da conta de serviço do **Databricks Secrets** (`cupons_fiscais/gdrive_service_account`). Se não
   existir, a etapa é ignorada (o pipeline continua funcionando com upload manual no Volume).
2. Localiza a pasta `Cupons` (parâmetro `gdrive_pasta`, ou o ID em `gdrive_pasta_id`) e lista **só a raiz**:
   a subpasta `Cupons_Lidos` fica de fora.
3. Ignora arquivos cujo **ID do Drive** já está em `landing.gdrive_arquivos` (baixados antes).
4. Baixa cada arquivo novo para `landing/cupons_raw`. Fotos **HEIC** (detectadas pela assinatura, mesmo com
   extensão `.jpg`) são convertidas para JPEG. Se o nome já tiver sido usado por outro arquivo, ganha um sufixo
   `(gd-<id>)`, para o Auto Loader não confundir com o arquivo antigo.
5. Registra o download em `landing.gdrive_arquivos`.

Requer acesso à internet a partir do serverless (`googleapis.com`) e ao PyPI (`google-auth`, `pillow-heif`),
ambos disponíveis no Free Edition.

### 01 · `src/01_ingestao_gdrive_bronze.py`
1. **Leitura:** `spark.readStream.format("cloudFiles").option("cloudFiles.format", "binaryFile")` sobre
   o Volume, com `recursiveFileLookup` para aceitar subpastas.
2. **Filtro de extensões** sem diferenciar maiúsculas/minúsculas, por regex sobre `lower(path)`:
   `\.(jpe?g|png|pdf)$`. Assim, `IMG_001.JPG` também entra.
3. **Hash:** `sha2(content, 256)` vira o `file_hash`.
4. **Escrita:** `foreachBatch` → deduplica dentro do lote (`row_number` por hash) → `MERGE ... WHEN NOT MATCHED THEN INSERT`.
5. **Gatilho:** `trigger(availableNow=True)`: processa tudo o que é novo e encerra (modelo exigido no Serverless).

### 02 · `src/02_extracao_ia_silver.py`
1. **Pendentes:** `bronze LEFT ANTI JOIN silver.cupons_cabecalho` pelo `file_hash`, limitado a `max_cupons`
   e ordenado por `ingested_at`. Se `reprocessar_erros=true`, os status `ERRO_IA`/`JSON_INVALIDO` também
   entram.
2. **OCR:** `ai_parse_document(content, map('version','2.0','descriptionElementTypes',''))`. O texto de
   todos os elementos é concatenado e eventuais `error_status` são guardados. O resultado vai para
   `stg_extracao_parse` (Delta).
3. **IA:** três caminhos mutuamente exclusivos, gravados em `stg_extracao_ia`:
   - **TEXTO+IMAGEM:** foto com OCR ≥ 50 caracteres → `ai_query(modelo, prompt + texto, files => content, responseFormat => ...)`. O modelo recebe o texto **e** a foto, e usa a imagem para corrigir colunas desalinhadas pelo OCR.
   - **TEXTO:** PDF com texto → só o texto vai para o modelo.
   - **IMAGEM:** OCR vazio/curto numa foto → `ai_query(modelo, prompt, files => content, ...)` (multimodal).
   - **NENHUM:** PDF sem texto → não chama a IA.
4. **Validação e tipagem** (`from_json` com o mesmo schema em DDL):
   - chave de acesso: só dígitos, exatamente 44;
   - CNPJ: só dígitos;
   - data: tentativa em vários formatos (`yyyy-MM-dd HH:mm:ss`, ISO, `dd/MM/yyyy`...) e **descartada se for anterior a 2015 ou futura** (evita um cupom cair num mês errado da Gold);
   - valores: `DECIMAL` arredondado; categoria fora da lista vira `Outros`;
   - itens: `posexplode`, que gera o `numero_item`.
5. **Status e qualidade:** cálculo de `status_extracao`, `mensagem_erro` e `flag_divergencia_valor`.
6. **Gravação idempotente:** ver a [seção 8](#8-idempotência-por-que-nada-duplica).

### 03 · `src/03_modelagem_analitica_gold.sql`
Cria as views base (deduplicação por chave de acesso) e recria as três tabelas Gold com
`CREATE OR REPLACE TABLE`. Detalhes na [seção 11](#11-camada-gold-e-dashboards).

### 04 · `src/04_arquivar_lidos.py`
Última tarefa do job (só roda se os testes passarem). Move os arquivos lidos para `Cupons_Lidos` **no Volume e
no Google Drive**, com o mesmo padrão de nome nos dois lados:

```
/Volumes/cupons_fiscais_databricks/landing/cupons_raw/
├── (fotos ainda não lidas)
└── Cupons_Lidos/
    ├── 2026-12-15_2130_OK_PHOTO-2026-12-13-19-45-28 (1).jpg
    └── 2026-12-15_2157_OK_IMG_0515.jpg
```

| Situação do arquivo na raiz | Ação |
|---|---|
| Na Bronze e com status na Silver | Move como `<data da leitura>_<STATUS>_<nome>` e atualiza `file_path` na Bronze/Silver |
| Mesmo conteúdo (hash) de um arquivo já ingerido com outro nome | Move como `<agora>_DUPLICADO_<nome>` |
| Ainda não ingerido ou sem extração (ex.: além de `max_cupons`) | Permanece na raiz |

A ingestão Bronze ignora a subpasta `Cupons_Lidos` (filtro no Auto Loader), então nada é reprocessado.

No **Google Drive**, para cada arquivo de `landing.gdrive_arquivos` ainda não movido, a etapa usa o mesmo
prefixo (`<data>_<STATUS>` ou `<data>_DUPLICADO`) e move o arquivo de `Cupons` para `Cupons/Cupons_Lidos`.
Falhas de movimentação são refeitas na execução seguinte; arquivos apagados manualmente no Drive são marcados
como `NAO_ENCONTRADO_NO_DRIVE`.

### Testes · `tests/test_data_quality.sql`
Executa as regras de qualidade e **falha o job** (`raise_error`) se alguma regra bloqueante for violada.
Detalhes na [seção 10](#10-qualidade-de-dados).

---

## 7. A extração com IA

### Por que duas funções?
- **`ai_parse_document`** é especializada em ler documentos (layout, tabelas, OCR). Devolve texto fiel.
- **`ai_query`** com um LLM interpreta esse texto: entende que `2 UN x 8,49` é quantidade × preço, que a
  vírgula é decimal, que `FEIJAO CAR KICALDO` é "feijão carioca Kicaldo" e qual a categoria.

### Structured Outputs
O `responseFormat` usa `{"type": "json_schema", "strict": true, ...}`. Com isso o modelo **não consegue**
devolver campos extras, omitir campos obrigatórios ou inventar categorias:

```json
{
  "legivel": true,
  "chave_acesso": "35261212345678000190650010001234561000123456",
  "cnpj_emitente": "12.345.678/0001-90",
  "nome_estabelecimento": "SUPERMERCADO BOM PRECO LTDA",
  "data_emissao": "2026-12-03 18:42:15",
  "valor_subtotal": 119.80, "valor_desconto": 2.00, "valor_total": 117.80,
  "forma_pagamento": "PIX",
  "itens": [
    {
      "codigo_produto": "7896006716112",
      "descricao_produto": "ARROZ T1 CAMIL 5KG",
      "descricao_normalizada": "ARROZ BRANCO TIPO 1 5KG CAMIL",
      "quantidade": 1, "unidade": "UN", "valor_unitario": 27.90, "valor_total_item": 27.90,
      "categoria_ia": "Alimentação/Mercado"
    }
  ]
}
```

Os campos que podem faltar no cupom usam `"type": ["string", "null"]` / `["number", "null"]`.
O prompt orienta o modelo a **nunca inventar** valores.

### Categorias (`enum`)
`Alimentação/Mercado` · `Padaria` · `Hortifruti` · `Açougue` · `Bebidas` · `Limpeza` ·
`Higiene/Farmácia` · `Combustível` · `Restaurante/Lanche` · `Outros`

### Regras do prompt (resumo)
- Vírgula decimal no cupom → número JSON com ponto.
- **Datas em DD/MM/AA**: `13/12/26` é 13/12/2026, nunca 2013. Preferir a data completa do rodapé (autorização da NFC-e).
- Linhas `DESCONTO -x% R$ -0,40` abaixo de um produto **não são itens**: o valor vai para `valor_desconto`.
- Conferir a contagem com a linha "Qtde. total de itens" impressa no cupom.
- Padrão de linha de item: `Nº CÓDIGO DESCRIÇÃO QTD UN x VL.UNIT VL.TOTAL`. Todos os itens, na ordem;
  itens cancelados ficam de fora.
- `valor_total_item` é o valor impresso na linha; descontos vão somados em `valor_desconto`.
- `descricao_normalizada` em maiúsculas, sem acento, no padrão **TIPO + VARIANTE + TAMANHO + MARCA**, sempre
  igual para o mesmo produto. É o que permite comparar preços entre meses e mercados.
- Conteúdo que não é cupom ou está ilegível → `legivel=false`.

### Fallback multimodal
Cupons térmicos desbotam e fotos noturnas saem escuras. Quando o OCR devolve menos de 50 caracteres, a
**própria imagem** é enviada ao modelo multimodal (`files => content`), que tenta ler diretamente. Se nem
assim der, o cupom é marcado `ILEGIVEL`.

### Custo controlado
Cada chamada de IA é cobrada por token. As respostas são **materializadas em tabelas Delta de staging**
antes de qualquer transformação. O modelo é chamado **uma única vez por arquivo** e nunca mais (os
resultados ficam na Silver).

---

## 8. Idempotência: por que nada duplica

O pipeline pode rodar 1 ou 100 vezes por dia: o resultado é o mesmo.

| Onde | Mecanismo | Protege contra |
|---|---|---|
| Volume → Bronze | **Checkpoint do Auto Loader** | Reler o mesmo arquivo |
| Volume → Bronze | **`MERGE ON file_hash`** | A mesma foto enviada de novo com **outro nome** |
| Bronze → Silver | **`LEFT ANTI JOIN` por `file_hash`** | Chamar a IA de novo para algo já processado |
| Silver (itens) | **`MERGE ON (file_hash, numero_item)`** + remoção de itens órfãos | Itens duplicados ao reprocessar |
| Silver (cabeçalho) | **`MERGE ON file_hash`**, gravado **por último** | Execução interrompida no meio |
| Gold | Views com **`QUALIFY row_number()` por `chave_acesso`** | O **mesmo cupom fotografado duas vezes** (fotos diferentes, hashes diferentes) |

**Por que o cabeçalho é gravado por último?** Ele funciona como o "marcador de concluído". Se o job cair
depois de gravar os itens e antes do cabeçalho, o arquivo continua pendente (o anti-join não o encontra) e é
refeito por inteiro na próxima execução, sem duplicar nada, porque os itens usam `MERGE`.

---

## 9. Tratamento de erros e status de extração

Todo arquivo processado **sempre** ganha uma linha em `silver.cupons_cabecalho`, mesmo quando dá errado.
Por isso uma foto ruim nunca trava o pipeline e nunca é reprocessada sem fim.

| Status | Quando acontece | Volta a ser processado? |
|---|---|---|
| `OK` | Cupom extraído com sucesso | — |
| `ILEGIVEL` | A IA respondeu `legivel=false`, ou não há itens nem total | Não. Envie uma nova foto |
| `ERRO_PARSE` | PDF sem texto aproveitável e com erro no `ai_parse_document` | Não |
| `ERRO_IA` | A chamada ao modelo falhou (cota, timeout, endpoint) | Sim, com `reprocessar_erros=true` |
| `JSON_INVALIDO` | A resposta não pôde ser convertida para o schema | Sim, com `reprocessar_erros=true` |

`ai_query` é chamado com `failOnError => false`: uma falha numa linha vira `errorMessage` naquela linha,
em vez de derrubar o lote inteiro.

---

## 10. Qualidade de dados

### Na Silver
`flag_divergencia_valor` = `true` quando a soma dos itens menos os descontos difere do `valor_total` em mais
de **R$ 0,05**. Normalmente indica um item que a IA não leu.

### No notebook de testes
| Regra | Tipo |
|---|---|
| `file_hash` duplicado na Bronze e no cabeçalho | 🔴 bloqueante |
| `(file_hash, numero_item)` duplicado nos itens | 🔴 bloqueante |
| Item sem cabeçalho OK (órfão) | 🔴 bloqueante |
| Cabeçalho sem arquivo de origem na Bronze | 🔴 bloqueante |
| `status_extracao` fora do domínio | 🔴 bloqueante |
| `categoria_ia` fora das 10 categorias | 🔴 bloqueante |
| `chave_acesso` que não tem 44 dígitos | 🔴 bloqueante |
| Cupom OK sem `valor_total` | 🔴 bloqueante |
| Item sem descrição ou sem valor | 🔴 bloqueante |
| Valores negativos | 🔴 bloqueante |
| Cupom OK sem data ou sem estabelecimento | 🟡 informativo |
| `quantidade × valor_unitario ≠ valor_total_item` (> R$ 0,05) | 🟡 informativo |
| Cupons com `flag_divergencia_valor` | 🟡 informativo |

As regras **bloqueantes** fazem o job falhar com uma mensagem listando as violações. As **informativas**
aparecem só no relatório, porque cupons reais têm arredondamentos.

---

## 11. Camada Gold e dashboards

### Views base
- **`gold.vw_cupons_validos`:** cupons com `status_extracao = 'OK'` e data preenchida, deduplicados por
  `coalesce(chave_acesso, file_hash)`. Acrescenta `cupom_id`, `estabelecimento` e `mes_referencia`.
- **`gold.vw_itens_validos`:** itens desses cupons, com data, mês, estabelecimento e
  `produto` (= `descricao_normalizada`).

### `gold.gastos_mensais`
| Coluna | Descrição |
|---|---|
| `ano`, `mes`, `mes_referencia` | Período |
| `estabelecimento`, `cnpj_emitente` | Onde |
| `total_gasto`, `total_descontos` | Quanto |
| `qtd_cupons`, `ticket_medio` | Frequência e média |
| `cupons_com_divergencia` | Quantos cupons merecem conferência |

### `gold.gastos_por_categoria`
| Coluna | Descrição |
|---|---|
| `ano`, `mes`, `mes_referencia`, `categoria_ia` | Período e categoria |
| `total_gasto`, `qtd_itens`, `qtd_cupons` | Métricas |
| `percentual_participacao` | % da categoria no total do mês (`sum() over (partition by mes)`) |

### `gold.evolucao_preco_produtos`
| Coluna | Descrição |
|---|---|
| `produto`, `unidade`, `categoria_ia`, `estabelecimento` | O quê e onde |
| `ano`, `mes`, `mes_referencia` | Quando |
| `preco_minimo`, `preco_medio`, `preco_maximo` | Preço unitário no mês |
| `qtd_compras`, `quantidade_total` | Volume comprado |
| `preco_medio_anterior`, `variacao_percentual` | Comparação com a compra anterior no mesmo estabelecimento (`lag`) |

### Dashboard AI/BI (incluído no projeto)
O dashboard **"Finanças pessoais — cupons fiscais"** está versionado em
`dashboards/financas_cupons.lvdash.json` e é implantado e publicado pelo bundle (`resources.dashboards` no
`databricks.yml`), usando o *Serverless Starter Warehouse* e o schema `cupons_fiscais_databricks.gold`.
Para abrir: *Dashboards* no menu do Databricks, ou o link exibido por `databricks bundle summary --profile DEFAULT`.

| Página | Conteúdo | Fonte |
|---|---|---|
| **Visão geral** | KPIs (total gasto, economia em descontos, cupons lidos, ticket médio) | `gastos_mensais` |
| | Gasto por mês (empilhado por estabelecimento) e "Onde mais gastei" | `gastos_mensais` |
| | Gasto por categoria e participação das categorias no mês (100%) | `vw_itens_validos` |
| | Tabelas de detalhe: categoria × mês (% do mês) e estabelecimento × mês (com "cupons a conferir" em destaque) | `gastos_por_categoria`, `gastos_mensais` |
| **Inflação pessoal** | Filtros de produto e categoria, linha de preço médio por mês e estabelecimento | `evolucao_preco_produtos` |
| | Tabela de preços (mín./médio/máx., anterior e variação: vermelho = subiu, verde = caiu) | `evolucao_preco_produtos` |
| **Filtros** (globais) | Período (mês de referência) e estabelecimento, aplicados a todas as páginas | todas |

O filtro de estabelecimento não se aplica à tabela `gastos_por_categoria`, que não tem essa coluna. Os gráficos de
categoria usam `vw_itens_validos`, que tem, e por isso respondem ao filtro.

Para alterar o dashboard, edite pela UI e exporte o JSON (*⋮ → Export*) para `dashboards/`, ou edite o arquivo e
rode `databricks bundle deploy --profile DEFAULT`. O deploy sobrescreve a versão da UI.

### Genie (perguntas em linguagem natural)
O espaço Genie **"Finanças pessoais — cupons fiscais"** (id `01f1f8fad4411a379ee00dca01f4f12e`) responde perguntas em português sobre as
tabelas Gold, por exemplo "Quanto gastei este mês?", "Em qual mercado eu mais gastei?", "Quais produtos ficaram
mais caros?" ou "Quais itens comprei na última compra?". Para abrir: menu *Genie* do Databricks, ou o botão
**Ask Genie** no dashboard.

- Fontes: `gastos_mensais`, `gastos_por_categoria`, `evolucao_preco_produtos`, `vw_cupons_validos` e `vw_itens_validos`.
  Os cupons e os itens são ligados por `cupom_id`.
- A configuração fica versionada em `genie/financas_cupons.genie.json` e é gerada por `genie/gerar_genie_space.py`,
  que define descrições e sinônimos das colunas, colunas técnicas ocultas, SQLs de exemplo e instruções. Depois de
  editar, aplique com:
  ```bash
  python genie/gerar_genie_space.py
  python -c "import json;print(json.dumps({'serialized_space':open('genie/financas_cupons.genie.json',encoding='utf-8').read()}))" > /tmp/genie.json
  databricks genie update-space 01f1f8fad4411a379ee00dca01f4f12e --json @/tmp/genie.json --profile DEFAULT
  ```

Exemplos de consultas:
```sql
-- Top 10 produtos que mais subiram
SELECT produto, estabelecimento, mes_referencia, preco_medio_anterior, preco_medio, variacao_percentual
FROM cupons_fiscais_databricks.gold.evolucao_preco_produtos
WHERE variacao_percentual IS NOT NULL
ORDER BY variacao_percentual DESC
LIMIT 10;

-- Onde o mesmo produto é mais barato (último mês)
SELECT produto, estabelecimento, preco_medio
FROM cupons_fiscais_databricks.gold.evolucao_preco_produtos
WHERE mes_referencia = (SELECT max(mes_referencia) FROM cupons_fiscais_databricks.gold.evolucao_preco_produtos)
ORDER BY produto, preco_medio;
```

---

## 12. Guia de instalação em 5 passos

Depois de configurado, **nada depende do seu computador**: o celular salva a foto no Google Drive e o
job do Databricks, agendado de hora em hora, faz o resto na nuvem.

### Pré-requisitos
- Conta no [Databricks Free Edition](https://www.databricks.com/learn/free-edition).
- [Databricks CLI](https://docs.databricks.com/dev-tools/cli/install.html) v0.250+ (só para instalar e manter).
- Conta Google com o Google Drive e acesso ao [Google Cloud Console](https://console.cloud.google.com) (gratuito).

### Passo 1: instale e autentique a CLI
```powershell
winget install Databricks.DatabricksCLI
databricks auth login --host https://<seu-workspace>.cloud.databricks.com --profile DEFAULT
```
O bundle usa o perfil `DEFAULT` (`targets.prod.workspace.profile` no `databricks.yml`).

### Passo 2: crie a conta de serviço do Google e compartilhe a pasta
1. No [Google Cloud Console](https://console.cloud.google.com), crie um projeto (ex.: `cupons-databricks`).
2. Em *APIs e serviços*, ative a **Google Drive API**.
3. Em *IAM e administrador → Contas de serviço*, crie uma conta de serviço e gere uma **chave JSON**.
   Ela tem um e-mail como `nome@projeto.iam.gserviceaccount.com`.
4. No Google Drive, crie a pasta **`Cupons`** e compartilhe-a com esse e-mail como **Editor**. A permissão de
   Editor é necessária para mover os arquivos lidos para `Cupons/Cupons_Lidos`.

### Passo 3: guarde a chave no Databricks Secrets
```powershell
databricks secrets create-scope cupons_fiscais --profile DEFAULT
Get-Content .\minha-chave.json -Raw | databricks secrets put-secret cupons_fiscais gdrive_service_account --profile DEFAULT
```
Depois disso, **apague o arquivo JSON do computador** (ou guarde-o fora de qualquer pasta versionada).
O `.gitignore` bloqueia `*.json`, mas a chave dá acesso à pasta do Drive.

### Passo 4: implante e rode
```powershell
git clone https://github.com/<usuario>/cupons_fiscais_databricks.git
cd cupons_fiscais_databricks
databricks bundle validate --profile DEFAULT
databricks bundle deploy   --profile DEFAULT
databricks bundle run cupons_fiscais_pipeline --profile DEFAULT   # primeira execução: cria a estrutura
```
```sql
SELECT status_extracao, count(*) FROM cupons_fiscais_databricks.silver.cupons_cabecalho GROUP BY 1;
SELECT * FROM cupons_fiscais_databricks.gold.gastos_mensais ORDER BY mes_referencia DESC;
```
- *Sem permissão para criar catálogos?* Use `--var catalog=workspace` no deploy.
- *Mais de uma pasta chamada `Cupons` visível para a conta de serviço?* Informe o ID da pasta no parâmetro
  `gdrive_pasta_id` do job (o ID é a parte final da URL da pasta no Drive).

### Passo 5: use no dia a dia e crie o dashboard
1. **Celular → Drive:** abra a foto do cupom → **Compartilhar** → **Drive** → pasta **`Cupons`**.
   No Android, o botão também pode aparecer como "Salvar no Drive"; funciona também direto da câmera.
   ⚠️ **Qualidade importa:** o WhatsApp comprime fotos enviadas normalmente. Para cupons longos, envie como
   **Documento** ou em **HD**, ou salve direto da câmera no Drive.
2. **Pronto.** Na próxima execução agendada (de hora em hora), o job baixa a foto, lê com IA, atualiza a Gold
   e move a foto para `Cupons/Cupons_Lidos` no Drive, renomeada com a data da leitura e o status:

   | Nome em `Cupons/Cupons_Lidos` | Significado |
   |---|---|
   | `2026-12-15_2157_OK_IMG_0515.jpg` | Lido com sucesso em 15/12/2026 às 21:57 |
   | `2026-12-15_2157_ILEGIVEL_IMG_0516.jpg` | Não deu para ler: fotografe de novo e coloque a nova foto em `Cupons` |
   | `2026-12-15_2157_DUPLICADO_copia.jpg` | Mesma foto (mesmo conteúdo) de um arquivo já enviado antes |

   ```
   Google Drive                              Databricks (Volume landing/cupons_raw)
   Cupons/                                   cupons_raw/
   ├── (fotos ainda não lidas)               ├── (fotos ainda não lidas)
   └── Cupons_Lidos/                         └── Cupons_Lidos/
       └── 2026-12-15_2157_OK_IMG_0515.jpg       └── 2026-12-15_2157_OK_IMG_0515.jpg
   ```
3. **Dashboard:** *Dashboards → Create dashboard*, usando as tabelas de `gold` (sugestões na
   [seção 11](#11-camada-gold-e-dashboards)).

**Agendamento:** de hora em hora (`0 0 * * * ?`, America/Sao_Paulo), **ativo**. Para mudar, use as variáveis
`agendamento` e `status_agendamento` no deploy, por exemplo diário às 7h:
`databricks bundle deploy --profile DEFAULT --var agendamento="0 0 7 * * ?"`. Uma execução sem fotos novas leva
1 a 2 minutos de compute serverless.

**Fotos de iPhone (HEIC):** o iPhone pode gravar HEIC mesmo com extensão `.jpg`, e as AI Functions não leem
esse formato. O notebook `00b_baixar_google_drive` detecta o HEIC pela assinatura do arquivo e converte para
JPEG na nuvem (`pillow-heif`).

**Alternativa sem Google Drive:** envie a foto direto ao Volume (Catalog Explorer →
`cupons_fiscais_databricks` → `landing` → `cupons_raw` → *Upload to this volume*). Se o segredo
`cupons_fiscais/gdrive_service_account` não existir, a etapa do Drive é ignorada e o resto funciona igual.

---

## 13. Operação do dia a dia

| Tarefa | Como |
|---|---|
| Adicionar cupons | Salve a foto na pasta `Cupons` do Google Drive (pelo celular). Em até 1 hora ela é lida e vai para `Cupons/Cupons_Lidos` renomeada |
| Saber o que já foi lido | Pasta `Cupons_Lidos`: data/hora da leitura e status no início do nome |
| Rodar agora (sem esperar o agendamento) | `databricks bundle run cupons_fiscais_pipeline --profile DEFAULT`, ou *Run now* no job pela UI/app do Databricks |
| Reprocessar falhas transitórias | `databricks bundle run cupons_fiscais_pipeline --profile DEFAULT --params reprocessar_erros=true` |
| Reprocessar um cupom específico | `DELETE FROM cupons_fiscais_databricks.silver.cupons_cabecalho WHERE file_name = '...'` e rode o job |
| Ver o que a IA leu | Colunas `texto_ocr` e `resposta_ia` de `silver.cupons_cabecalho` |
| Conferir cupons suspeitos | `SELECT * FROM silver.cupons_cabecalho WHERE flag_divergencia_valor` |
| Trocar o modelo | `--var modelo_ia=system.ai.<modelo>` no deploy, ou o parâmetro `modelo_ia` do job |
| Alterar código | Edite os arquivos, `bundle deploy`, commit no Git |

---

## 14. Parâmetros e configuração

### Variáveis do bundle (`databricks.yml`)
| Variável | Padrão | Descrição |
|---|---|---|
| `catalog` | `cupons_fiscais_databricks` | Catálogo de destino |
| `modelo_ia` | `system.ai.llama-4-maverick` | Endpoint do `ai_query` (precisa ser multimodal para o fallback) |

### Parâmetros do job (repassados aos widgets dos notebooks)
| Parâmetro | Padrão | Descrição |
|---|---|---|
| `catalog` | `${var.catalog}` | Catálogo |
| `modelo_ia` | `${var.modelo_ia}` | Modelo |
| `reprocessar_erros` | `false` | Reprocessa `ERRO_IA` e `JSON_INVALIDO` |
| `max_cupons` | `200` | Máximo de arquivos por execução (custo/cota) |

### Modelos disponíveis
```powershell
databricks serving-endpoints list --profile DEFAULT -o json | Select-String '"name"'
```
Modelos testados: `system.ai.llama-4-maverick` e `databricks-llama-4-maverick`. Ambos funcionam com
`json_schema` e imagem.

---

## 15. Custos, cotas e privacidade

- **Custo por cupom:** 1 chamada a `ai_parse_document` + 1 a `ai_query`, uma única vez por arquivo.
- **Cotas do Free Edition:** há limites diários de compute e de AI Functions. O `max_cupons` evita estourar a
  cota num lote grande; o restante entra na próxima execução.
- **Privacidade:** cupons podem conter CPF e outros dados pessoais.
  - o `.gitignore` impede versionar qualquer `.jpg/.jpeg/.png/.pdf`;
  - os dados ficam no seu workspace, sob as permissões do Unity Catalog;
  - as AI Functions rodam dentro do Databricks, sem chaves de API externas;
  - mantenha este repositório **privado** se adicionar qualquer dado real.

---

## 16. Troubleshooting

| Sintoma | Causa provável / solução |
|---|---|
| `403 ... no longer available. Use Unity Catalog model services` | Use `system.ai.<modelo>` em `modelo_ia`. Em workspaces antigos, o inverso: `databricks-<modelo>` |
| `the input endpointName should be a foldable STRING` | O endpoint do `ai_query` precisa ser literal; o notebook já trata isso via widget |
| `ai_parse_document` não encontrado | Requer runtime 17.3+. No Serverless já vem; em cluster clássico, atualize o DBR |
| Catálogo não pode ser criado | Use `--var catalog=workspace` |
| Muitos `ILEGIVEL` | Boa luz, cupom inteiro no quadro, sem dobras. Cupons térmicos desbotam: fotografe logo |
| Cupom longo com itens errados e `flag_divergencia_valor = true` | O WhatsApp **comprime** a foto (ex.: 364×1600 px para 48 itens = letras com ~4 px). Envie como **Documento** (📎 → Documento) ou em **HD**, ou salve direto da câmera no Drive. Em cupons muito longos, tire 2 fotos (metade de cima e de baixo) |
| `flag_divergencia_valor = true` | Confira `texto_ocr`/`resposta_ia`; a IA pode ter perdido um item |
| Testes de qualidade falharam | A mensagem do job lista as regras; rode `tests/test_data_quality.sql` para o relatório |
| `Pasta 'Cupons' não encontrada no Google Drive` | Compartilhe a pasta com o e-mail da conta de serviço (Editor) |
| `Há N pastas chamadas 'Cupons'` | Informe o ID da pasta no parâmetro `gdrive_pasta_id` |
| Foto continua em `Cupons` no Drive | Ainda não foi lida (aguarde a próxima hora), o job falhou (veja *Jobs & Pipelines*) ou passou do `max_cupons` |
| `403` ao mover no Drive | A conta de serviço precisa ser **Editor** da pasta, não Leitor |
| Arquivo novo não foi ingerido | Verifique a extensão (jpg/jpeg/png/pdf) e se ele está dentro de `landing/cupons_raw` |

---

## 17. Validação realizada

O pipeline foi implantado e executado de ponta a ponta num workspace Databricks Free Edition (AWS) com
cupons sintéticos:

| Cenário | Resultado |
|---|---|
| Cupom NFC-e com 7 itens (PNG) | ✅ `OK`, via `TEXTO`: itens, chave de 44 dígitos, CNPJ, data, subtotal R$ 119,80, desconto R$ 2,00, total R$ 117,80 e PIX corretos. Categorias corretas (Hortifruti, Limpeza, Padaria, Higiene/Farmácia...) |
| Foto borrada/sem conteúdo | ✅ OCR vazio → fallback `IMAGEM` → `ILEGIVEL`, sem travar o job |
| Mesma foto com outro nome (`.PNG` maiúsculo) | ✅ Deduplicada pelo hash: Bronze continuou com 2 linhas |
| Segundo cupom (`.JPG` maiúsculo, outro mês e mercado) | ✅ Processado; Gold com 2 meses e comparação de preço do mesmo produto entre mercados |
| Reexecução do job | ✅ Contagens inalteradas, sem novas chamadas de IA |
| Reexecução com `reprocessar_erros=true` | ✅ Nada a reprocessar |
| Testes de qualidade | ✅ Nenhuma violação bloqueante |

---

## 18. Próximos passos

- [ ] Dashboard AI/BI versionado no bundle (`resources.dashboards`).
- [ ] Orçamento mensal por categoria, com alerta (Databricks SQL Alerts) ao ultrapassar o limite.
- [ ] Consulta ao QR Code / chave de acesso no portal da SEFAZ para validar os valores extraídos.
- [ ] Espaço **Genie** sobre a Gold para perguntas em linguagem natural ("quanto gastei com carne em novembro?").
- [ ] Target `prod` no bundle (`mode: production`) com agendamento ativo.
