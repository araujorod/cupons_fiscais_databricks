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
| 🔄 Sincronização | O Google Drive para Desktop espelha a pasta no PC; um script envia só as fotos novas para um **Volume** do Unity Catalog |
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
        B --> C[💻 Drive para Desktop<br/>pasta local]
        C -->|sync_gdrive_to_volume.ps1<br/>databricks fs cp| D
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
    S[00 setup_unity_catalog] --> B[01 ingestao_bronze] --> SV[02 extracao_ia_silver] --> GD[03 modelagem_gold] --> T[testes_qualidade] --> A[04 arquivar_lidos]
```

Um único job (`cupons_fiscais_pipeline`) executa as 6 tarefas em sequência. Cada tarefa é um notebook e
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
| Integração com o Drive | Drive para Desktop + script PowerShell | O conector nativo de Google Drive (Lakeflow Connect) normalmente não existe no Free Edition |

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
├── databricks.yml                      # Asset Bundle: variáveis, job serverless, agendamento, target dev
├── .gitignore                          # Ignora .databricks/ e QUALQUER imagem/PDF (dados pessoais)
├── scripts/
│   ├── sync_gdrive_to_volume.ps1       # Pasta local do Google Drive → Volume (somente arquivos novos)
│   └── converter_heic.py               # Converte fotos HEIC do iPhone para JPEG antes do envio
├── src/
│   ├── 00_setup_unity_catalog.sql      # Catálogo, schemas, volumes e tabelas Bronze/Silver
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
Última tarefa do job (só roda se os testes passarem). Move os arquivos da **raiz** do Volume
`landing.cupons_raw` para a subpasta `Cupons_Lidos`, com o mesmo padrão de nome usado no Drive:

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

### Sugestão de dashboard (Databricks AI/BI)
| Visual | Fonte | Configuração |
|---|---|---|
| KPI "Gasto do mês" | `gastos_mensais` | `sum(total_gasto)` filtrado pelo mês atual |
| Linha: gasto por mês | `gastos_mensais` | X = `mes_referencia`, Y = `sum(total_gasto)` |
| Barras: top estabelecimentos | `gastos_mensais` | X = `estabelecimento`, Y = `sum(total_gasto)` |
| Barras empilhadas 100%: categorias | `gastos_por_categoria` | X = `mes_referencia`, Y = `total_gasto`, cor = `categoria_ia` |
| Tabela: inflação pessoal | `evolucao_preco_produtos` | `produto`, `estabelecimento`, `preco_medio`, `variacao_percentual` |
| Linha: preço de um produto | `evolucao_preco_produtos` | Filtro = `produto`, X = `mes_referencia`, Y = `preco_medio`, cor = `estabelecimento` |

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

### Pré-requisitos
- Conta no [Databricks Free Edition](https://www.databricks.com/learn/free-edition).
- [Databricks CLI](https://docs.databricks.com/dev-tools/cli/install.html) v0.250+.
- Windows com PowerShell (para o script de sincronização) e o Google Drive para Desktop.

### Passo 1: instale e autentique a CLI
```powershell
winget install Databricks.DatabricksCLI
databricks auth login --host https://<seu-workspace>.cloud.databricks.com --profile DEFAULT
```
O bundle usa o perfil `DEFAULT` (`targets.dev.workspace.profile` no `databricks.yml`).

### Passo 2: implante o bundle e crie a estrutura
```powershell
git clone https://github.com/<usuario>/cupons_fiscais_databricks.git
cd cupons_fiscais_databricks
databricks bundle validate -t dev --profile DEFAULT
databricks bundle deploy   -t dev --profile DEFAULT
databricks bundle run cupons_fiscais_pipeline -t dev --profile DEFAULT
```
A primeira execução cria catálogo, schemas, volumes e tabelas. Como ainda não há fotos, a Silver informa
"Nada a processar".

- *Sem CLI?* Importe os arquivos de `src/` e `tests/` em **Workspace → Import**, rode
  `00_setup_unity_catalog` e crie o job pela UI, com as tasks na mesma ordem.
- *Sem permissão para criar catálogos?* Rode com `--var catalog=workspace`.

### Passo 3: conecte o Google Drive
1. **WhatsApp → Drive (celular):** abra a foto → **Compartilhar** → **Drive** → pasta `Cupons`.
   ⚠️ **Qualidade importa:** o WhatsApp comprime fotos enviadas normalmente. Para cupons longos, envie a foto
   como **Documento** ou em **HD**, ou salve direto da câmera para o Drive. No
   Android, o botão também pode aparecer como "Salvar no Drive".
2. **Drive → PC:** instale o [Google Drive para Desktop](https://www.google.com/drive/download/). A pasta
   aparece como `G:\Meu Drive\Cupons`.
3. **PC → Databricks:**
   ```powershell
   .\scripts\sync_gdrive_to_volume.ps1 -PastaLocal "G:\Meu Drive\Cupons"          # envia, processa e move os lidos
   .\scripts\sync_gdrive_to_volume.ps1 -PastaLocal "G:\Meu Drive\Cupons" -SemJob  # só envia
   ```
4. **(Opcional) Automatize** com o Agendador de Tarefas do Windows:
   ```powershell
   $script = "<caminho-do-repo>\scripts\sync_gdrive_to_volume.ps1"
   $acao = New-ScheduledTaskAction -Execute "powershell.exe" `
       -Argument "-ExecutionPolicy Bypass -File `"$script`" -PastaLocal `"G:\Meu Drive\Cupons`""
   $gatilho = New-ScheduledTaskTrigger -Once -At (Get-Date) -RepetitionInterval (New-TimeSpan -Hours 1)
   Register-ScheduledTask -TaskName "Cupons para Databricks" -Action $acao -Trigger $gatilho
   ```

**Como o script funciona:**
1. Lista os arquivos que já estão no Volume (`databricks fs ls`), compara pelo nome e envia só os novos
   (`databricks fs cp`).
2. Roda o job `cupons_fiscais_pipeline` e espera terminar.
3. Consulta no Databricks o resultado de cada arquivo e **move os já lidos** para a pasta
   `Cupons_Lidos`, **dentro da própria pasta `Cupons`**, renomeados com a **data/hora da leitura** e o **status**:

   | Nome na pasta `Cupons_Lidos` | Significado |
   |---|---|
   | `2026-12-15_2157_OK_IMG_0515.jpg` | Lido com sucesso em 15/12/2026 às 21:57 |
   | `2026-12-15_2157_ILEGIVEL_IMG_0516.jpg` | Não deu para ler: fotografe de novo e coloque a nova foto em `Cupons` |
   | `2026-12-15_2157_DUPLICADO_copia.jpg` | Mesma foto (mesmo conteúdo) de um arquivo já enviado antes |

   Estrutura resultante no Drive (o Volume do Databricks fica igual):
   ```
   G:\Meu Drive\Cupons\
   ├── (fotos ainda não lidas)
   └── Cupons_Lidos\
       ├── 2026-12-15_2130_OK_PHOTO-2026-12-13-19-45-28 (1).jpg
       └── 2026-12-15_2157_OK_IMG_0515.jpg
   ```

   Assim, **a raiz da pasta `Cupons` fica só com o que ainda será lido**. Arquivos que ficaram para a próxima
   execução (por exemplo, além do limite `max_cupons`) continuam nela. Se o job falhar, nada é movido.
   Para usar outra pasta de destino, passe `-PastaLidos "G:\Meu Drive\<pasta>"`.

Duplicatas de conteúdo são resolvidas pelo hash no pipeline.

**Fotos de iPhone (HEIC):** o iPhone pode gravar HEIC mesmo com extensão `.jpg`, e as AI Functions não
leem esse formato. O script detecta o HEIC pela assinatura do arquivo e o converte para JPEG antes do envio
(`scripts/converter_heic.py`). Pré-requisito, uma única vez: `pip install pillow pillow-heif`.

**Alternativas:**
- **Upload manual:** Catalog Explorer → `cupons_fiscais_databricks` → `landing` → `cupons_raw` →
  *Upload to this volume*.
- **Conector nativo** (Lakeflow Connect / Google Drive), se disponível no seu workspace: em *Data Ingestion*,
  aponte a pasta para o Volume `landing.cupons_raw`.

### Passo 4: rode e confira
```powershell
databricks bundle run cupons_fiscais_pipeline -t dev --profile DEFAULT
```
```sql
SELECT status_extracao, count(*) FROM cupons_fiscais_databricks.silver.cupons_cabecalho GROUP BY 1;
SELECT * FROM cupons_fiscais_databricks.gold.gastos_mensais ORDER BY mes_referencia DESC;
```

### Passo 5: agende e crie o dashboard
- O job já vem com agendamento **diário às 07:00 (America/Sao_Paulo)**, porém **pausado**. Ative em
  *Jobs & Pipelines → cupons_fiscais_pipeline → Schedules & Triggers → Unpause*.
  - Para rodar de hora em hora, use o cron `0 0 * * * ?`.
  - O target `dev` usa `mode: development`, que mantém agendamentos pausados no deploy; ative pela UI.
- Crie o dashboard em *Dashboards → Create dashboard*, usando as tabelas de `gold` (sugestões na
  [seção 11](#11-camada-gold-e-dashboards)).

---

## 13. Operação do dia a dia

| Tarefa | Como |
|---|---|
| Adicionar cupons | Coloque a foto em `Cupons` e rode `sync_gdrive_to_volume.ps1` (ou deixe o Agendador do Windows rodar): ela vai para `Cupons_Lidos` renomeada |
| Saber o que já foi lido | Pasta `Cupons_Lidos`: data/hora da leitura e status no início do nome |
| Rodar agora | `databricks bundle run cupons_fiscais_pipeline -t dev --profile DEFAULT` |
| Reprocessar falhas transitórias | `... bundle run cupons_fiscais_pipeline -t dev --profile DEFAULT --params reprocessar_erros=true` |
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
| `Não foi possível listar dbfs:/Volumes/...` no script | Rode o job (ou o notebook 00) antes, para criar o Volume |
| Muitos `ILEGIVEL` | Boa luz, cupom inteiro no quadro, sem dobras. Cupons térmicos desbotam: fotografe logo |
| Cupom longo com itens errados e `flag_divergencia_valor = true` | O WhatsApp **comprime** a foto (ex.: 364×1600 px para 48 itens = letras com ~4 px). Envie como **Documento** (📎 → Documento) ou em **HD**, ou salve direto da câmera no Drive. Em cupons muito longos, tire 2 fotos (metade de cima e de baixo) |
| `flag_divergencia_valor = true` | Confira `texto_ocr`/`resposta_ia`; a IA pode ter perdido um item |
| Testes de qualidade falharam | A mensagem do job lista as regras; rode `tests/test_data_quality.sql` para o relatório |
| `Falha ao converter ... pillow-heif` no script | Instale o conversor: `pip install pillow pillow-heif` |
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
