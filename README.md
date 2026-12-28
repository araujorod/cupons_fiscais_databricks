<div align="center">

# 🧾 Cupons Fiscais → Databricks

**Finanças pessoais a partir de fotos de cupons fiscais, com IA nativa do Databricks.**

Fotografe o cupom, salve no Google Drive e, na próxima hora, seus gastos aparecem organizados por mês,
estabelecimento e categoria, junto com a **evolução do preço de cada produto** (sua inflação pessoal).
Você consulta tudo num dashboard ou faz perguntas em português ao Genie.

![Databricks](https://img.shields.io/badge/Databricks-Free%20Edition-FF3621?logo=databricks&logoColor=white)
![Serverless](https://img.shields.io/badge/compute-Serverless-0072B2)
![Unity Catalog](https://img.shields.io/badge/governança-Unity%20Catalog-009E73)
![Delta Lake](https://img.shields.io/badge/storage-Delta%20Lake-00ADD4)
![AI Functions](https://img.shields.io/badge/IA-ai__parse__document%20%2B%20ai__query-CC79A7)
![Bundles](https://img.shields.io/badge/deploy-Asset%20Bundles-E69F00)
![Status](https://img.shields.io/badge/status-em%20produção-success)

</div>

---

## Sumário

1. [Visão geral](#1-visão-geral)
2. [Funcionalidades](#2-funcionalidades)
3. [Arquitetura](#3-arquitetura)
4. [Stack e decisões de projeto](#4-stack-e-decisões-de-projeto)
5. [Estrutura do repositório](#5-estrutura-do-repositório)
6. [Modelo de dados](#6-modelo-de-dados)
7. [Etapas do pipeline](#7-etapas-do-pipeline)
8. [Extração com IA](#8-extração-com-ia)
9. [Idempotência](#9-idempotência)
10. [Tratamento de erros](#10-tratamento-de-erros)
11. [Qualidade de dados](#11-qualidade-de-dados)
12. [Camada Gold](#12-camada-gold)
13. [Dashboard AI/BI](#13-dashboard-aibi)
14. [Genie: perguntas em linguagem natural](#14-genie-perguntas-em-linguagem-natural)
15. [Instalação](#15-instalação)
16. [Operação do dia a dia](#16-operação-do-dia-a-dia)
17. [Configuração](#17-configuração)
18. [Custos, cotas, segurança e privacidade](#18-custos-cotas-segurança-e-privacidade)
19. [Troubleshooting](#19-troubleshooting)
20. [Validação e status do projeto](#20-validação-e-status-do-projeto)
21. [Histórico de evolução](#21-histórico-de-evolução)
22. [Roadmap](#22-roadmap)
23. [Contribuindo](#23-contribuindo)
24. [Licença](#24-licença)

---

## 1. Visão geral

### O problema
Um cupom fiscal brasileiro (NFC-e ou CF-e SAT) diz onde, quando, o que e por quanto cada item foi comprado.
Mesmo assim, ele acaba esquecido na carteira ou vira uma foto perdida no celular. Passar isso para uma
planilha à mão é trabalhoso demais para virar hábito.

### A solução
Um pipeline de dados ponta a ponta, **100% na nuvem**, que roda no **Databricks Free Edition**:

| Etapa | O que acontece |
|---|---|
| 📱 **Captura** | Você fotografa o cupom e salva na pasta `Cupons` do Google Drive (pelo WhatsApp, pela câmera ou pelo app do Drive) |
| 🔄 **Download** | Um job agendado de hora em hora baixa as fotos novas pela **API do Google Drive**, com uma conta de serviço. Fotos HEIC do iPhone são convertidas para JPEG |
| 🥉 **Bronze** | O **Auto Loader** registra cada arquivo novo (binário + hash SHA-256) |
| 🥈 **Silver** | `ai_parse_document` faz o OCR e `ai_query` estrutura o cupom num JSON validado por schema: cabeçalho, itens e categoria de cada item |
| 🥇 **Gold** | Tabelas analíticas: gasto mensal, gasto por categoria e evolução de preços |
| ✅ **Testes** | Regras de qualidade rodam ao final e bloqueiam o job se algo estiver inconsistente |
| 📦 **Arquivamento** | As fotos lidas vão para `Cupons/Cupons_Lidos` no Drive e no Volume, renomeadas com a data da leitura e o status |
| 📊 **Consumo** | Dashboard AI/BI publicado e espaço **Genie** para perguntas em português |

### Perguntas que o projeto responde
- Quanto gastei por mês? Em qual mercado? Qual é o meu ticket médio?
- Quanto pesam **Hortifruti**, **Açougue** e **Limpeza** no meu orçamento?
- Quanto subiu o **arroz 5 kg** nos últimos meses, e em qual mercado ele está mais barato?
- Quanto economizei com descontos?
- O que comprei na última ida ao mercado?

---

## 2. Funcionalidades

- **Ingestão automática pelo Google Drive**, sem precisar de computador ligado (API do Drive + conta de serviço + Databricks Secrets).
- **Fotos HEIC do iPhone**, detectadas pela assinatura do arquivo mesmo com extensão `.jpg` e convertidas na nuvem.
- **OCR + LLM com Structured Outputs**: o modelo responde em JSON Schema `strict`, com `enum` de 10 categorias.
- **Leitura multimodal**: o modelo recebe o texto do OCR **e** a imagem, e usa a imagem para corrigir colunas desalinhadas. Se o OCR falhar, ele lê só a imagem.
- **Resiliência a bloqueio do OCR**: se o workspace perder o acesso ao `ai_parse_document`, as fotos continuam sendo lidas só pela imagem (`IMAGEM_SEM_OCR`), sem parar o job.
- **Notificações por e-mail**: aviso quando o job falha e resumo de cada cupom lido (como foi lido, status e se precisa conferir).
- **Normalização de produtos** (`ARROZ T1 CAMIL 5KG` → `ARROZ BRANCO TIPO 1 5KG CAMIL`), que permite comparar preços entre meses e mercados.
- **Validações de negócio**: chave de acesso com 44 dígitos, CNPJ, datas no formato DD/MM/AA, conferência da soma dos itens com o total (tolerância de R$ 0,05).
- **Idempotência total**: reexecutar o job não duplica dados nem chama a IA de novo. Fotos repetidas com outro nome são detectadas pelo hash.
- **Status de extração** (`OK`, `ILEGIVEL`, `ERRO_IA`...): uma foto ruim nunca trava o pipeline.
- **Testes de qualidade** que falham o job, com regras bloqueantes e informativas.
- **Arquivamento rastreável**: `2026-12-15_2157_OK_IMG_0001.jpg`, `..._ILEGIVEL_...`, `..._DUPLICADO_...`.
- **Dashboard AI/BI** versionado e publicado pelo bundle.
- **Espaço Genie** configurado com sinônimos, exemplos e instruções em português.
- **Infraestrutura como código** com Databricks Asset Bundles.

---

## 3. Arquitetura

```mermaid
flowchart LR
    subgraph Captura
        A[📱 Foto do cupom] --> B[☁️ Google Drive<br/>pasta Cupons]
    end

    subgraph DBX["Databricks Free Edition · Serverless"]
        subgraph UC["Unity Catalog · cupons_fiscais_databricks"]
            D[(📁 Volume<br/>landing.cupons_raw)]
            D -->|Auto Loader<br/>binaryFile| E[(🥉 bronze.cupons_brutos)]
            E -->|ai_parse_document<br/>+ ai_query| F[(🥈 silver.cupons_cabecalho)]
            E --> G[(🥈 silver.cupons_itens)]
            F & G --> DC[(🥈 silver.fornecedores<br/>silver.produtos_dicionario)]
            F & G & DC --> V[[gold.vw_cupons_validos<br/>gold.vw_itens_validos]]
            V --> FO[(🥇 fornecedores)]
            V --> H[(🥇 gastos_mensais)]
            V --> I[(🥇 gastos_por_categoria)]
            V --> J[(🥇 evolucao_preco_produtos)]
        end
        S[🔐 Secrets<br/>cupons_fiscais] -.-> D
    end

    B -->|API do Drive<br/>conta de serviço| D
    R[🏛️ BrasilAPI<br/>dados da Receita] -->|1 consulta por CNPJ| DC
    D -.->|arquiva lidos| B
    H & I & J & V --> K[📊 Dashboard AI/BI]
    H & I & J & V --> L[💬 Genie]
```

### Orquestração

```mermaid
flowchart LR
    V[00a verificar_arquivos] --> C{tem_arquivos?} -->|sim| S[00 setup_unity_catalog] --> D[00b baixar_google_drive] --> B[01 ingestao_bronze] --> SV[02 extracao_ia_silver] --> DS[03a dicionarios_silver] --> GD[03 modelagem_gold] --> T[testes_qualidade] --> A[04 arquivar_lidos]
```

Um único job, `cupons_fiscais_pipeline`, executa as tarefas em sequência:
- A primeira tarefa, `verificar_arquivos`, confere se há foto ou PDF novo na pasta `Cupons` do Drive (ou pendente no
  Volume). Se não houver, a `condition_task` `tem_arquivos` encerra a execução com sucesso em segundos, sem ligar
  OCR, IA, Gold, testes e arquivamento. Os parâmetros `forcar_execucao=true` e `reprocessar_erros=true` sempre liberam a execução.
- O agendamento padrão é **de hora em hora** (fuso America/Sao_Paulo), e o job aceita apenas uma execução por vez (`max_concurrent_runs: 1`).
- Cada tarefa é um notebook e roda em **compute Serverless**, então não há cluster para gerenciar.
- O arquivamento só acontece se os testes de qualidade passarem.
- Se uma execução falhar, o Databricks envia um **e-mail** para o usuário que fez o deploy (`email_notifications.on_failure`).
- Um **SQL Alert** (`resumo_leitura_cupons`) roda aos 40 minutos de cada hora e envia por e-mail a lista de cupons
  processados na última hora. Se nenhum cupom foi lido, nenhum e-mail é enviado.

---

## 4. Stack e decisões de projeto

| Tema | Escolha | Motivo |
|---|---|---|
| Plataforma | Databricks **Free Edition** | Gratuito, com Unity Catalog, Serverless, AI Functions, AI/BI e Genie |
| Compute | **Serverless** (notebooks como tasks de job) | O Free Edition não tem clusters clássicos; sem `dbutils.fs.mount` nem `apt-get` |
| Governança | **Unity Catalog**: catálogo, schemas, Managed Volumes e Secrets | Permissões, linhagem e organização centralizadas |
| Armazenamento | **Delta Lake** com *liquid clustering* (`CLUSTER BY file_hash`) | `MERGE` eficiente pela chave de idempotência |
| Ingestão | **Auto Loader** (`cloudFiles`, `binaryFile`) com `trigger(availableNow=True)` | Leitura incremental com checkpoint; `availableNow` é o modo suportado em Serverless |
| Integração com o Drive | **Google Drive API v3** chamada pelo próprio job (`google-auth`) | Roda sem computador ligado; o conector nativo (Lakeflow Connect) normalmente não está disponível no Free Edition |
| OCR | `ai_parse_document` (v2.0) | Função nativa, sem chave de API, lê imagem e PDF |
| Estruturação | `ai_query` com `responseFormat` = `json_schema` (`strict`) | O modelo é obrigado a seguir o schema, inclusive o `enum` de categorias |
| Modelo | `system.ai.llama-4-maverick` (configurável) | Disponível no Free Edition e **multimodal** |
| Consumo | **AI/BI Dashboards** + **Genie** | BI e perguntas em linguagem natural nativos, sobre as mesmas tabelas Gold |
| Deploy | **Databricks Asset Bundles** (`databricks.yml`) | Job, agendamento e dashboard como código, versionados no Git |

### Nome do catálogo
O catálogo padrão é `cupons_fiscais_databricks`. Os notebooks montam os nomes de objetos com crases
(`IDENTIFIER('`' || :catalog || '`')` no SQL e `fq(schema, tabela)` no PySpark). Assim, o parâmetro `catalog`
aceita qualquer nome, inclusive `workspace` em contas que não podem criar catálogos.

---

## 5. Estrutura do repositório

```text
cupons_fiscais_databricks/
├── README.md                            # Este documento
├── ROTEIRO.md                           # Próximos passos priorizados (retomada do projeto)
├── databricks.yml                       # Asset Bundle: variáveis, job serverless, agendamento, e-mails, alerta, dashboard, target prod
├── .gitignore                           # Bloqueia imagens/PDF (dados pessoais), *.json (chaves) e .databricks/
├── src/
│   ├── 00a_verificar_arquivos.py        # Primeira tarefa: só libera o pipeline se houver arquivo novo
│   ├── 00_setup_unity_catalog.sql       # Catálogo, schemas, volumes e tabelas (idempotente)
│   ├── 00b_baixar_google_drive.py       # Google Drive (API) → Volume; converte HEIC; controle por ID do Drive
│   ├── gdrive_utils.py                  # Biblioteca: sessão, listar, baixar, mover/renomear, HEIC → JPEG
│   ├── 01_ingestao_gdrive_bronze.py     # Auto Loader binaryFile → bronze.cupons_brutos (MERGE por hash)
│   ├── 02_extracao_ia_silver.py         # OCR + IA + validação → silver.cupons_cabecalho / cupons_itens
│   ├── 03a_dicionarios_silver.py        # Fornecedores (CNPJ corrigido + BrasilAPI) e dicionário de produtos
│   ├── 03_modelagem_analitica_gold.sql  # Views base + 4 tabelas Gold
│   └── 04_arquivar_lidos.py             # Move os lidos para Cupons_Lidos no Volume e no Drive
├── tests/
│   └── test_data_quality.sql            # Regras de qualidade (bloqueantes e informativas)
├── dashboards/
│   ├── gerar_dashboard.py               # Gera o JSON do dashboard (opcionalmente ligado ao Genie)
│   └── financas_cupons.lvdash.json      # Dashboard AI/BI implantado pelo bundle
└── genie/
    ├── gerar_genie_space.py             # Gera a configuração do espaço Genie para um catálogo
    └── financas_cupons.genie.json       # serialized_space: fontes, sinônimos, exemplos, instruções
```

Os arquivos de `src/` e `tests/` estão no **formato fonte de notebook** do Databricks: cabeçalho
`# Databricks notebook source` ou `-- Databricks notebook source`, e separadores `COMMAND ----------`.
Assim, eles são legíveis no Git, rodam como tasks de job e podem ser importados pela UI.

---

## 6. Modelo de dados

### Objetos do Unity Catalog

| Schema | Objeto | Tipo | Descrição |
|---|---|---|---|
| `landing` | `cupons_raw` | Managed Volume | Raiz: arquivos `.jpg/.jpeg/.png/.pdf` **ainda não lidos**. Subpasta `Cupons_Lidos/`: arquivos já processados |
| `landing` | `gdrive_arquivos` | Tabela Delta | Controle do Drive: cada arquivo (pelo ID do Drive) é baixado uma única vez; registra quando e como foi arquivado |
| `bronze` | `checkpoints` | Managed Volume | Checkpoint do Auto Loader |
| `bronze` | `cupons_brutos` | Tabela Delta | Binário + metadados + hash |
| `silver` | `cupons_cabecalho` | Tabela Delta | Uma linha por arquivo processado, **inclusive com erro** |
| `silver` | `cupons_itens` | Tabela Delta | Itens dos cupons |
| `silver` | `stg_extracao_parse`, `stg_extracao_ia` | Tabelas Delta | Staging da última execução (auditoria/depuração) |
| `silver` | `fornecedores` | Tabela Delta | Cadastro de cada CNPJ na Receita Federal (via BrasilAPI), consultado uma única vez |
| `silver` | `vw_fornecedores` | View | Um fornecedor por CNPJ com o nome de exibição |
| `silver` | `produtos_dicionario` | Tabela Delta | Um produto por chave (GTIN, código da loja ou descrição) com o nome canônico; recriada a cada execução |
| `silver` | `vw_itens_produto` | View | A chave de produto de cada item |
| `silver` | `vw_produtos_sugestoes` | View | Pares de produtos com nomes parecidos para revisar (`ai_similarity` sob demanda) |
| `silver` | `fornecedores_ajuste_manual`, `produtos_ajuste_manual` | Tabelas Delta | Correções feitas à mão (o pipeline nunca apaga) |
| `silver` | `cnpj_valido`, `chave_acesso_valida`, `gtin_valido`, `cnpj_candidatos`, `cnpj_do_cupom`, `limpar_descricao` | Funções SQL | Dígitos verificadores, correção do CNPJ e limpeza de descrições |
| `gold` | `vw_cupons_validos`, `vw_itens_validos` | Views | Base deduplicada para Gold, dashboard e Genie |
| `gold` | `fornecedores`, `gastos_mensais`, `gastos_por_categoria`, `evolucao_preco_produtos` | Tabelas Delta | Consumo analítico |

### `bronze.cupons_brutos`
| Coluna | Tipo | Descrição |
|---|---|---|
| `file_hash` | STRING | **Chave.** SHA-256 do conteúdo binário |
| `file_path` | STRING | Caminho atual no Volume (atualizado quando o arquivo é arquivado) |
| `file_name` | STRING | Nome original do arquivo |
| `modification_time` | TIMESTAMP | Data de modificação do arquivo |
| `file_size` | BIGINT | Tamanho em bytes |
| `content` | BINARY | Conteúdo da imagem ou PDF |
| `ingested_at` | TIMESTAMP | Momento da ingestão |

### `silver.cupons_cabecalho`
| Coluna | Tipo | Descrição |
|---|---|---|
| `file_hash` | STRING | **Chave.** Liga com a Bronze e com os itens |
| `file_path`, `file_name` | STRING | Origem |
| `chave_acesso` | STRING | Chave NFC-e/SAT, **somente se tiver exatamente 44 dígitos** |
| `cnpj_emitente` | STRING | CNPJ do emissor, só dígitos |
| `nome_estabelecimento` | STRING | Razão social ou nome fantasia |
| `data_emissao` | TIMESTAMP | Data e hora de emissão |
| `valor_subtotal` | DECIMAL(12,2) | Subtotal antes dos descontos |
| `valor_desconto` | DECIMAL(12,2) | Descontos (0 quando não houver, em cupons OK) |
| `valor_total` | DECIMAL(12,2) | Valor pago |
| `forma_pagamento` | STRING | PIX, crédito, débito, dinheiro... |
| `qtd_itens` | INT | Quantidade de itens extraídos |
| `soma_itens` | DECIMAL(12,2) | Soma de `valor_total_item` |
| `flag_divergencia_valor` | BOOLEAN | `true` se `abs(soma_itens − desconto − total) > 0,05` |
| `metodo_extracao` | STRING | `TEXTO+IMAGEM`, `TEXTO`, `IMAGEM`, `IMAGEM_SEM_OCR` ou `NENHUM` |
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
| `quantidade` | DECIMAL(12,3) | Quantidade; aceita fração (`0,450 KG`) |
| `unidade` | STRING | `UN`, `KG`, `LT`, `ML`, `G`, `PC`, `CX`, `PCT`, `DZ`... |
| `valor_unitario` | DECIMAL(12,3) | Preço unitário |
| `valor_total_item` | DECIMAL(12,2) | Valor da linha (antes de descontos) |
| `categoria_ia` | STRING | Uma das 10 categorias ([seção 8](#8-extração-com-ia)) |
| `processado_em` | TIMESTAMP | Momento do processamento |

### `landing.gdrive_arquivos`
| Coluna | Descrição |
|---|---|
| `drive_file_id` | **Chave.** ID do arquivo no Google Drive |
| `drive_nome` | Nome original no Drive |
| `nome_volume` | Nome gravado no Volume (ganha o sufixo `(gd-xxxxxx)` se o nome já existir; `.heic` vira `.jpg`) |
| `convertido_heic` | Se o arquivo foi convertido de HEIC para JPEG |
| `baixado_em` | Momento do download |
| `movido_no_drive_em`, `nome_lido_drive` | Quando e com que nome foi movido para `Cupons/Cupons_Lidos` |

### Relacionamentos
```mermaid
erDiagram
    GDRIVE_ARQUIVOS ||--o| CUPONS_BRUTOS : "nome_volume ~ file_name"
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

## 7. Etapas do pipeline

### 00 · `src/00_setup_unity_catalog.sql`
- `CREATE CATALOG IF NOT EXISTS` com o nome do parâmetro `catalog`.
- Cria os schemas `landing`, `bronze`, `silver` e `gold`; os volumes `landing.cupons_raw` e `bronze.checkpoints`; e as tabelas com **schema explícito**, comentários por coluna e `CLUSTER BY (file_hash)`.
- Tudo é `IF NOT EXISTS`, então a tarefa pode rodar em toda execução sem efeito colateral.

### 00b · `src/00b_baixar_google_drive.py`
1. Lê a chave da conta de serviço do **Databricks Secrets** (`cupons_fiscais/gdrive_service_account`).
   Se o segredo não existir, a etapa é ignorada e o pipeline funciona com upload manual no Volume.
2. Localiza a pasta `Cupons` (parâmetro `gdrive_pasta`, ou o ID em `gdrive_pasta_id`) e lista **só a raiz**,
   sem a subpasta `Cupons_Lidos`.
3. Ignora os IDs do Drive que já estão em `landing.gdrive_arquivos`.
4. Baixa cada arquivo novo. Fotos HEIC, detectadas pelos *magic bytes*, são convertidas para JPEG com
   `pillow-heif`. Se o nome colidir com um arquivo do Volume, da Bronze ou do controle, ele ganha o sufixo
   `(gd-<id>)`.
5. Grava o arquivo no Volume e registra o download na tabela de controle (`MERGE`).

### 01 · `src/01_ingestao_gdrive_bronze.py`
1. `readStream.format("cloudFiles")` com `cloudFiles.format = binaryFile` e leitura recursiva do Volume.
2. **Filtros:**
   - extensão `\.(jpe?g|png|pdf)$` sobre `lower(path)`, então `IMG.JPG` também entra;
   - exclui a subpasta `/Cupons_Lidos/`.
3. `file_hash = sha2(content, 256)`.
4. `foreachBatch` → deduplicação no lote (`row_number` por hash) → `MERGE ... WHEN NOT MATCHED THEN INSERT *`.
5. `trigger(availableNow=True)`: processa tudo o que é novo e encerra.

### 02 · `src/02_extracao_ia_silver.py`
1. **Pendentes:** `bronze LEFT ANTI JOIN silver.cupons_cabecalho` por `file_hash`, ordenado por `ingested_at` e
   limitado a `max_cupons`. Com `reprocessar_erros=true`, os status `ERRO_IA` e `JSON_INVALIDO` também entram.
2. **OCR:** `ai_parse_document(content, map('version','2.0','descriptionElementTypes',''))`. O texto dos
   elementos é concatenado e materializado em `stg_extracao_parse`.
   - **Contorno de bloqueio:** se o `ai_parse_document` falhar com `PERMISSION_DENIED` ("Access to this model is
     disabled for your workspace"), o OCR fica vazio e as fotos seguem pelo caminho `IMAGEM_SEM_OCR`. Qualquer
     outro erro (instabilidade, timeout) continua falhando a tarefa, para que a próxima tentativa use o OCR.
3. **IA:** caminhos mutuamente exclusivos, materializados em `stg_extracao_ia`:

   | Caminho | Quando | Entrada do modelo |
   |---|---|---|
   | `TEXTO+IMAGEM` | Foto com OCR ≥ 50 caracteres | Prompt + texto do OCR + imagem (`files => content`) |
   | `TEXTO` | PDF com texto | Prompt + texto |
   | `IMAGEM` | Foto com OCR vazio ou curto | Prompt + imagem (multimodal) |
   | `IMAGEM_SEM_OCR` | Foto, com o `ai_parse_document` bloqueado no workspace | Prompt + imagem (modo degradado) |
   | `NENHUM` | PDF sem texto | Não chama a IA |

4. **Validação e tipagem** (`from_json` com o mesmo schema):
   - chave de acesso: só dígitos, exatamente 44;
   - CNPJ: só dígitos;
   - data: vários formatos aceitos, **descartada se for anterior a 2015 ou mais de 1 dia no futuro**;
   - valores em `DECIMAL`; categoria fora da lista vira `Outros`;
   - `posexplode` gera o `numero_item`.
5. **Status e qualidade:** `status_extracao`, `mensagem_erro` e `flag_divergencia_valor`.
6. **Gravação idempotente:** itens primeiro (`MERGE` + remoção de órfãos), cabeçalho por último
   ([seção 9](#9-idempotência)).

O nome do modelo é validado por regex e interpolado como literal no SQL, porque o `ai_query` exige um
endpoint *foldable*.

### 03a · `src/03a_dicionarios_silver.py`
Corrige o CNPJ de cada cupom, consulta na BrasilAPI os CNPJs ainda sem cadastro e recria o dicionário de
produtos ([seção 12](#fornecedores-e-dicionário-de-produtos)).

### 03 · `src/03_modelagem_analitica_gold.sql`
Cria as views base (deduplicação por chave de acesso, CNPJ corrigido, nomes de fornecedor e produto) e recria
as quatro tabelas Gold com `CREATE OR REPLACE TABLE` ([seção 12](#12-camada-gold)).

### Testes · `tests/test_data_quality.sql`
Executa as regras de qualidade e **falha o job** com `raise_error` se alguma regra bloqueante for violada
([seção 11](#11-qualidade-de-dados)).

### 04 · `src/04_arquivar_lidos.py`
Última tarefa do job, que só roda se os testes passarem.

**No Volume:** cada arquivo da raiz tem o hash calculado e cruzado com a Bronze e a Silver.

| Situação do arquivo | Ação |
|---|---|
| Na Bronze e com status na Silver | Move para `Cupons_Lidos/<aaaa-mm-dd_hhmm>_<STATUS>_<nome>` e atualiza `file_path` na Bronze e na Silver |
| Mesmo conteúdo de um arquivo já ingerido com outro nome | Move como `<aaaa-mm-dd_hhmm>_DUPLICADO_<nome>` |
| Ainda não ingerido ou sem extração (ex.: além de `max_cupons`) | Permanece na raiz e entra na próxima execução |

**No Google Drive:** cada arquivo de `landing.gdrive_arquivos` ainda não movido recebe o mesmo prefixo e vai de
`Cupons` para `Cupons/Cupons_Lidos` (a subpasta é criada se não existir). Quando o Drive falha, a próxima
execução tenta de novo. Arquivos apagados manualmente no Drive ficam marcados como `NAO_ENCONTRADO_NO_DRIVE`.

```
Google Drive                               Volume landing/cupons_raw
Cupons/                                    cupons_raw/
├── (fotos ainda não lidas)                ├── (fotos ainda não lidas)
└── Cupons_Lidos/                          └── Cupons_Lidos/
    ├── 2026-12-15_2157_OK_IMG_0001.jpg        ├── 2026-12-15_2157_OK_IMG_0001.jpg
    └── 2026-12-15_2157_ILEGIVEL_foto.jpg      └── 2026-12-15_2157_ILEGIVEL_foto.jpg
```

---

## 8. Extração com IA

### Por que duas funções?
- **`ai_parse_document`** é especializada em documentos (layout, tabelas, OCR) e devolve o texto fiel.
- **`ai_query`** com um LLM interpreta o texto. Ele entende que `2 UN x 8,49` é quantidade × preço, que a
  vírgula é decimal, que `FEIJAO CAR KICALDO` é "feijão carioca Kicaldo" e qual é a categoria.

Nas fotos, o modelo recebe também a imagem. Isso resolve o problema mais comum do OCR em cupons térmicos:
colunas de quantidade, preço e total desalinhadas.

### Structured Outputs
O `responseFormat` usa `{"type": "json_schema", "strict": true, ...}`. Assim, o modelo **não consegue**
devolver campos extras, omitir campos obrigatórios ou inventar categorias. Os campos que podem faltar no
cupom usam tipos anuláveis (`["string","null"]`). Exemplo de resposta:

```json
{
  "legivel": true,
  "chave_acesso": "35261212345678000190650010001234561000123456",
  "cnpj_emitente": "12.345.678/0001-90",
  "nome_estabelecimento": "SUPERMERCADO EXEMPLO LTDA",
  "data_emissao": "2026-12-03 18:42:15",
  "valor_subtotal": 119.80, "valor_desconto": 2.00, "valor_total": 117.80,
  "forma_pagamento": "PIX",
  "itens": [
    {
      "codigo_produto": "7890000000000",
      "descricao_produto": "ARROZ T1 CAMIL 5KG",
      "descricao_normalizada": "ARROZ BRANCO TIPO 1 5KG CAMIL",
      "quantidade": 1, "unidade": "UN", "valor_unitario": 27.90, "valor_total_item": 27.90,
      "categoria_ia": "Alimentação/Mercado"
    }
  ]
}
```

### Categorias (`enum`)
`Alimentação/Mercado` · `Padaria` · `Hortifruti` · `Açougue` · `Bebidas` · `Limpeza` ·
`Higiene/Farmácia` · `Combustível` · `Restaurante/Lanche` · `Outros`

### Regras do prompt
- Vírgula decimal no cupom vira número JSON com ponto.
- **Datas em DD/MM/AA**: `13/12/26` é 13/12/2026, nunca 2013. Dar preferência à data completa do rodapé (autorização da NFC-e).
- Linhas `DESCONTO -x% R$ -0,40` abaixo de um produto **não são itens**: o valor vai para `valor_desconto`.
- Uma entrada por linha impressa, na ordem, sem os itens cancelados. A contagem deve bater com a linha "Qtde. total de itens".
- `descricao_normalizada` em MAIÚSCULAS, sem acento, no padrão **TIPO + VARIANTE + TAMANHO + MARCA**, sempre igual para o mesmo produto.
- Nunca inventar valores. Se o conteúdo não for um cupom ou estiver ilegível, responder `legivel=false`.
- Temperatura 0, para respostas determinísticas.

### Custo controlado
As respostas são **materializadas em tabelas Delta de staging** antes de qualquer transformação, porque no
Serverless não há cache. O modelo é chamado **uma única vez por arquivo**, e o resultado fica na Silver.

---

## 9. Idempotência

O pipeline pode rodar 1 ou 100 vezes por dia e o resultado é sempre o mesmo.

| Onde | Mecanismo | Protege contra |
|---|---|---|
| Drive → Volume | Tabela de controle por **ID do Drive** | Baixar o mesmo arquivo de novo |
| Volume → Bronze | **Checkpoint do Auto Loader** | Reler o mesmo arquivo |
| Volume → Bronze | **`MERGE ON file_hash`** | A mesma foto enviada de novo com **outro nome** |
| Bronze → Silver | **`LEFT ANTI JOIN` por `file_hash`** | Chamar a IA de novo para algo já processado |
| Silver (itens) | **`MERGE ON (file_hash, numero_item)`** + remoção de órfãos | Itens duplicados ao reprocessar |
| Silver (cabeçalho) | **`MERGE ON file_hash`**, gravado **por último** | Execução interrompida no meio |
| Gold | Views com **`QUALIFY row_number()` por `coalesce(chave_acesso, file_hash)`** | O **mesmo cupom fotografado duas vezes** (fotos diferentes) |
| Arquivamento | Repetido na execução seguinte até conseguir | Falhas transitórias da API do Drive |

**Por que o cabeçalho é gravado por último?** Ele funciona como marcador de "concluído". Se o job cair entre
a gravação dos itens e a do cabeçalho, o arquivo continua pendente e é refeito por inteiro. Como os itens
usam `MERGE`, nada é duplicado.

---

## 10. Tratamento de erros

Todo arquivo processado **sempre** ganha uma linha em `silver.cupons_cabecalho`, mesmo quando dá errado.
Por isso uma foto ruim nunca trava o pipeline e nunca é reprocessada indefinidamente.

| Status | Quando acontece | Reprocessa? |
|---|---|---|
| `OK` | Cupom extraído com sucesso | — |
| `ILEGIVEL` | A IA respondeu `legivel=false`, ou não há itens nem total | Não. Envie uma nova foto |
| `ERRO_PARSE` | PDF sem texto aproveitável e com erro no `ai_parse_document` (inclusive com o OCR bloqueado) | Não |
| `ERRO_IA` | A chamada ao modelo falhou (cota, timeout, endpoint) | Sim, com `reprocessar_erros=true` |
| `JSON_INVALIDO` | A resposta não pôde ser convertida para o schema | Sim, com `reprocessar_erros=true` |

O `ai_query` roda com `failOnError => false`, e o resultado é um `STRUCT<result, errorMessage>`. Uma falha
numa linha fica registrada só naquela linha e não derruba o lote.

### Falhas de plataforma
| Situação | Comportamento |
|---|---|
| `ai_parse_document` bloqueado (`PERMISSION_DENIED`) | Fotos lidas só pela imagem (`IMAGEM_SEM_OCR`); PDFs viram `ERRO_PARSE`; o job **não** falha. Aviso informativo nos testes e no e-mail de leitura |
| Outro erro no `ai_parse_document` (instabilidade, timeout) | A tarefa falha, o job é marcado como falho e o e-mail de falha é enviado. A próxima execução tenta de novo com OCR |
| Qualquer tarefa do job falha | E-mail de falha; o arquivamento não acontece e as fotos continuam em `Cupons` até a próxima execução bem-sucedida |

---

## 11. Qualidade de dados

### Na Silver
`flag_divergencia_valor = true` quando a soma dos itens menos os descontos difere do `valor_total` em mais de
**R$ 0,05**. Isso normalmente indica um item que a IA não leu.

### No notebook de testes
| Regra | Tipo |
|---|---|
| `file_hash` duplicado na Bronze ou no cabeçalho | 🔴 bloqueante |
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
| Fotos lidas sem OCR (`IMAGEM_SEM_OCR`) nas últimas 24h | 🟡 informativo |

As regras bloqueantes fazem o job falhar com a lista de violações, e nesse caso o arquivamento não acontece.
As informativas aparecem só no relatório, porque cupons reais têm arredondamentos.

---

## 12. Camada Gold

### Fornecedores e dicionário de produtos
A IA lê o mesmo estabelecimento e o mesmo produto de jeitos diferentes em cada cupom ("UMB" e "VMB SUPERMERCADOS",
"CENOURA" e "CENDURA", um CNPJ com um dígito a mais). O notebook `03a_dicionarios_silver` cria as referências
que juntam essas leituras:

- **CNPJ corrigido** (`silver.cnpj_do_cupom`): vale o CNPJ de dentro da chave de acesso, quando o dígito verificador
  da chave confere; senão, o CNPJ lido, se os dígitos verificadores conferirem; senão, o CNPJ lido com um dígito a mais,
  se tirar um dígito der um único CNPJ válido. Aceita o CNPJ alfanumérico que a Receita passou a emitir em 2026.
- **Fornecedor** (`silver.vw_fornecedores`, chave = CNPJ completo): o nome de exibição vem, nesta ordem, do ajuste manual,
  do nome fantasia ou da razão social na Receita (BrasilAPI) e do nome mais lido nos cupons. Filiais diferentes são
  fornecedores diferentes; `cnpj_raiz` agrupa a rede.
- **Produto** (`silver.produtos_dicionario`): cada item ganha uma chave. `GTIN:` para código de barras válido (um código
  lido pela metade é ligado ao único código válido que termina com ele), `LOJA:` para o código interno da loja (junto
  com a raiz do CNPJ) e `DESC:` para a descrição limpa, quando não há código. O nome canônico é a descrição mais lida
  daquela chave, ou o ajuste manual.

### Views base
- **`gold.vw_cupons_validos`**: cupons `OK` com data, deduplicados por `coalesce(chave_acesso, file_hash)`.
  Acrescenta `cupom_id`, `estabelecimento` (nome do fornecedor) e `mes_referencia`. `cnpj_emitente` é o CNPJ
  corrigido; o lido pela IA fica em `cnpj_emitente_lido`.
- **`gold.vw_itens_validos`**: itens desses cupons, com data, mês, estabelecimento, `chave_produto` e
  `produto` (nome canônico do dicionário).

### `gold.fornecedores`
| Coluna | Descrição |
|---|---|
| `cnpj`, `cnpj_raiz` | CNPJ completo (chave) e raiz da empresa |
| `estabelecimento`, `origem_nome` | Nome de exibição e de onde ele veio (`MANUAL`, `RECEITA_NOME_FANTASIA`, `RECEITA_RAZAO_SOCIAL`, `CUPOM`) |
| `razao_social`, `nome_fantasia`, `municipio`, `uf`, `atividade`, `situacao_cadastral`, `matriz_filial` | Dados públicos da Receita |
| `qtd_cupons`, `total_gasto`, `primeira_compra`, `ultima_compra` | O que foi comprado ali |

### `gold.gastos_mensais`
| Coluna | Descrição |
|---|---|
| `ano`, `mes`, `mes_referencia` | Período |
| `estabelecimento`, `cnpj_emitente` | Onde |
| `total_gasto`, `total_descontos` | Quanto (valor pago, após descontos) |
| `qtd_cupons`, `ticket_medio` | Frequência e média |
| `cupons_com_divergencia` | Quantos cupons merecem conferência |

### `gold.gastos_por_categoria`
| Coluna | Descrição |
|---|---|
| `ano`, `mes`, `mes_referencia`, `categoria_ia` | Período e categoria |
| `total_gasto`, `qtd_itens`, `qtd_cupons` | Métricas (soma dos itens, antes dos descontos do cupom) |
| `percentual_participacao` | % da categoria no mês, de 0 a 100 |

### `gold.evolucao_preco_produtos`
| Coluna | Descrição |
|---|---|
| `produto`, `unidade`, `categoria_ia`, `estabelecimento` | O quê e onde |
| `ano`, `mes`, `mes_referencia` | Quando |
| `preco_minimo`, `preco_medio`, `preco_maximo` | Preço unitário no mês |
| `qtd_compras`, `quantidade_total` | Volume comprado |
| `preco_medio_anterior`, `variacao_percentual` | Comparação com a compra anterior no mesmo estabelecimento (`lag`), de 0 a 100 |

### Exemplos de consultas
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

## 13. Dashboard AI/BI

O dashboard **"Finanças pessoais — cupons fiscais"** é um recurso do bundle (`resources.dashboards`):
- é **implantado e publicado** a cada `databricks bundle deploy`;
- usa o *Serverless Starter Warehouse*, encontrado por `lookup`;
- lê o schema `gold` do catálogo configurado (`dataset_catalog` / `dataset_schema`);
- tem consultas sem prefixo de catálogo, então funciona em qualquer workspace.

| Página | Conteúdo | Fonte |
|---|---|---|
| **Visão geral** | KPIs: total gasto, economia em descontos, cupons lidos e ticket médio (em R$) | `gastos_mensais` |
| | Gasto por mês, empilhado por estabelecimento, e "Onde mais gastei" | `gastos_mensais` |
| | Gasto por categoria e participação das categorias no mês (barras 100%) | `vw_itens_validos` |
| | Detalhe por categoria × mês (% do mês) e por estabelecimento × mês, com "cupons a conferir" em destaque | `gastos_por_categoria`, `gastos_mensais` |
| **Inflação pessoal** | Filtros de produto e categoria; linha do preço médio por mês e estabelecimento | `evolucao_preco_produtos` |
| | Tabela de preços: mín./médio/máx., anterior e variação (vermelho = subiu, verde = caiu) | `evolucao_preco_produtos` |
| **Filtros** (globais) | Período (mês de referência) e estabelecimento | todas as fontes que têm a coluna |

**Observações:**
- Os gráficos de categoria somam os itens **antes** dos descontos do cupom, por isso o total deles pode ser um pouco maior que o "Total gasto".
- `gastos_por_categoria` não tem a coluna de estabelecimento, então o filtro de estabelecimento não se aplica a essa tabela.

**Para alterar o dashboard:**
1. Edite `dashboards/gerar_dashboard.py`.
2. Rode `python dashboards/gerar_dashboard.py [GENIE_SPACE_ID]`.
3. Rode `databricks bundle deploy`.

Mudanças feitas pela UI são **sobrescritas** no próximo deploy. Para mantê-las, exporte o JSON pela UI
(*⋮ → Export*) e grave em `dashboards/`.

---

## 14. Genie: perguntas em linguagem natural

O espaço Genie **"Finanças pessoais — cupons fiscais"** responde em português perguntas sobre as tabelas Gold,
como estas (as perguntas de exemplo aparecem na tela do Genie):

> *"Quanto gastei este mês?"* · *"Em qual mercado eu mais gastei?"* · *"Qual categoria pesa mais no meu orçamento?"* ·
> *"Quais produtos ficaram mais caros?"* · *"Quanto economizei com descontos?"* · *"Quais itens comprei na última compra?"* ·
> *"Em quais lojas eu compro e em que cidade?"*

A configuração é gerada por `genie/gerar_genie_space.py` e segue as boas práticas de Genie:

| Elemento | Configuração |
|---|---|
| Fontes (6) | `fornecedores`, `gastos_mensais`, `gastos_por_categoria`, `evolucao_preco_produtos`, `vw_cupons_validos`, `vw_itens_validos` |
| Descrições e sinônimos por coluna | Ex.: `estabelecimento` ↔ "loja", "mercado"; `variacao_percentual` ↔ "inflação", "aumento"; `forma_pagamento` ↔ "pix", "cartão" |
| Entity matching / format assistance | Só nas colunas categóricas que o usuário cita: estabelecimento, categoria, produto, forma de pagamento, município |
| Colunas ocultas | Técnicas e de auditoria: texto do OCR, resposta da IA, caminhos, modelo, status, CNPJ lido pela IA, chave do produto |
| Joins | `vw_cupons_validos.cupom_id = vw_itens_validos.cupom_id` (1:N) e `vw_cupons_validos.cnpj_emitente = fornecedores.cnpj` (N:1) |
| SQLs de exemplo (6, testados) | Gasto por mês, participação no último mês, produtos que subiram, histórico de um produto, lojas onde mais gastei, maiores compras |
| Instruções | "Gasto" = valor pago após descontos; "este mês" = último mês com dados; "loja"/"fornecedor" = estabelecimento, "rede" = `cnpj_raiz`; percentuais já em %; respostas em R$ com o período informado |

O espaço Genie **não** faz parte do bundle. Ele é criado e atualizado pela CLI (passo 6 da [instalação](#15-instalação)).
Depois de criado, o dashboard pode exibir o botão **Ask Genie** ligado a ele.

---

## 15. Instalação

Depois de configurado, **nada depende do seu computador**: o celular salva a foto no Drive e o job faz o resto na nuvem.

### Pré-requisitos
- Conta no [Databricks Free Edition](https://www.databricks.com/learn/free-edition) (ou outro workspace com Unity Catalog, Serverless e AI Functions).
- [Databricks CLI](https://docs.databricks.com/dev-tools/cli/install.html) v0.250+ e Python 3.10+ (só para instalar e manter).
- Conta Google e acesso ao [Google Cloud Console](https://console.cloud.google.com) (gratuito).

### Passo 1 · Instale e autentique a CLI
```bash
# Windows: winget install Databricks.DatabricksCLI   ·   macOS: brew install databricks/tap/databricks
databricks auth login --host https://<seu-workspace>.cloud.databricks.com --profile DEFAULT
```
O bundle usa o perfil `DEFAULT` (`targets.prod.workspace.profile` no `databricks.yml`). Para usar outro perfil,
altere essa linha ou passe `--profile`.

### Passo 2 · Crie a conta de serviço do Google e compartilhe a pasta
1. No Google Cloud Console, crie um projeto e ative a **Google Drive API** (*APIs e serviços*).
2. Em *IAM e administrador → Contas de serviço*, crie uma conta de serviço e gere uma **chave JSON**. A conta
   tem um e-mail no formato `nome@projeto.iam.gserviceaccount.com`.
3. No Google Drive, crie a pasta **`Cupons`** e compartilhe-a com esse e-mail como **Editor**. O Editor é
   necessário para mover os arquivos lidos para `Cupons/Cupons_Lidos`.

> A conta de serviço não tem cota de armazenamento própria: ela só lê, move e renomeia arquivos que **você** colocou na pasta.

### Passo 3 · Guarde a chave no Databricks Secrets
```bash
databricks secrets create-scope cupons_fiscais --profile DEFAULT
databricks secrets put-secret cupons_fiscais gdrive_service_account --profile DEFAULT < minha-chave.json
```
Depois disso, **apague o arquivo JSON** do computador. O `.gitignore` bloqueia `*.json`, mas a chave dá acesso à pasta.

### Passo 4 · Implante e rode
```bash
git clone https://github.com/<usuario>/cupons_fiscais_databricks.git
cd cupons_fiscais_databricks
databricks bundle validate --profile DEFAULT
databricks bundle deploy   --profile DEFAULT
databricks bundle run cupons_fiscais_pipeline --profile DEFAULT   # 1ª execução: cria catálogo, schemas e tabelas
```
```sql
SELECT status_extracao, count(*) FROM cupons_fiscais_databricks.silver.cupons_cabecalho GROUP BY 1;
SELECT * FROM cupons_fiscais_databricks.gold.gastos_mensais ORDER BY mes_referencia DESC;
```
- *Sem permissão para criar catálogos?* Rode `databricks bundle deploy --var catalog=workspace`.
- *Mais de uma pasta `Cupons` visível para a conta de serviço?* Informe o ID da pasta (a parte final da URL) no parâmetro `gdrive_pasta_id` do job.

### Passo 5 · Abra o dashboard
O deploy já publica o dashboard. O link aparece em:
```bash
databricks bundle summary --profile DEFAULT
```

### Passo 6 · Crie o espaço Genie (opcional)
```bash
python genie/gerar_genie_space.py cupons_fiscais_databricks      # gera genie/financas_cupons.genie.json
python - <<'EOF' > genie_create.json
import json
print(json.dumps({
    "warehouse_id": "<ID_DO_SQL_WAREHOUSE>",          # databricks warehouses list
    "title": "Finanças pessoais — cupons fiscais",
    "description": "Perguntas sobre gastos de supermercado extraídos de cupons fiscais.",
    "serialized_space": open("genie/financas_cupons.genie.json", encoding="utf-8").read(),
}))
EOF
databricks genie create-space --json @genie_create.json --profile DEFAULT   # devolve o space_id
```
Para ligar o botão **Ask Genie** no dashboard:
```bash
python dashboards/gerar_dashboard.py <space_id>
databricks bundle deploy --profile DEFAULT
```
Para atualizar o espaço depois de editar o gerador, gere de novo o JSON e rode
`databricks genie update-space <space_id> --json @genie_update.json`, com `{"serialized_space": "..."}` no arquivo.
A API exige as listas ordenadas por `id` (tabelas por `identifier`); o gerador já faz isso.

---

## 16. Operação do dia a dia

### Enviando cupons pelo celular
Abra a foto → **Compartilhar** → **Drive** → pasta **`Cupons`**. Isso funciona do WhatsApp, da galeria ou
direto da câmera. No Android, o botão também pode aparecer como "Salvar no Drive".

> ⚠️ **Qualidade importa.** O WhatsApp comprime as fotos: um cupom longo pode chegar com ~364×1600 px, e as letras ficam com
> 4 px de altura. Para cupons longos, envie como **Documento** ou em **HD**, ou salve direto da câmera no Drive.

Na próxima execução agendada, a foto é lida e movida para `Cupons/Cupons_Lidos`:

| Nome em `Cupons_Lidos` | Significado |
|---|---|
| `2026-12-15_2157_OK_IMG_0001.jpg` | Lido com sucesso em 15/12/2026 às 21:57 |
| `2026-12-15_2157_ILEGIVEL_IMG_0002.jpg` | Não foi possível ler: fotografe de novo e coloque a nova foto em `Cupons` |
| `2026-12-15_2157_DUPLICADO_copia.jpg` | Mesmo conteúdo de um arquivo já enviado |

### Tarefas comuns
| Tarefa | Como |
|---|---|
| Rodar agora | `databricks bundle run cupons_fiscais_pipeline --profile DEFAULT`, ou *Run now* no job |
| Reprocessar falhas transitórias | `databricks bundle run cupons_fiscais_pipeline --params reprocessar_erros=true` |
| Reprocessar um cupom específico | `DELETE FROM <catálogo>.silver.cupons_cabecalho WHERE file_name = '...'` e rode com `--params forcar_execucao=true` |
| Rodar sem arquivo novo (ex.: recalcular a Gold) | `databricks bundle run cupons_fiscais_pipeline --params forcar_execucao=true` |
| Ver o que a IA leu | Colunas `texto_ocr` e `resposta_ia` de `silver.cupons_cabecalho` |
| Corrigir o nome de um fornecedor | `INSERT INTO <catálogo>.silver.fornecedores_ajuste_manual VALUES ('<cnpj>', '<nome>', '<motivo>', current_timestamp())` e rode com `--params forcar_execucao=true` |
| Unir dois nomes do mesmo produto | `INSERT INTO <catálogo>.silver.produtos_ajuste_manual VALUES ('<produto_auto ou chave_produto>', '<nome canônico>', '<motivo>', current_timestamp())` e rode com `--params forcar_execucao=true` |
| Ver produtos com nomes parecidos | `SELECT * FROM <catálogo>.silver.vw_produtos_sugestoes WHERE similaridade >= 0.85 ORDER BY similaridade DESC` (usa `ai_similarity` só nessa consulta) |
| Conferir cupons suspeitos | `SELECT * FROM <catálogo>.silver.cupons_cabecalho WHERE flag_divergencia_valor` |
| Trocar o modelo | `databricks bundle deploy --var modelo_ia=system.ai.<modelo>` |
| Mudar o agendamento | `databricks bundle deploy --var agendamento="0 0 7 * * ?"` (diário às 7h) |
| Pausar o agendamento | `databricks bundle deploy --var status_agendamento=PAUSED` |
| Upload sem Google Drive | Catalog Explorer → `landing` → `cupons_raw` → *Upload to this volume* |
| Mudar quem recebe os e-mails | Edite `email_notifications` do job e `subscriptions` do alerta em `databricks.yml` (padrão: usuário que faz o deploy) |
| Parar o e-mail de resumo | Pause o alerta *Cupons fiscais — resumo de leitura* em **SQL → Alerts** |

### Notificações por e-mail
| E-mail | Quando chega | Conteúdo |
|---|---|---|
| Falha do job | Logo após uma execução falhar | Nome do job, tarefa que falhou e link para a execução |
| Resumo de leitura (SQL Alert) | Aos 40 min da hora em que algum cupom foi processado | Por cupom: arquivo, estabelecimento, emissão, total, itens, **como foi lido**, status, se precisa conferir e mensagem de erro |

Valores possíveis de "como foi lido": `OCR + foto` (normal), `Texto do PDF`, `Só foto (OCR vazio)`,
`Só foto (OCR bloqueado no workspace)` e `Não lido`.

---

## 17. Configuração

### Variáveis do bundle (`databricks.yml`)
| Variável | Padrão | Descrição |
|---|---|---|
| `catalog` | `cupons_fiscais_databricks` | Catálogo de destino (`workspace` se não puder criar catálogos) |
| `modelo_ia` | `system.ai.llama-4-maverick` | Endpoint do `ai_query`; precisa aceitar imagem |
| `gdrive_pasta` | `Cupons` | Nome da pasta do Drive compartilhada com a conta de serviço |
| `agendamento` | `0 0 * * * ?` | Cron Quartz (de hora em hora) |
| `status_agendamento` | `UNPAUSED` | `UNPAUSED` ou `PAUSED` |
| `warehouse_id` | lookup `Serverless Starter Warehouse` | SQL Warehouse do dashboard |

### Parâmetros do job (repassados aos widgets dos notebooks)
| Parâmetro | Padrão | Descrição |
|---|---|---|
| `catalog` | `${var.catalog}` | Catálogo |
| `modelo_ia` | `${var.modelo_ia}` | Modelo |
| `reprocessar_erros` | `false` | Reprocessa `ERRO_IA` e `JSON_INVALIDO` (também libera a execução sem arquivo novo) |
| `forcar_execucao` | `false` | Roda o pipeline inteiro mesmo sem arquivo novo no Drive/Volume |
| `max_cupons` | `200` | Máximo de arquivos por execução (custo e cota) |
| `gdrive_pasta` | `${var.gdrive_pasta}` | Pasta do Drive |
| `gdrive_pasta_id` | vazio | ID da pasta, quando houver mais de uma com o mesmo nome |
| `consultar_brasilapi` | `true` | `false` desliga a consulta dos CNPJs na BrasilAPI (o nome vem dos cupons e dos ajustes manuais) |

### Segredos
| Escopo | Chave | Conteúdo |
|---|---|---|
| `cupons_fiscais` | `gdrive_service_account` | JSON da chave da conta de serviço do Google |

### Modelos
`system.ai.llama-4-maverick` e `databricks-llama-4-maverick` foram testados e funcionam com `json_schema` e
imagem. Para ver os modelos disponíveis no seu workspace, rode `databricks serving-endpoints list`.

---

## 18. Custos, cotas, segurança e privacidade

- **Custo por cupom:** 1 chamada a `ai_parse_document` e 1 a `ai_query`, uma única vez por arquivo.
- **Cotas do Free Edition:** há limites diários de compute e de AI Functions. O `max_cupons` evita estourar a cota num lote grande, e o restante entra na próxima execução.
- **Execução ociosa:** uma execução sem fotos novas leva de 1 a 2 minutos de compute serverless.
- **Segredos:** a chave da conta de serviço fica apenas no **Databricks Secrets**, nunca no código. O `.gitignore` bloqueia `*.json`; as exceções são só os arquivos de dashboard e Genie, que não contêm credenciais.
- **Menor privilégio:** a conta de serviço só enxerga a pasta compartilhada com ela.
- **BrasilAPI:** o job envia à API pública [brasilapi.com.br](https://brasilapi.com.br) o CNPJ de cada loja nova, uma única vez,
  o que revela ao serviço em quais lojas você compra. Só os dados da empresa são gravados: sócios, e-mail e telefone
  ficam de fora. Para não consultar, rode com `consultar_brasilapi=false`.
- **Dados pessoais:** cupons podem conter CPF, endereço e hábitos de consumo.
  - o `.gitignore` impede versionar qualquer `.jpg/.jpeg/.png/.heic/.pdf`;
  - os dados ficam no seu workspace, sob as permissões do Unity Catalog;
  - as AI Functions rodam dentro do Databricks, sem chaves de API externas;
  - **este repositório contém só código**, sem nenhum cupom ou resultado real.

---

## 19. Troubleshooting

| Sintoma | Causa provável / solução |
|---|---|
| `403 ... no longer available. Use Unity Catalog model services` | Use `system.ai.<modelo>` em `modelo_ia` (em workspaces antigos, o inverso: `databricks-<modelo>`) |
| `the input endpointName should be a foldable STRING` | O endpoint do `ai_query` precisa ser literal; o notebook já trata isso |
| `ai_parse_document` não encontrado | Requer runtime 17.3+. O Serverless já atende; em cluster clássico, atualize o DBR |
| `PERMISSION_DENIED: Access to this model is disabled for your workspace` no `ai_parse_document` | O Databricks desativou a função no workspace (comum no Free Edition, por verificação de conta). O pipeline segue lendo só a imagem (`IMAGEM_SEM_OCR`). Para voltar ao OCR, verifique a conta ou fale com o suporte; quando a função voltar, o OCR é retomado sem mudar o código |
| Nenhum e-mail de resumo chegou | Nenhum cupom foi processado na hora, o alerta está pausado, ou o e-mail caiu no spam (remetente Databricks) |
| Catálogo não pode ser criado | `--var catalog=workspace` |
| `Google Drive não configurado` no log | O segredo `cupons_fiscais/gdrive_service_account` não existe ([passo 3](#passo-3--guarde-a-chave-no-databricks-secrets)) |
| `Pasta 'Cupons' não encontrada no Google Drive` | Compartilhe a pasta com o e-mail da conta de serviço |
| `Há N pastas chamadas 'Cupons'` | Informe o ID em `gdrive_pasta_id` |
| `403` ao mover no Drive | A conta de serviço precisa ser **Editor**, não Leitor |
| Foto continua em `Cupons` no Drive | Ainda não foi lida (aguarde a próxima execução), o job falhou ou passou do `max_cupons` |
| `cannot identify image file` / HEIC | A conversão é automática no download; em upload manual pelo Volume, converta para JPEG antes |
| Muitos `ILEGIVEL` | Boa luz, cupom inteiro no quadro, sem dobras. Cupons térmicos desbotam, então fotografe logo |
| Cupom longo com itens errados e `flag_divergencia_valor = true` | Foto comprimida: envie como Documento ou em HD, ou tire 2 fotos (metade de cima e metade de baixo) |
| Testes de qualidade falharam | A mensagem do job lista as regras violadas; rode `tests/test_data_quality.sql` para ver o relatório |
| Arquivo novo não foi ingerido | Verifique a extensão (jpg/jpeg/png/pdf) e se ele está na raiz de `landing/cupons_raw` |
| Dashboard sem dados | O job ainda não rodou, ou não há cupons `OK` com data. Verifique `gold.vw_cupons_validos` |

---

## 20. Validação e status do projeto

**Status: ✅ em produção.** O pipeline roda num workspace Databricks Free Edition (AWS), com agendamento de hora
em hora ativo e o dashboard e o Genie publicados.

### Cenários validados
| Cenário | Resultado |
|---|---|
| Cupom NFC-e sintético com 7 itens (PNG) | ✅ `OK`: itens, chave de 44 dígitos, CNPJ, data, subtotal, desconto, total, forma de pagamento e categorias corretos |
| Foto sem conteúdo legível | ✅ OCR vazio → fallback `IMAGEM` → `ILEGIVEL`, sem travar o job |
| `ai_parse_document` bloqueado no workspace (`PERMISSION_DENIED`) | ✅ Foto lida só pela imagem (`IMAGEM_SEM_OCR`), `OK` com soma dos itens igual ao total; job concluído |
| Mesma foto com outro nome (`.PNG` maiúsculo) | ✅ Deduplicada pelo hash e arquivada como `DUPLICADO` |
| Cupons reais de supermercado (2 estabelecimentos, até 48 itens) | ✅ `OK`, com soma dos itens igual ao total e descontos por item tratados corretamente |
| Cupom longo comprimido pelo WhatsApp | ⚠️ Itens errados detectados pela `flag_divergencia_valor`; resolvido com uma foto em resolução maior |
| Foto HEIC do iPhone com extensão `.jpg` | ✅ Detectada e convertida para JPEG na nuvem |
| Fluxo 100% nuvem (Drive → job → arquivamento no Drive e no Volume) | ✅ JPG e HEIC baixados, extraídos e movidos para `Cupons/Cupons_Lidos` com prefixo de data e status |
| Reexecução do job sem arquivos novos | ✅ "Nada a processar", sem novas chamadas de IA e contagens inalteradas |
| Reexecução com `reprocessar_erros=true` | ✅ Nada a reprocessar |
| Testes de qualidade | ✅ Nenhuma violação bloqueante |
| Consultas do dashboard (4 datasets) | ✅ Testadas no SQL Warehouse antes do deploy |
| Genie | ✅ SQLs de exemplo testados; perguntas reais respondidas corretamente, com valores conferidos contra a Gold |

### Limitações conhecidas
- A qualidade da extração depende da foto: cupons longos precisam de boa resolução.
- A normalização de produtos é feita pelo LLM e o dicionário junta as leituras pelo código. Um produto sem código, ou com o código lido errado, ainda pode aparecer com dois nomes: veja `silver.vw_produtos_sugestoes` e use `silver.produtos_ajuste_manual`.
- A variação de preço compara com a compra anterior **no mesmo estabelecimento**, então só aparece a partir da segunda compra do produto ali.
- O espaço Genie é criado pela CLI e não faz parte do bundle.
- No modo `IMAGEM_SEM_OCR`, a leitura depende só da foto: nomes de produtos podem vir com erros de grafia (ex.: "COCA CULA"), e PDFs não são lidos.

---

## 21. Histórico de evolução

| Versão | Entrega |
|---|---|
| 1 | Pipeline Medallion: setup do Unity Catalog, Auto Loader, `ai_parse_document` + `ai_query` com JSON Schema, Gold, testes de qualidade e bundle |
| 2 | Leitura multimodal (texto + imagem), regras de data DD/MM/AA, descontos por item e validação de datas |
| 3 | Suporte a fotos HEIC do iPhone |
| 4 | Arquivamento dos cupons lidos em `Cupons_Lidos`, renomeados com data e status |
| 5 | Padronização do nome do projeto e do catálogo (`cupons_fiscais_databricks`) |
| 6 | Arquivamento também no Volume, com atualização do `file_path` na Bronze e na Silver |
| 7 | **Pipeline 100% na nuvem**: download e arquivamento pela API do Google Drive com conta de serviço; target `prod` com agendamento de hora em hora |
| 8 | **Dashboard AI/BI** versionado e publicado pelo bundle |
| 9 | **Espaço Genie** com sinônimos, exemplos e instruções, ligado ao dashboard |
| 10 | **Resiliência e notificações**: contorno para `ai_parse_document` bloqueado (`IMAGEM_SEM_OCR`), e-mail de falha do job e SQL Alert com o resumo de leitura dos cupons |
| 11 | **Fornecedores e dicionário de produtos**: CNPJ corrigido pelos dígitos verificadores e pela chave de acesso, cadastro pela BrasilAPI, um nome por CNPJ e nome canônico de produto por código de barras ou código da loja |

---

## 22. Roadmap

O plano detalhado, com prioridade, esforço e critério de pronto, está em [ROTEIRO.md](ROTEIRO.md).

- [x] Ingestão, extração com IA, Gold e testes de qualidade
- [x] Execução 100% na nuvem pelo Google Drive
- [x] Arquivamento dos cupons lidos (Drive e Volume)
- [x] Dashboard AI/BI no bundle
- [x] Espaço Genie
- [ ] Orçamento mensal por categoria, com alerta (Databricks SQL Alerts) ao ultrapassar o limite
- [ ] Validação dos valores pela chave de acesso / QR Code no portal da SEFAZ
- [x] Dicionário de produtos para unificar variações de nome normalizado
- [x] Cadastro de fornecedores pelo CNPJ (BrasilAPI)
- [ ] Espaço Genie como recurso do bundle, quando suportado
- [ ] Testes unitários das funções de `gdrive_utils.py` e CI no GitHub Actions (`bundle validate`)

---

## 23. Contribuindo

Contribuições são bem-vindas: abra uma *issue* descrevendo o problema ou a ideia, ou envie um *pull request*.

1. Crie um branch a partir de `main`.
2. Valide com `databricks bundle validate` e, se possível, rode o job num workspace de teste.
3. **Nunca** inclua fotos de cupons, chaves ou resultados reais nos commits.

---

## 24. Licença

Distribuído sob a licença [MIT](https://choosealicense.com/licenses/mit/). O texto completo está no arquivo
[`LICENSE`](LICENSE).

Este projeto não tem vínculo com a Databricks, o Google ou a Receita Federal/SEFAZ. As marcas citadas pertencem
aos seus respectivos donos.
