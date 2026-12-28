# 🗺️ Roteiro para a retomada do projeto

Sugestões levantadas até 16/12/2026, em ordem de prioridade. Cada item traz o motivo, o que fazer e como
saber que ficou pronto. Esforço estimado: **P** = até 1 h · **M** = meio dia · **G** = 1 dia ou mais.

> **Estado atual:** o pipeline roda em produção (job `cupons_fiscais_pipeline`, de hora em hora).
> O dashboard AI/BI e o espaço Genie estão publicados. O repositório no GitHub está **público**.

---

## Fase 0 · Pendências rápidas (antes de qualquer coisa)

| # | Item | Esforço | O que fazer | Pronto quando |
|---|---|---|---|---|
| 0.1 | ~~Renomear a pasta local~~ ✅ conferido em 28/12/2026 | P | Fechar o VS Code e o Claude Code e rodar `Rename-Item "D:\PROJETOS_RODRIGO\financas\cupons-fiscais-databricks" "cupons_fiscais_databricks"` | A pasta local tem o mesmo nome do repositório e `git status` funciona nela |
| 0.2 | ~~Limpar o Drive~~ ✅ pasta apagada, informado em 28/12/2026 | P | Apagar a pasta antiga `ENTRADA_CUPONS`, que não é usada | Só existe `Cupons/` (com `Cupons_Lidos/`) |
| 0.3 | ~~Conferir as execuções acumuladas~~ ✅ conferido em 28/12/2026: 1 falha (16/12, 21h, erro interno no `extracao_ia_silver`, antes do contorno do OCR); 15 cupons, todos `OK` | P | Em *Jobs & Pipelines*, ver se houve falhas desde 16/12 e rodar `SELECT status_extracao, count(*) FROM cupons_fiscais_databricks.silver.cupons_cabecalho GROUP BY 1` | Nenhuma falha sem explicação; os `ILEGIVEL` foram fotografados de novo |
| 0.4 | ~~Aviso de falha do job~~ ✅ feito em 16/12/2026 | P | `email_notifications.on_failure` + SQL Alert com o resumo de leitura | Uma falha forçada gera e-mail |

## Fase 1 · Publicar o repositório

| # | Item | Esforço | O que fazer | Pronto quando |
|---|---|---|---|---|
| 1.1 | ~~Licença~~ ✅ MIT, feito em 18/12/2026 | P | Escolher a licença (sugestão: MIT), criar `LICENSE` e atualizar a seção 24 do README | Arquivo `LICENSE` na raiz |
| 1.2 | ~~E-mail dos commits~~ ✅ noreply do GitHub em todo o histórico, feito em 18/12/2026 | P | Decidir se o e-mail pessoal fica no histórico. Se não: `git config user.email <id>+<usuario>@users.noreply.github.com` daqui para a frente. Trocar nos commits antigos exige `git filter-repo` e *force push* | Decisão tomada e aplicada |
| 1.3 | ~~ID do Genie no dashboard~~ ✅ mantido no JSON (não é segredo), decidido em 18/12/2026 | P | Decidir entre manter o ID em `dashboards/financas_cupons.lvdash.json` (não é segredo) ou versionar o JSON sem ele e gerá-lo com o ID só no deploy | Decisão tomada |
| 1.4 | CI básico | M | GitHub Actions com `databricks bundle validate`, um lint Python (`ruff`) e testes de `gdrive_utils.py` (nomes, detecção de HEIC) | Selo verde no README |
| 1.5 | Imagens no README | P | Capturas de tela do dashboard e do Genie **com dados fictícios** | Seção 13/14 com imagens |
| 1.6 | ~~Tornar público~~ ✅ público, conferido em 28/12/2026 | P | *Settings → Change visibility* no GitHub, depois de 1.1 a 1.3 | Repositório público |

## Fase 2 · Qualidade da extração e dos dados

| # | Item | Esforço | O que fazer | Pronto quando |
|---|---|---|---|---|
| 2.1 | ~~Dicionário de produtos~~ ✅ feito em 28/12/2026: chave por GTIN, código da loja ou descrição, ajuste manual e sugestões com `ai_similarity` (124 → 106 nomes) | M | Tabela `silver.produtos_dicionario` (nome normalizado → produto canônico), alimentada por `ai_similarity` ou revisão manual, e usada na Gold | O mesmo produto não aparece em 2 linhas na evolução de preços |
| 2.2 | Cupom longo em 2 fotos | M | Juntar fotos com a mesma `chave_acesso`, ou parte de cima e de baixo, num só cupom (unir os itens e deduplicar pelo `numero_item`) | Um cupom fotografado em 2 partes gera um só cupom completo |
| 2.3 | Validação na SEFAZ | G | Usar a chave de acesso ou o QR Code para consultar a NFC-e e comparar total e itens com o extraído | Coluna `validado_sefaz` e divergências apontadas |
| 2.4 | Privacidade na Silver | P | Aplicar `ai_mask` (CPF, nome) em `texto_ocr` e `resposta_ia`, ou apagar `content` da Bronze depois de N dias | Nenhum CPF legível nas tabelas |
| 2.5 | Benchmarks do Genie | M | Criar de 20 a 30 perguntas de avaliação com SQL de referência e rodar a avaliação do Genie | Precisão medida e acima de 90% |
| 2.6 | ~~Cadastro de fornecedores~~ ✅ feito em 28/12/2026: CNPJ corrigido pela chave de acesso e pelos dígitos verificadores, dados da Receita pela BrasilAPI, um nome por CNPJ (`gold.fornecedores`) | M | Tabela de fornecedores com chave no CNPJ | Cada CNPJ aparece com um único nome |

## Fase 3 · Novas funcionalidades

| # | Item | Esforço | O que fazer | Pronto quando |
|---|---|---|---|---|
| 3.1 | Orçamento por categoria | M | Tabela `gold.orcamento` (categoria, valor mensal) + SQL Alert quando o gasto do mês passar de X% | Alerta por e-mail ao estourar o orçamento |
| 3.2 | Previsão de gastos | P | Com 3 meses ou mais de dados, usar `ai_forecast` sobre `gastos_mensais` e um widget `forecast-line` no dashboard | Projeção do mês corrente no dashboard |
| 3.3 | Metric View | M | Criar uma Metric View (total gasto, ticket médio, % categoria) e apontar o dashboard e o Genie para ela | Métricas definidas num lugar só |
| 3.4 | Comparador de mercados | P | Página no dashboard: o mesmo produto, preço por estabelecimento no último mês | Responde "onde comprar mais barato" |
| 3.5 | Outras despesas | G | Aceitar notas de combustível, farmácia e restaurante (a categoria já existe) e, no futuro, extratos ou faturas | Esses cupons aparecem nas categorias certas |
| 3.6 | Genie no bundle | P | Quando os Asset Bundles suportarem espaços Genie, migrar o `genie/` para `resources` | O Genie é implantado pelo `bundle deploy` |

## Fase 4 · Operação e custos

| # | Item | Esforço | O que fazer | Pronto quando |
|---|---|---|---|---|
| 4.1 | Monitorar custo | P | Consulta em `system.billing.usage` filtrando o job e as AI Functions | Custo mensal conhecido |
| 4.2 | Ajustar a frequência | P | Se o volume for baixo, mudar o agendamento para 2 a 3 vezes ao dia (`--var agendamento=...`) | Menos execuções ociosas |
| 4.3 | Reprocessamento seletivo | P | Parâmetro `reprocessar_hash` para refazer um cupom sem `DELETE` manual | Reprocessar sem SQL manual |

---

## Ordem sugerida para a próxima sessão
1. **0.1 a 0.4**: o projeto fica limpo e a operação passa a ter alerta de falha.
2. **1.1 a 1.3 e 1.6**: o repositório fica público.
3. **2.1**: é o que mais melhora a análise de preços.
4. **3.1**: orçamento com alerta, o próximo ganho prático no dia a dia.

Para retomar, diga algo como *"vamos retomar o roteiro, fase 0"*.
