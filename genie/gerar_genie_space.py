"""Gera genie/financas_cupons.genie.json (serialized_space do Genie) para o catálogo informado.

Uso: python genie/gerar_genie_space.py [catalogo]
"""
import hashlib, json, os, sys

CAT = sys.argv[1] if len(sys.argv) > 1 else "cupons_fiscais_databricks"
G = f"{CAT}.gold"


def gid(texto):  # ids estáveis (32 hex) para o arquivo não mudar a cada geração
    return hashlib.md5(texto.encode()).hexdigest()


def cols(*cfgs):
    return sorted(cfgs, key=lambda c: c["column_name"])


def desc(nome, texto, sinonimos=None, categ=False):
    c = {"column_name": nome, "description": [texto]}
    if sinonimos:
        c["synonyms"] = sinonimos
    if categ:
        c["enable_format_assistance"] = True
        c["enable_entity_matching"] = True
    return c


def oculta(*nomes):
    return [{"column_name": n, "exclude": True} for n in nomes]


ESTAB = desc("estabelecimento", "Nome do estabelecimento (mercado, loja) onde a compra foi feita, um por CNPJ "
             "(nome fantasia ou razão social na Receita Federal).",
             ["loja", "mercado", "supermercado", "local"], categ=True)
MES = desc("mes_referencia", "Primeiro dia do mês da compra (data de emissão do cupom).", ["mês", "competência"])
CAT_IA = desc("categoria_ia", "Categoria do item classificada pela IA (ex.: Hortifruti, Açougue, Bebidas, Limpeza).",
              ["categoria", "tipo de gasto"], categ=True)
PRODUTO = desc("produto", "Nome canônico do produto no dicionário (MAIÚSCULAS, sem acento), igual para o mesmo "
               "código de barras ou código da loja.",
               ["item", "mercadoria"], categ=True)

CNPJ = desc("cnpj_emitente", "CNPJ do estabelecimento (corrigido pela chave de acesso), 14 posições.", ["cnpj"])

tables = [
    {"identifier": f"{G}.fornecedores", "column_configs": cols(
        ESTAB,
        desc("cnpj", "CNPJ completo do estabelecimento (chave), 14 posições. Cada filial tem o seu.", ["cnpj"]),
        desc("cnpj_raiz", "8 primeiras posições do CNPJ: iguais para todas as filiais da mesma empresa/rede.",
             ["rede", "empresa"]),
        desc("razao_social", "Razão social na Receita Federal.", ["nome oficial", "empresa"]),
        desc("municipio", "Cidade do estabelecimento.", ["cidade"], categ=True),
        desc("uf", "Estado do estabelecimento.", ["estado"]),
        desc("atividade", "Atividade principal (CNAE) na Receita, ex.: supermercados, postos de combustível.",
             ["ramo", "segmento", "tipo de loja"]),
        desc("qtd_cupons", "Quantidade de cupons (compras) no estabelecimento.", ["compras", "visitas"]),
        desc("total_gasto", "Total pago (após descontos) em todas as compras no estabelecimento.", ["gasto", "valor pago"]),
        desc("primeira_compra", "Data da primeira compra registrada."),
        desc("ultima_compra", "Data da compra mais recente.", ["última vez"]),
        *oculta("origem_nome", "nome_fantasia", "situacao_cadastral", "matriz_filial"),
    )},
    {"identifier": f"{G}.evolucao_preco_produtos", "column_configs": cols(
        PRODUTO, ESTAB, MES, CAT_IA,
        desc("preco_medio", "Preço unitário médio pago no mês, neste estabelecimento.", ["preço", "valor unitário"]),
        desc("preco_medio_anterior", "Preço médio da compra anterior (mês anterior com compra) no mesmo estabelecimento."),
        desc("variacao_percentual", "Variação % do preço médio contra a compra anterior (já em %, ex.: 5.2 = 5,2%).",
             ["inflação", "aumento", "reajuste"]),
        desc("qtd_compras", "Número de vezes que o produto apareceu em cupons no mês."),
    )},
    {"identifier": f"{G}.gastos_mensais", "column_configs": cols(
        ESTAB, MES,
        desc("total_gasto", "Total efetivamente pago (após descontos) no mês e estabelecimento.", ["gasto", "despesa", "valor pago"]),
        desc("total_descontos", "Soma dos descontos obtidos.", ["economia", "desconto"]),
        desc("ticket_medio", "Gasto médio por cupom.", ["valor médio por compra"]),
        desc("qtd_cupons", "Quantidade de cupons (compras).", ["compras", "idas ao mercado"]),
        desc("cupons_com_divergencia", "Cupons em que a soma dos itens não bate com o total (conferir)."),
    )},
    {"identifier": f"{G}.gastos_por_categoria", "column_configs": cols(
        CAT_IA, MES,
        desc("total_gasto", "Soma dos itens da categoria no mês (antes dos descontos do cupom)."),
        desc("percentual_participacao", "Participação % da categoria no gasto do mês (já em %, ex.: 47.9 = 47,9%).",
             ["participação", "fatia"]),
    )},
    {"identifier": f"{G}.vw_cupons_validos", "column_configs": cols(
        ESTAB, MES,
        desc("data_emissao", "Data e hora da compra impressa no cupom.", ["data da compra", "quando"]),
        desc("valor_total", "Valor pago no cupom (após descontos).", ["total", "valor da compra"]),
        desc("valor_desconto", "Desconto total do cupom."),
        desc("forma_pagamento", "Forma de pagamento informada no cupom.", ["pagamento", "cartão", "pix"], categ=True),
        desc("cupom_id", "Identificador único do cupom (chave de acesso ou hash da foto)."),
        CNPJ,
        *oculta("file_path", "file_name", "texto_ocr", "resposta_ia", "mensagem_erro", "modelo_ia",
                "metodo_extracao", "status_extracao", "processado_em", "nome_estabelecimento", "soma_itens",
                "cnpj_emitente_lido"),
    )},
    {"identifier": f"{G}.vw_itens_validos", "column_configs": cols(
        PRODUTO, ESTAB, MES, CAT_IA,
        desc("valor_total_item", "Valor do item na linha do cupom (quantidade x preço unitário).", ["valor do item"]),
        desc("valor_unitario", "Preço unitário pago.", ["preço"]),
        desc("quantidade", "Quantidade comprada (unidades ou kg, conforme a coluna unidade)."),
        desc("data_emissao", "Data e hora da compra.", ["data da compra"]),
        *oculta("descricao_normalizada", "processado_em", "codigo_produto", "chave_produto", "cnpj_emitente"),
    )},
]

EX = [
    ("Quanto gastei por mês?",
     f"SELECT mes_referencia, SUM(total_gasto) AS total_gasto, SUM(qtd_cupons) AS cupons FROM {G}.gastos_mensais "
     "GROUP BY mes_referencia ORDER BY mes_referencia"),
    ("Qual a participação de cada categoria no último mês?",
     f"SELECT categoria_ia, total_gasto, percentual_participacao FROM {G}.gastos_por_categoria "
     f"WHERE mes_referencia = (SELECT MAX(gastos_por_categoria.mes_referencia) FROM {G}.gastos_por_categoria) "
     "ORDER BY total_gasto DESC"),
    ("Quais produtos ficaram mais caros?",
     f"SELECT produto, estabelecimento, mes_referencia, preco_medio_anterior, preco_medio, variacao_percentual "
     f"FROM {G}.evolucao_preco_produtos WHERE variacao_percentual > 0 ORDER BY variacao_percentual DESC LIMIT 20"),
    ("Quanto paguei por iogurte em cada compra?",
     f"SELECT i.data_emissao, i.estabelecimento, i.produto, i.quantidade, i.valor_unitario, i.valor_total_item "
     f"FROM {G}.vw_itens_validos i WHERE i.produto ILIKE '%IOGURTE%' ORDER BY i.data_emissao DESC"),
    ("Em quais lojas eu mais gastei?",
     f"SELECT f.estabelecimento, f.municipio, f.atividade, f.qtd_cupons, f.total_gasto, f.ultima_compra "
     f"FROM {G}.fornecedores f WHERE f.qtd_cupons > 0 ORDER BY f.total_gasto DESC"),
    ("Quais foram minhas maiores compras?",
     f"SELECT c.data_emissao, c.estabelecimento, c.valor_total, c.valor_desconto, c.forma_pagamento, c.qtd_itens "
     f"FROM {G}.vw_cupons_validos c ORDER BY c.valor_total DESC LIMIT 10"),
]

AMOSTRAS = [
    "Quanto gastei este mês?",
    "Em qual mercado eu mais gastei?",
    "Qual categoria pesa mais no meu orçamento?",
    "Quais produtos ficaram mais caros?",
    "Quanto economizei com descontos?",
    "Quais itens comprei na última compra?",
    "Em quais lojas eu compro e em que cidade?",
]

INSTRUCOES = """## PURPOSE
- Finanças pessoais a partir de cupons fiscais de supermercado (NFC-e/SAT) lidos por IA. Usuário: o dono dos cupons, sem conhecimento técnico.

## DISAMBIGUATION
- "Gasto", "quanto gastei" = valor pago após descontos: gastos_mensais.total_gasto ou vw_cupons_validos.valor_total.
- Gasto por categoria vem dos itens (antes dos descontos do cupom), por isso soma um pouco mais que o valor pago; avise quando comparar os dois.
- "Este mês"/"último mês" = maior mes_referencia com dados, não necessariamente o mês corrente.
- Para procurar um produto pelo nome, use ILIKE no produto padronizado (maiúsculas, sem acento).
- "Loja", "mercado", "fornecedor" = estabelecimento. Dados da loja (cidade, atividade, CNPJ) ficam em fornecedores, ligada aos cupons por cnpj_emitente = cnpj.
- "Rede" (todas as filiais de uma empresa) = agrupar por cnpj_raiz em fornecedores.

## DATA QUALITY NOTES
- variacao_percentual e percentual_participacao já estão em % (0-100), não divida por 100.
- variacao_percentual é nula quando é a primeira compra do produto naquele estabelecimento.

## Instructions you must follow when providing summaries
- Responda em português do Brasil e mostre valores em R$ com 2 casas decimais.
- Diga o período (meses) considerado na resposta."""

space = {
    "version": 2,
    "config": {"sample_questions": sorted([{"id": gid("q:" + q), "question": [q]} for q in AMOSTRAS],
                                          key=lambda x: x["id"])},
    "data_sources": {"tables": sorted(tables, key=lambda t: t["identifier"])},
    "instructions": {
        "text_instructions": [{"id": gid("instr"), "content": [INSTRUCOES]}],
        "example_question_sqls": sorted([{"id": gid("ex:" + q), "question": [q], "sql": [s]} for q, s in EX],
                                        key=lambda x: x["id"]),
        "join_specs": sorted([{
            "id": gid("join:cupom-itens"),
            "left": {"identifier": f"{G}.vw_cupons_validos", "alias": "vw_cupons_validos"},
            "right": {"identifier": f"{G}.vw_itens_validos", "alias": "vw_itens_validos"},
            "sql": ["`vw_cupons_validos`.`cupom_id` = `vw_itens_validos`.`cupom_id`",
                    "--rt=FROM_RELATIONSHIP_TYPE_ONE_TO_MANY--"]},
            {
            "id": gid("join:cupom-fornecedor"),
            "left": {"identifier": f"{G}.vw_cupons_validos", "alias": "vw_cupons_validos"},
            "right": {"identifier": f"{G}.fornecedores", "alias": "fornecedores"},
            "sql": ["`vw_cupons_validos`.`cnpj_emitente` = `fornecedores`.`cnpj`",
                    "--rt=FROM_RELATIONSHIP_TYPE_MANY_TO_ONE--"]}], key=lambda j: j["id"]),
    },
}
destino = os.path.join(os.path.dirname(os.path.abspath(__file__)), "financas_cupons.genie.json")
with open(destino, "w", encoding="utf-8") as f:
    json.dump(space, f, ensure_ascii=False, indent=2)
print(destino)
