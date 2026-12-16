"""Gera dashboards/financas_cupons.lvdash.json (dashboard AI/BI sobre o schema gold).

Uso: python dashboards/gerar_dashboard.py [GENIE_SPACE_ID]
Com o id, o dashboard ganha o botão "Ask Genie" ligado ao espaço (veja genie/).
As consultas usam nomes de tabela sem catálogo/schema: o bundle informa dataset_catalog/dataset_schema.
"""
import json
import os
import sys

GENIE_ID = sys.argv[1] if len(sys.argv) > 1 else os.environ.get("GENIE_SPACE_ID", "")

BRL = {"type": "number-currency", "currencyCode": "BRL", "decimalPlaces": {"type": "exact", "places": 2}}
PCT = {"type": "number-percent", "decimalPlaces": {"type": "max", "places": 1}}
MES = {"name": "monthly(mes_referencia)", "expression": 'DATE_TRUNC("MONTH", `mes_referencia`)'}
CORES = ["#0072B2", "#E69F00", "#009E73", "#CC79A7", "#56B4E9", "#D55E00", "#F0E442", "#999999"]
RUIM, BOM = "#FF7E5C", "#009E73"

datasets = [
    {
        "name": "ds_mensal", "displayName": "Gastos mensais por estabelecimento",
        "queryLines": [
            "SELECT mes_referencia, ano, mes, estabelecimento, cnpj_emitente, total_gasto, total_descontos,\n",
            "       qtd_cupons, ticket_medio, cupons_com_divergencia\n",
            "FROM gastos_mensais"],
        "columns": [
            {"displayName": "Total gasto", "description": "Soma do valor pago nos cupons", "expression": "SUM(`total_gasto`)"},
            {"displayName": "Descontos", "description": "Soma dos descontos dos cupons", "expression": "SUM(`total_descontos`)"},
            {"displayName": "Cupons", "description": "Quantidade de cupons", "expression": "SUM(`qtd_cupons`)"},
            {"displayName": "Ticket medio", "description": "Gasto médio por cupom", "expression": "SUM(`total_gasto`) / SUM(`qtd_cupons`)"},
        ],
    },
    {
        "name": "ds_itens", "displayName": "Itens dos cupons",
        "queryLines": [
            "SELECT mes_referencia, data_emissao, estabelecimento, categoria_ia, produto, unidade,\n",
            "       quantidade, valor_unitario, valor_total_item\n",
            "FROM vw_itens_validos"],
    },
    {
        "name": "ds_categoria", "displayName": "Participação por categoria",
        "queryLines": [
            "SELECT mes_referencia, categoria_ia, total_gasto, qtd_itens, qtd_cupons,\n",
            "       percentual_participacao / 100 AS participacao\n",
            "FROM gastos_por_categoria"],
    },
    {
        "name": "ds_precos", "displayName": "Evolução de preços",
        "queryLines": [
            "SELECT produto, unidade, categoria_ia, estabelecimento, mes_referencia,\n",
            "       preco_minimo, preco_medio, preco_maximo, qtd_compras, preco_medio_anterior,\n",
            "       variacao_percentual / 100 AS variacao\n",
            "FROM evolucao_preco_produtos"],
    },
]


def texto(nome, linhas, x, y, w, h):
    return {"widget": {"name": nome, "multilineTextboxSpec": {"lines": linhas}},
            "position": {"x": x, "y": y, "width": w, "height": h}}


def kpi(nome, medida, titulo, fmt, x, y):
    campo = f"measure({medida})"
    valor = {"fieldName": campo, "displayName": titulo}
    if fmt:
        valor["format"] = fmt
    return {"widget": {"name": nome,
                       "queries": [{"name": "main_query", "query": {"datasetName": "ds_mensal",
                                    "fields": [{"name": campo, "expression": f"MEASURE(`{medida}`)"}],
                                    "disaggregated": False}}],
                       "spec": {"version": 2, "widgetType": "counter",
                                "encodings": {"value": valor},
                                "frame": {"title": titulo, "showTitle": True}}},
            "position": {"x": x, "y": y, "width": 3, "height": 3}}


def grafico(nome, tipo, ds, fields, encodings, titulo, pos, descricao=None, mark=None):
    spec = {"version": 3, "widgetType": tipo, "encodings": encodings,
            "frame": {"title": titulo, "showTitle": True}}
    if descricao:
        spec["frame"].update({"description": descricao, "showDescription": True})
    if mark:
        spec["mark"] = mark
    return {"widget": {"name": nome,
                       "queries": [{"name": "main_query", "query": {"datasetName": ds, "fields": fields,
                                                                    "disaggregated": False}}],
                       "spec": spec},
            "position": pos}


def tabela(nome, ds, colunas, titulo, pos, ordens=None, descricao=None):
    fields = [{"name": c["fieldName"], "expression": f"`{c['fieldName']}`"} for c in colunas]
    query = {"datasetName": ds, "fields": fields, "disaggregated": True}
    if ordens:
        query["orders"] = ordens
    frame = {"title": titulo, "showTitle": True}
    if descricao:
        frame.update({"description": descricao, "showDescription": True})
    return {"widget": {"name": nome, "queries": [{"name": "main_query", "query": query}],
                       "spec": {"version": 2, "widgetType": "table", "encodings": {"columns": colunas},
                                "frame": frame}},
            "position": pos}


# ---------------- Página 1: Visão geral ----------------
visao = [
    texto("titulo", ["# 🧾 Finanças pessoais — cupons fiscais\n"], 0, 0, 12, 1),
    texto("subtitulo", [
        "Gastos extraídos automaticamente das fotos dos cupons (NFC-e/SAT) com IA do Databricks. "
        "Atualizado de hora em hora a partir da pasta **Cupons** do Google Drive. "
        "Use a página **Filtros** para escolher o período e os estabelecimentos.\n"], 0, 1, 12, 1),
    kpi("kpi_total", "Total gasto", "Total gasto", BRL, 0, 2),
    kpi("kpi_descontos", "Descontos", "Economia em descontos", BRL, 3, 2),
    kpi("kpi_cupons", "Cupons", "Cupons lidos", None, 6, 2),
    kpi("kpi_ticket", "Ticket medio", "Ticket médio", BRL, 9, 2),
    grafico("gasto_mensal", "bar", "ds_mensal",
            [MES, {"name": "estabelecimento", "expression": "`estabelecimento`"},
             {"name": "sum(total_gasto)", "expression": "SUM(`total_gasto`)"}],
            {"x": {"fieldName": "monthly(mes_referencia)", "scale": {"type": "temporal"}, "displayName": "Mês"},
             "y": {"fieldName": "sum(total_gasto)", "scale": {"type": "quantitative"}, "displayName": "Total gasto",
                   "format": BRL},
             "color": {"fieldName": "estabelecimento", "scale": {"type": "categorical"}, "displayName": "Estabelecimento"}},
            "Gasto por mês", {"x": 0, "y": 5, "width": 6, "height": 6},
            "Valor pago (após descontos), empilhado por estabelecimento."),
    grafico("gasto_categoria", "bar", "ds_itens",
            [{"name": "categoria_ia", "expression": "`categoria_ia`"},
             {"name": "sum(valor_total_item)", "expression": "SUM(`valor_total_item`)"}],
            {"x": {"fieldName": "sum(valor_total_item)", "scale": {"type": "quantitative"}, "displayName": "Gasto",
                   "format": BRL},
             "y": {"fieldName": "categoria_ia", "scale": {"type": "categorical", "sort": {"by": "value"}},
                   "displayName": "Categoria"},
             "label": {"show": True}},
            "Gasto por categoria", {"x": 6, "y": 5, "width": 6, "height": 6},
            "Soma dos itens (antes dos descontos), classificados pela IA."),
    grafico("participacao_mes", "bar", "ds_itens",
            [MES, {"name": "categoria_ia", "expression": "`categoria_ia`"},
             {"name": "sum(valor_total_item)", "expression": "SUM(`valor_total_item`)"}],
            {"x": {"fieldName": "monthly(mes_referencia)", "scale": {"type": "temporal"}, "displayName": "Mês"},
             "y": {"fieldName": "sum(valor_total_item)", "scale": {"type": "quantitative"}, "displayName": "Participação"},
             "color": {"fieldName": "categoria_ia", "scale": {"type": "categorical"}, "displayName": "Categoria"}},
            "Participação das categorias no mês (%)", {"x": 0, "y": 11, "width": 6, "height": 6},
            "Como o orçamento se divide entre as categorias, mês a mês.", mark={"layout": "stack-100"}),
    grafico("gasto_estabelecimento", "bar", "ds_mensal",
            [{"name": "estabelecimento", "expression": "`estabelecimento`"},
             {"name": "sum(total_gasto)", "expression": "SUM(`total_gasto`)"}],
            {"x": {"fieldName": "sum(total_gasto)", "scale": {"type": "quantitative"}, "displayName": "Total gasto",
                   "format": BRL},
             "y": {"fieldName": "estabelecimento", "scale": {"type": "categorical", "sort": {"by": "value"}},
                   "displayName": "Estabelecimento"},
             "label": {"show": True}},
            "Onde mais gastei", {"x": 6, "y": 11, "width": 6, "height": 6}),
    texto("secao_detalhe", ["## Detalhe mensal\n"], 0, 17, 12, 1),
    tabela("tabela_categoria", "ds_categoria", [
        {"fieldName": "mes_referencia", "displayName": "Mês"},
        {"fieldName": "categoria_ia", "displayName": "Categoria"},
        {"fieldName": "total_gasto", "displayName": "Gasto", "format": BRL},
        {"fieldName": "participacao", "displayName": "% do mês", "format": PCT},
        {"fieldName": "qtd_itens", "displayName": "Itens"},
        {"fieldName": "qtd_cupons", "displayName": "Cupons"}],
        "Gasto por categoria (gold.gastos_por_categoria)", {"x": 0, "y": 18, "width": 6, "height": 7},
        ordens=[{"direction": "DESC", "expression": "`mes_referencia`"}, {"direction": "DESC", "expression": "`total_gasto`"}]),
    tabela("tabela_mensal", "ds_mensal", [
        {"fieldName": "mes_referencia", "displayName": "Mês"},
        {"fieldName": "estabelecimento", "displayName": "Estabelecimento"},
        {"fieldName": "total_gasto", "displayName": "Gasto", "format": BRL},
        {"fieldName": "total_descontos", "displayName": "Descontos", "format": BRL},
        {"fieldName": "qtd_cupons", "displayName": "Cupons"},
        {"fieldName": "ticket_medio", "displayName": "Ticket médio", "format": BRL},
        {"fieldName": "cupons_com_divergencia", "displayName": "Cupons a conferir",
         "style": {"type": "basic", "rules": [{"condition": {"operand": {"type": "data-value", "value": "0"}, "operator": ">"},
                                                "backgroundColor": {"hex": RUIM}}]}}],
        "Gasto por estabelecimento (gold.gastos_mensais)", {"x": 6, "y": 18, "width": 6, "height": 7},
        ordens=[{"direction": "DESC", "expression": "`mes_referencia`"}, {"direction": "DESC", "expression": "`total_gasto`"}],
        descricao="'Cupons a conferir' = soma dos itens não bate com o total pago (flag_divergencia_valor)."),
]

# ---------------- Página 2: Preços ----------------
filtro_produto = {
    "widget": {"name": "filtro_produto",
               "queries": [{"name": "q_produto", "query": {"datasetName": "ds_precos",
                            "fields": [{"name": "produto", "expression": "`produto`"}], "disaggregated": False}}],
               "spec": {"version": 2, "widgetType": "filter-multi-select",
                        "encodings": {"fields": [{"fieldName": "produto", "displayName": "Produto", "queryName": "q_produto"}]},
                        "frame": {"title": "Produto", "showTitle": True}}},
    "position": {"x": 0, "y": 2, "width": 6, "height": 2}}
filtro_categoria_preco = {
    "widget": {"name": "filtro_categoria_preco",
               "queries": [{"name": "q_cat_preco", "query": {"datasetName": "ds_precos",
                            "fields": [{"name": "categoria_ia", "expression": "`categoria_ia`"}], "disaggregated": False}}],
               "spec": {"version": 2, "widgetType": "filter-multi-select",
                        "encodings": {"fields": [{"fieldName": "categoria_ia", "displayName": "Categoria", "queryName": "q_cat_preco"}]},
                        "frame": {"title": "Categoria", "showTitle": True}}},
    "position": {"x": 6, "y": 2, "width": 6, "height": 2}}

precos = [
    texto("titulo_precos", ["# 📈 Inflação pessoal — evolução de preços\n"], 0, 0, 12, 1),
    texto("subtitulo_precos", [
        "Preço unitário de cada produto (nome padronizado pela IA) por estabelecimento e mês. "
        "A variação compara com a compra anterior no mesmo estabelecimento: "
        "**vermelho** = subiu, **verde** = caiu. Escolha produtos no filtro para ver a evolução no gráfico.\n"],
        0, 1, 12, 1),
    filtro_produto, filtro_categoria_preco,
    grafico("linha_preco", "line", "ds_precos",
            [MES, {"name": "estabelecimento", "expression": "`estabelecimento`"},
             {"name": "avg(preco_medio)", "expression": "AVG(`preco_medio`)"}],
            {"x": {"fieldName": "monthly(mes_referencia)", "scale": {"type": "temporal"}, "displayName": "Mês"},
             "y": {"fieldName": "avg(preco_medio)", "scale": {"type": "quantitative"}, "displayName": "Preço médio",
                   "format": BRL},
             "color": {"fieldName": "estabelecimento", "scale": {"type": "categorical"}, "displayName": "Estabelecimento"}},
            "Preço médio por mês e estabelecimento", {"x": 0, "y": 4, "width": 12, "height": 6},
            "Selecione um ou mais produtos no filtro acima para comparar."),
    tabela("tabela_precos", "ds_precos", [
        {"fieldName": "produto", "displayName": "Produto"},
        {"fieldName": "categoria_ia", "displayName": "Categoria"},
        {"fieldName": "estabelecimento", "displayName": "Estabelecimento"},
        {"fieldName": "mes_referencia", "displayName": "Mês"},
        {"fieldName": "unidade", "displayName": "Un."},
        {"fieldName": "preco_minimo", "displayName": "Mín.", "format": BRL},
        {"fieldName": "preco_medio", "displayName": "Médio", "format": BRL},
        {"fieldName": "preco_maximo", "displayName": "Máx.", "format": BRL},
        {"fieldName": "preco_medio_anterior", "displayName": "Anterior", "format": BRL},
        {"fieldName": "variacao", "displayName": "Variação", "format": PCT,
         "style": {"type": "basic", "rules": [
             {"condition": {"operand": {"type": "data-value", "value": "0"}, "operator": ">"}, "backgroundColor": {"hex": RUIM}},
             {"condition": {"operand": {"type": "data-value", "value": "0"}, "operator": "<"}, "backgroundColor": {"hex": BOM}}]}},
        {"fieldName": "qtd_compras", "displayName": "Compras"}],
        "Preços por produto (gold.evolucao_preco_produtos)", {"x": 0, "y": 10, "width": 12, "height": 9},
        ordens=[{"direction": "ASC", "expression": "`produto`"}, {"direction": "DESC", "expression": "`mes_referencia`"}]),
]

# ---------------- Página de filtros globais ----------------
filtros = [
    {"widget": {"name": "filtro_periodo",
                "queries": [{"name": f"q_mes_{ds}", "query": {"datasetName": ds,
                             "fields": [{"name": "mes_referencia", "expression": "`mes_referencia`"}], "disaggregated": False}}
                            for ds in ("ds_mensal", "ds_itens", "ds_categoria", "ds_precos")],
                "spec": {"version": 2, "widgetType": "filter-date-range-picker",
                         "encodings": {"fields": [{"fieldName": "mes_referencia", "queryName": f"q_mes_{ds}"}
                                                  for ds in ("ds_mensal", "ds_itens", "ds_categoria", "ds_precos")]},
                         "frame": {"title": "Período (mês de referência)", "showTitle": True}}},
     "position": {"x": 0, "y": 0, "width": 6, "height": 2}},
    {"widget": {"name": "filtro_estabelecimento",
                "queries": [{"name": f"q_est_{ds}", "query": {"datasetName": ds,
                             "fields": [{"name": "estabelecimento", "expression": "`estabelecimento`"}], "disaggregated": False}}
                            for ds in ("ds_mensal", "ds_itens", "ds_precos")],
                "spec": {"version": 2, "widgetType": "filter-multi-select",
                         "encodings": {"fields": [{"fieldName": "estabelecimento", "displayName": "Estabelecimento",
                                                   "queryName": f"q_est_{ds}"} for ds in ("ds_mensal", "ds_itens", "ds_precos")]},
                         "frame": {"title": "Estabelecimento", "showTitle": True}}},
     "position": {"x": 6, "y": 0, "width": 6, "height": 2}},
]

dashboard = {
    "datasets": datasets,
    "pages": [
        {"name": "visao_geral", "displayName": "Visão geral", "pageType": "PAGE_TYPE_CANVAS",
         "layoutVersion": "GRID_V1", "layout": visao},
        {"name": "precos", "displayName": "Inflação pessoal", "pageType": "PAGE_TYPE_CANVAS",
         "layoutVersion": "GRID_V1", "layout": precos},
        {"name": "filtros", "displayName": "Filtros", "pageType": "PAGE_TYPE_GLOBAL_FILTERS",
         "layoutVersion": "GRID_V1", "layout": filtros},
    ],
    "uiSettings": {"theme": {
        "canvasBackgroundColor": {"light": "#F7F9FB", "dark": "#1F272D"},
        "widgetBackgroundColor": {"light": "#FFFFFF", "dark": "#11171C"},
        "widgetBorderColor": {"light": "#FFFFFF", "dark": "#11171C"},
        "fontColor": {"light": "#11171C", "dark": "#E8ECF0"},
        "selectionColor": {"light": "#2272B4", "dark": "#8ACAFF"},
        "visualizationColors": CORES,
        "widgetHeaderAlignment": "LEFT",
        "widgetCornerRadius": 10},
        "genieSpace": {"isEnabled": True, "overrideId": "01f1f8fad4411a379ee00dca01f4f12e", "enablementMode": "ENABLED"}},
}
if GENIE_ID:
    dashboard["uiSettings"]["genieSpace"] = {"isEnabled": True, "overrideId": GENIE_ID, "enablementMode": "ENABLED"}
destino = os.path.join(os.path.dirname(os.path.abspath(__file__)), "financas_cupons.lvdash.json")
with open(destino, "w", encoding="utf-8") as f:
    json.dump(dashboard, f, ensure_ascii=False, indent=2)
print("ok", destino)

# Checagem: nomes de campos x encodings
for page in dashboard["pages"]:
    for item in page["layout"]:
        w = item["widget"]
        if "spec" not in w or w["spec"]["widgetType"].startswith("filter"):
            continue
        nomes = {f["name"] for q in w["queries"] for f in q["query"]["fields"]}
        enc = w["spec"]["encodings"]
        usados = []
        for k, v in enc.items():
            if isinstance(v, dict) and "fieldName" in v:
                usados.append(v["fieldName"])
            if k == "columns":
                usados += [c["fieldName"] for c in v]
        faltando = [u for u in usados if u not in nomes]
        assert not faltando, (w["name"], faltando)
print("checagem de campos ok")
