"""Demonstração das saídas: consultas no MongoDB (Aggregation Framework) + gráficos.

Responde às análises previstas na seção 6 da N2. Rode depois do pipeline:
    python analises.py
Resultados: tabelas no terminal, CSVs em saidas/analises/ e gráficos em saidas/graficos/.
"""
import argparse
import json
import sys
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import pandas as pd  # noqa: E402
from pymongo import MongoClient  # noqa: E402

sys.path.insert(0, str(Path(__file__).resolve().parent / "src"))
from tmdb_pipeline.config import Config  # noqa: E402

pd.set_option("display.width", 200)
pd.set_option("display.max_colwidth", 60)


# --------------------------------------------------------------------------- consultas
def _tabela(res, chave: str, casas: int = 2) -> pd.DataFrame:
    df = pd.DataFrame(list(res))
    if df.empty:
        return df
    df = df.rename(columns={"_id": chave})
    return df[[chave] + [c for c in df.columns if c != chave]].round(casas)


def visao_geral(db) -> pd.DataFrame:
    f = db.filmes
    anos = list(f.aggregate([
        {"$match": {"lancamento.ano": {"$ne": None}}},
        {"$group": {"_id": None, "min": {"$min": "$lancamento.ano"}, "max": {"$max": "$lancamento.ano"}}},
    ]))
    linhas = {
        "Filmes na coleção filmes": f.count_documents({}),
        "Com orçamento e receita informados": f.count_documents(
            {"financeiro.orcamento": {"$ne": None}, "financeiro.receita": {"$ne": None}}),
        "Com nota confiável (>= 10 votos)": f.count_documents({"avaliacao.nota_confiavel": True}),
        "Com alerta de qualidade": f.count_documents({"alertas_qualidade.0": {"$exists": True}}),
        "Idiomas originais distintos": len(f.distinct("idioma_original")),
        "Gêneros distintos": len(f.distinct("generos")),
        "Período coberto": f"{anos[0]['min']}–{anos[0]['max']}" if anos else "-",
        "Documentos em resumo_genero_ano": db.resumo_genero_ano.count_documents({}),
    }
    return pd.DataFrame(list(linhas.items()), columns=["indicador", "valor"])


def tendencia_generos_decada(db, top: int = 6) -> pd.DataFrame:
    """Usa a coleção pré-agregada resumo_genero_ano."""
    res = list(db.resumo_genero_ano.aggregate([
        {"$group": {
            "_id": {"genero": "$_id.genero",
                    "decada": {"$multiply": [{"$floor": {"$divide": ["$_id.ano", 10]}}, 10]}},
            "qtd_filmes": {"$sum": "$qtd_filmes"},
        }},
    ]))
    if not res:
        return pd.DataFrame()
    df = pd.DataFrame([{"genero": r["_id"]["genero"], "decada": int(r["_id"]["decada"]),
                        "qtd_filmes": r["qtd_filmes"]} for r in res])
    principais = df.groupby("genero")["qtd_filmes"].sum().nlargest(top).index
    tabela = (df[df.genero.isin(principais)]
              .pivot_table(index="decada", columns="genero", values="qtd_filmes", fill_value=0)
              .sort_index())
    return tabela


def desempenho_financeiro_genero(db, min_filmes: int) -> pd.DataFrame:
    res = db.filmes.aggregate([
        {"$match": {"financeiro.orcamento": {"$gte": 1_000_000}, "financeiro.receita": {"$ne": None}}},
        {"$unwind": "$generos"},
        {"$group": {
            "_id": "$generos",
            "filmes": {"$sum": 1},
            "roi_medio": {"$avg": "$financeiro.roi"},
            "lucro_medio_musd": {"$avg": {"$divide": ["$financeiro.lucro", 1_000_000]}},
            "receita_total_musd": {"$sum": {"$divide": ["$financeiro.receita", 1_000_000]}},
        }},
        {"$match": {"filmes": {"$gte": min_filmes}}},
        {"$sort": {"roi_medio": -1}},
        {"$limit": 10},
    ])
    return _tabela(res, "genero", 2)


def produtoras_mais_lucrativas(db, min_filmes: int) -> pd.DataFrame:
    res = db.filmes.aggregate([
        {"$match": {"financeiro.lucro": {"$ne": None}}},
        {"$unwind": "$produtoras"},
        {"$group": {"_id": "$produtoras", "filmes": {"$sum": 1},
                    "lucro_total_musd": {"$sum": {"$divide": ["$financeiro.lucro", 1_000_000]}}}},
        {"$match": {"filmes": {"$gte": min_filmes}}},
        {"$sort": {"lucro_total_musd": -1}},
        {"$limit": 10},
    ])
    return _tabela(res, "produtora", 1)


def sazonalidade(db) -> pd.DataFrame:
    res = db.filmes.aggregate([
        {"$match": {"lancamento.mes": {"$ne": None}}},
        {"$group": {"_id": "$lancamento.mes", "lancamentos": {"$sum": 1},
                    "receita_media_musd": {"$avg": {"$divide": ["$financeiro.receita", 1_000_000]}},
                    "popularidade_media": {"$avg": "$avaliacao.popularidade"}}},
        {"$sort": {"_id": 1}},
    ])
    return _tabela(res, "mes", 2)


def avaliacao_por_idioma(db, min_filmes: int) -> pd.DataFrame:
    res = db.filmes.aggregate([
        {"$match": {"avaliacao.nota_confiavel": True}},
        {"$group": {"_id": "$idioma_original", "filmes": {"$sum": 1},
                    "nota_media": {"$avg": "$avaliacao.nota_media"}}},
        {"$match": {"filmes": {"$gte": min_filmes}}},
        {"$sort": {"filmes": -1}},
        {"$limit": 10},
    ])
    return _tabela(res, "idioma", 2)


def mercado_por_pais(db) -> pd.DataFrame:
    res = db.filmes.aggregate([
        {"$unwind": "$paises_producao"},
        {"$group": {"_id": "$paises_producao", "filmes": {"$sum": 1}}},
        {"$sort": {"filmes": -1}},
        {"$limit": 10},
    ])
    return _tabela(res, "pais")


def cinema_brasileiro(db) -> pd.DataFrame:
    res = db.filmes.find(
        {"paises_producao": "Brazil"},
        {"_id": 1, "titulo": 1, "lancamento.ano": 1, "avaliacao.nota_media": 1, "avaliacao.popularidade": 1},
    ).sort("avaliacao.popularidade", -1).limit(10)
    return pd.DataFrame([{
        "id": d["_id"], "titulo": d["titulo"], "ano": d.get("lancamento", {}).get("ano"),
        "nota": d.get("avaliacao", {}).get("nota_media"),
        "popularidade": d.get("avaliacao", {}).get("popularidade"),
    } for d in res])


def uso_de_indice(db) -> str:
    """Mostra que a consulta por gênero usa o índice (IXSCAN) em vez de varrer a coleção (COLLSCAN)."""
    try:
        plano = db.filmes.find({"generos": "Drama"}).explain()
    except Exception as e:  # noqa: BLE001
        return f"(explain indisponível: {e})"

    estagios = []

    def procurar(no):
        if isinstance(no, dict):
            if no.get("stage") in ("IXSCAN", "COLLSCAN", "FETCH"):
                estagios.append(f"{no['stage']}" + (f" (índice: {no['indexName']})" if "indexName" in no else ""))
            for v in no.values():
                procurar(v)
        elif isinstance(no, list):
            for v in no:
                procurar(v)

    procurar(plano.get("queryPlanner", {}).get("winningPlan", {}))
    return " -> ".join(estagios) if estagios else json.dumps(plano, default=str)[:400]


# --------------------------------------------------------------------------- gráficos
def salvar_grafico(nome: str, pasta: Path):
    pasta.mkdir(parents=True, exist_ok=True)
    plt.tight_layout()
    plt.savefig(pasta / nome, dpi=120)
    plt.close()


def graficos(resultados: dict, pasta: Path):
    t = resultados.get("tendencia_generos_decada")
    if t is not None and not t.empty:
        t.plot(marker="o", figsize=(9, 5), title="Lançamentos por década — gêneros principais")
        plt.xticks(t.index)
        plt.ylabel("filmes"); plt.xlabel("década")
        salvar_grafico("01_tendencia_generos.png", pasta)

    d = resultados.get("desempenho_financeiro_genero")
    if d is not None and not d.empty:
        d.sort_values("roi_medio").plot.barh(x="genero", y="roi_medio", legend=False, figsize=(8, 5),
                                             title="ROI médio por gênero (orçamento ≥ US$ 1 mi)")
        plt.xlabel("receita ÷ orçamento")
        salvar_grafico("02_roi_por_genero.png", pasta)

    s = resultados.get("sazonalidade")
    if s is not None and not s.empty:
        s.plot.bar(x="mes", y="receita_media_musd", legend=False, figsize=(8, 4),
                   title="Receita média por mês de lançamento (US$ mi)")
        salvar_grafico("03_sazonalidade.png", pasta)

    i = resultados.get("avaliacao_por_idioma")
    if i is not None and not i.empty:
        i.sort_values("nota_media").plot.barh(x="idioma", y="nota_media", legend=False, figsize=(7, 4),
                                              title="Nota média por idioma original (só notas confiáveis)")
        salvar_grafico("04_nota_por_idioma.png", pasta)


# --------------------------------------------------------------------------- main
def executar(db, pasta_saida: Path, min_filmes: int | None = None) -> dict:
    total = db.filmes.count_documents({})
    if min_filmes is None:  # com a amostra, qualquer grupo conta; com a base completa, exige volume
        min_filmes = 1 if total < 10_000 else 30

    resultados = {
        "visao_geral": visao_geral(db),
        "tendencia_generos_decada": tendencia_generos_decada(db),
        "desempenho_financeiro_genero": desempenho_financeiro_genero(db, min_filmes),
        "produtoras_mais_lucrativas": produtoras_mais_lucrativas(db, min_filmes),
        "sazonalidade": sazonalidade(db),
        "avaliacao_por_idioma": avaliacao_por_idioma(db, min_filmes),
        "mercado_por_pais": mercado_por_pais(db),
        "cinema_brasileiro": cinema_brasileiro(db),
    }

    pasta_csv = pasta_saida / "analises"
    pasta_csv.mkdir(parents=True, exist_ok=True)
    for nome, df in resultados.items():
        print(f"\n### {nome.replace('_', ' ').upper()}")
        print(df.to_string(index=nome == "tendencia_generos_decada") if not df.empty else "(sem dados)")
        df.to_csv(pasta_csv / f"{nome}.csv", index=nome == "tendencia_generos_decada")

    print("\n### PLANO DA CONSULTA {generos: 'Drama'} (deve aparecer IXSCAN no índice 'generos')")
    print(uso_de_indice(db))

    exemplo = db.filmes.find_one({"_id": 27205}) or db.filmes.find_one()
    print("\n### EXEMPLO DE DOCUMENTO NA COLEÇÃO filmes")
    print(json.dumps(exemplo, indent=2, ensure_ascii=False, default=str))
    (pasta_csv / "exemplo_documento.json").write_text(
        json.dumps(exemplo, indent=2, ensure_ascii=False, default=str), encoding="utf-8")

    graficos(resultados, pasta_saida / "graficos")
    print(f"\nCSVs em {pasta_csv} | gráficos em {pasta_saida / 'graficos'}")
    return resultados


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--min-filmes", type=int, help="mínimo de filmes por grupo nas médias")
    a = p.parse_args()
    cfg = Config()
    with MongoClient(cfg.mongo_uri, serverSelectionTimeoutMS=5000) as cli:
        executar(cli[cfg.mongo_db], cfg.dir_saidas, a.min_filmes)


if __name__ == "__main__":
    main()
