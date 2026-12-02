"""Testa a montagem dos documentos, índices e a coleção resumo_genero_ano com um
MongoDB simulado (mongomock). A gravação via Spark Connector exige um MongoDB real."""
import mongomock
import pytest

from tmdb_pipeline import ingestao
from tmdb_pipeline.config import Config


@pytest.fixture(scope="module")
def db(etapas):
    docs = ingestao.montar_documentos(etapas["limpo"])
    cli = mongomock.MongoClient()
    cfg = Config()
    cli[cfg.mongo_db].filmes.insert_many(
        [ingestao._para_bson(r.asDict(recursive=True)) for r in docs.collect()])
    # o mongomock não implementa $round (o MongoDB real sim): remove só o arredondamento
    original = ingestao.PIPELINE_RESUMO_GENERO_ANO
    ingestao.PIPELINE_RESUMO_GENERO_ANO = [e for e in original if "$set" not in e]
    try:
        ingestao.pos_carga(cfg, cli)
    finally:
        ingestao.PIPELINE_RESUMO_GENERO_ANO = original
    return cli[cfg.mongo_db]


def test_documento_segue_modelo_de_agregados(db):
    d = db.filmes.find_one({"_id": 27205})
    assert d["titulo"] == "Inception"
    assert d["lancamento"]["ano"] == 2010 and d["lancamento"]["mes"] == 7
    assert d["financeiro"] == {"orcamento": 160000000, "receita": 825532764,
                               "lucro": 665532764, "roi": 5.16}
    assert d["avaliacao"]["nota_confiavel"] is True
    assert d["generos"] == ["Action", "Science Fiction", "Adventure"]
    assert set(d["midia"]) == {"homepage", "poster", "fundo"}


def test_indices_criados(db):
    nomes = set(db.filmes.index_information())
    assert {"generos", "lancamento_ano", "popularidade", "idioma_original"} <= nomes


def test_resumo_genero_ano(db):
    r = db.resumo_genero_ano.find_one({"_id": {"genero": "Drama", "ano": 1994}})
    # Pulp Fiction não é Drama; Fight Club(1999) não; Forrest Gump e Shawshank são de 1994
    assert r["qtd_filmes"] == 2
    assert r["receita_total"] == 677387716 + 28341469
    assert db.resumo_genero_ano.count_documents({}) > 30


def test_analises_rodam(db, tmp_path):
    import analises
    res = analises.executar(db, tmp_path, min_filmes=1)
    assert res["visao_geral"].shape[0] == 8
    assert "Brazil" in set(res["mercado_por_pais"]["pais"])
    assert (tmp_path / "graficos" / "02_roi_por_genero.png").exists()
