"""Etapa 5 — Ingestão no MongoDB.

1. Monta o documento do agregado Filme (subdocumentos + arrays embutidos);
2. grava na coleção `filmes` pelo MongoDB Spark Connector
   (ou, como alternativa, por PyMongo em lotes — útil se o conector não puder ser baixado);
3. cria os índices; 4. gera a coleção pré-agregada `resumo_genero_ano`.
"""
import logging
from datetime import date, datetime

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pymongo import ASCENDING, DESCENDING, MongoClient

from .config import Config

log = logging.getLogger(__name__)


def montar_documentos(df: DataFrame) -> DataFrame:
    """Converte o Parquet (colunas planas) no formato do modelo de agregados da N2."""
    return df.select(
        F.col("id").alias("_id"),
        "titulo",
        "titulo_original",
        "sinopse",
        "tagline",
        "adulto",
        "duracao_min",
        "idioma_original",
        "imdb_id",
        F.struct(
            F.col("status"),
            F.col("data_lancamento").alias("data"),
            F.col("ano_lancamento").alias("ano"),
            F.col("mes_lancamento").alias("mes"),
        ).alias("lancamento"),
        F.struct(
            F.col("orcamento"), F.col("receita"), F.col("lucro"), F.col("roi")
        ).alias("financeiro"),
        F.struct(
            F.col("nota_media"), F.col("votos"), F.col("popularidade"), F.col("nota_confiavel")
        ).alias("avaliacao"),
        "generos",
        "produtoras",
        "paises_producao",
        "idiomas_falados",
        "palavras_chave",
        F.struct(F.col("homepage"), F.col("poster"), F.col("fundo")).alias("midia"),
        "alertas_qualidade",
        "data_carga",
    )


# --------------------------------------------------------------------------- gravação
def gravar_com_spark_connector(docs: DataFrame, cfg: Config) -> None:
    (
        docs.write.format("mongodb")
        .mode("overwrite")  # carga completa diária: recria a coleção
        .option("connection.uri", cfg.mongo_uri)
        .option("database", cfg.mongo_db)
        .option("collection", cfg.colecao_filmes)
        .save()
    )


def _para_bson(valor):
    """datetime.date não é aceito pelo BSON — converte para datetime."""
    if isinstance(valor, dict):
        return {k: _para_bson(v) for k, v in valor.items()}
    if isinstance(valor, list):
        return [_para_bson(v) for v in valor]
    if isinstance(valor, date) and not isinstance(valor, datetime):
        return datetime(valor.year, valor.month, valor.day)
    return valor


def gravar_com_pymongo(docs: DataFrame, cfg: Config, tamanho_lote: int = 5000) -> None:
    uri, banco, colecao = cfg.mongo_uri, cfg.mongo_db, cfg.colecao_filmes
    with MongoClient(uri) as cliente:
        cliente[banco].drop_collection(colecao)

    def gravar_particao(linhas):
        with MongoClient(uri) as cli:
            col = cli[banco][colecao]
            lote = []
            for linha in linhas:
                lote.append(_para_bson(linha.asDict(recursive=True)))
                if len(lote) >= tamanho_lote:
                    col.insert_many(lote, ordered=False)
                    lote = []
            if lote:
                col.insert_many(lote, ordered=False)

    docs.foreachPartition(gravar_particao)


# --------------------------------------------------------------------------- pós-carga
INDICES = [
    ("generos", [("generos", ASCENDING)]),
    ("lancamento_ano", [("lancamento.ano", ASCENDING)]),
    ("popularidade", [("avaliacao.popularidade", DESCENDING)]),
    ("idioma_original", [("idioma_original", ASCENDING)]),
]

PIPELINE_RESUMO_GENERO_ANO = [
    {"$match": {"lancamento.ano": {"$ne": None}}},
    {"$unwind": "$generos"},
    {
        "$group": {
            "_id": {"genero": "$generos", "ano": "$lancamento.ano"},
            "qtd_filmes": {"$sum": 1},
            "receita_total": {"$sum": "$financeiro.receita"},
            # nota média só de filmes com votos suficientes (nota_confiavel = true)
            "nota_media": {
                "$avg": {"$cond": ["$avaliacao.nota_confiavel", "$avaliacao.nota_media", None]}
            },
            "popularidade_media": {"$avg": "$avaliacao.popularidade"},
        }
    },
    {
        "$set": {
            "nota_media": {"$round": ["$nota_media", 2]},
            "popularidade_media": {"$round": ["$popularidade_media", 2]},
        }
    },
]


def criar_indices(db, cfg: Config) -> list[str]:
    col = db[cfg.colecao_filmes]
    for nome, chaves in INDICES:
        col.create_index(chaves, name=nome)
    return [i["name"] for i in col.list_indexes()]


def gerar_resumo_genero_ano(db, cfg: Config) -> int:
    pipeline = PIPELINE_RESUMO_GENERO_ANO + [{"$out": cfg.colecao_resumo}]
    db[cfg.colecao_filmes].aggregate(pipeline, allowDiskUse=True)
    return db[cfg.colecao_resumo].count_documents({})


def pos_carga(cfg: Config, cliente: MongoClient | None = None) -> dict:
    fechar = cliente is None
    cliente = cliente or MongoClient(cfg.mongo_uri)
    try:
        db = cliente[cfg.mongo_db]
        indices = criar_indices(db, cfg)
        qtd_resumo = gerar_resumo_genero_ano(db, cfg)
        qtd_filmes = db[cfg.colecao_filmes].count_documents({})
        return {"filmes_no_mongodb": qtd_filmes, "documentos_resumo_genero_ano": qtd_resumo, "indices": indices}
    finally:
        if fechar:
            cliente.close()


def ingerir(df_parquet: DataFrame, cfg: Config, writer: str = "spark") -> dict:
    docs = montar_documentos(df_parquet)
    if writer == "spark":
        log.info("Gravando no MongoDB via MongoDB Spark Connector…")
        gravar_com_spark_connector(docs, cfg)
    elif writer == "pymongo":
        log.info("Gravando no MongoDB via PyMongo (insert_many em lotes)…")
        gravar_com_pymongo(docs, cfg)
    else:
        raise ValueError(f"writer inválido: {writer}")
    log.info("Criando índices e coleção %s…", cfg.colecao_resumo)
    return pos_carga(cfg)
