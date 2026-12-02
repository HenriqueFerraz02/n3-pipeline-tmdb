"""Etapa 3 — Limpeza e transformação.

Regras (seção 5 da N2 + planilha de mapeamento):
  * remover duplicados pelo id (fica o registro com mais votos);
  * descartar filmes sem id ou sem título;
  * budget, revenue e runtime iguais a 0 viram nulo ("não informado");
  * release_date vira data e gera ano_lancamento / mes_lancamento;
  * campos de lista viram arrays, sem espaços;
  * lucro = receita - orçamento; roi = receita / orçamento (quando ambos existem);
  * nota_confiavel = votos >= 10;
  * validações de domínio (status, faixa da nota, formato do imdb_id, duração > 600)
    geram alertas_qualidade no próprio registro.
"""
from datetime import date

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

STATUS_CONHECIDOS = [
    "Released",
    "Post Production",
    "In Production",
    "Planned",
    "Rumored",
    "Canceled",
]

CAMPOS_LISTA = {
    "genres": "generos",
    "production_companies": "produtoras",
    "production_countries": "paises_producao",
    "spoken_languages": "idiomas_falados",
    "keywords": "palavras_chave",
}

CAMPOS_TEXTO = [
    "title",
    "original_title",
    "overview",
    "tagline",
    "status",
    "original_language",
    "imdb_id",
    "homepage",
    "poster_path",
    "backdrop_path",
]


def _texto_limpo(col: str):
    """trim + espaços repetidos viram um só + vazio vira nulo."""
    limpo = F.trim(F.regexp_replace(F.col(col), r"\s+", " "))
    return F.when(limpo == "", None).otherwise(limpo)


def _lista_para_array(col: str):
    """'Action, Science Fiction' -> ['Action', 'Science Fiction'] (nulo -> [])."""
    partes = F.split(F.coalesce(F.col(col), F.lit("")), ",")
    sem_espaco = F.transform(partes, lambda x: F.trim(x))
    return F.array_distinct(F.filter(sem_espaco, lambda x: x != ""))


def _positivo_ou_nulo(col: str):
    """0 ou negativo = não informado."""
    return F.when(F.col(col) > 0, F.col(col))


def separar_sem_identificacao(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Retorna (validos, rejeitados) — rejeita linhas sem id ou sem título."""
    titulo = F.trim(F.coalesce(F.col("title"), F.lit("")))
    motivo = (
        F.when(F.col("id").isNull(), "sem_id")
        .when(titulo == "", "sem_titulo")
    )
    marcado = df.withColumn("_motivo", motivo)
    rejeitados = marcado.filter(F.col("_motivo").isNotNull()).select(
        F.col("_motivo").alias("motivo"),
        F.to_json(F.struct(*[F.col(c) for c in df.columns])).alias("linha_original"),
    )
    validos = marcado.filter(F.col("_motivo").isNull()).drop("_motivo")
    return validos, rejeitados


def remover_duplicados(df: DataFrame) -> DataFrame:
    """Mantém 1 registro por id: o de maior vote_count (desempate: popularidade)."""
    janela = Window.partitionBy("id").orderBy(
        F.col("vote_count").desc_nulls_last(), F.col("popularity").desc_nulls_last()
    )
    return (
        df.withColumn("_ordem", F.row_number().over(janela))
        .filter(F.col("_ordem") == 1)
        .drop("_ordem")
    )


def transformar(df: DataFrame, data_carga: date, votos_minimos: int = 10, duracao_max: int = 600) -> DataFrame:
    for c in CAMPOS_TEXTO:
        df = df.withColumn(c, _texto_limpo(c))

    # --- validações de domínio -> alertas ---------------------------------------
    alertas = F.array_compact(
        F.array(
            F.when(F.col("status").isNotNull() & ~F.col("status").isin(STATUS_CONHECIDOS), F.lit("status_desconhecido")),
            F.when((F.col("vote_average") < 0) | (F.col("vote_average") > 10), F.lit("nota_fora_da_faixa")),
            F.when(F.col("imdb_id").isNotNull() & ~F.col("imdb_id").rlike(r"^tt\d+$"), F.lit("imdb_id_invalido")),
            F.when(F.col("runtime") > duracao_max, F.lit("duracao_acima_de_600_min")),
            F.when(F.col("vote_count") < 0, F.lit("votos_negativos")),
            F.when(F.col("popularity") < 0, F.lit("popularidade_negativa")),
        )
    )
    df = df.withColumn("alertas_qualidade", alertas)

    orcamento = _positivo_ou_nulo("budget")
    receita = _positivo_ou_nulo("revenue")

    resultado = df.select(
        F.col("id"),
        F.col("title").alias("titulo"),
        F.col("original_title").alias("titulo_original"),
        F.col("overview").alias("sinopse"),
        F.col("tagline"),
        F.when(F.col("status").isin(STATUS_CONHECIDOS), F.col("status")).alias("status"),
        F.col("release_date").alias("data_lancamento"),
        F.year("release_date").alias("ano_lancamento"),
        F.month("release_date").alias("mes_lancamento"),
        _positivo_ou_nulo("runtime").alias("duracao_min"),
        F.coalesce(F.col("adult"), F.lit(False)).alias("adulto"),
        orcamento.alias("orcamento"),
        receita.alias("receita"),
        F.when(orcamento.isNotNull() & receita.isNotNull(), receita - orcamento).alias("lucro"),
        F.when(orcamento.isNotNull() & receita.isNotNull(), F.round(receita / orcamento, 2)).alias("roi"),
        F.when(F.col("vote_average").between(0, 10), F.col("vote_average")).alias("nota_media"),
        F.when(F.col("vote_count") >= 0, F.col("vote_count")).alias("votos"),
        F.when(F.col("popularity") >= 0, F.col("popularity")).alias("popularidade"),
        (F.coalesce(F.col("vote_count"), F.lit(0)) >= votos_minimos).alias("nota_confiavel"),
        F.lower(F.col("original_language")).alias("idioma_original"),
        *[_lista_para_array(origem).alias(destino) for origem, destino in CAMPOS_LISTA.items()],
        F.when(F.col("imdb_id").rlike(r"^tt\d+$"), F.col("imdb_id")).alias("imdb_id"),
        F.col("homepage"),
        F.col("poster_path").alias("poster"),
        F.col("backdrop_path").alias("fundo"),
        F.col("alertas_qualidade"),
        F.lit(data_carga).cast("date").alias("data_carga"),
    )
    return resultado
