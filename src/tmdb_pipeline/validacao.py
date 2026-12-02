"""Etapa 2 — Leitura e validação.

O Spark lê o CSV com um schema EXPLÍCITO (tipos da seção 4 da N2). Linhas que não
respeitam o schema (ex.: id = "abc", data em formato inválido) são capturadas na
coluna _registro_invalido e gravadas à parte, na pasta data/rejeitados.
"""
import csv
import logging
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

log = logging.getLogger(__name__)

COLUNA_CORROMPIDA = "_registro_invalido"

# Tipos de cada atributo do CSV (planilha de mapeamento da N2)
TIPOS_CSV: dict[str, T.DataType] = {
    "id": T.IntegerType(),
    "title": T.StringType(),
    "vote_average": T.DoubleType(),
    "vote_count": T.IntegerType(),
    "status": T.StringType(),
    "release_date": T.DateType(),
    "revenue": T.LongType(),
    "runtime": T.IntegerType(),
    "adult": T.BooleanType(),
    "backdrop_path": T.StringType(),
    "budget": T.LongType(),
    "homepage": T.StringType(),
    "imdb_id": T.StringType(),
    "original_language": T.StringType(),
    "original_title": T.StringType(),
    "overview": T.StringType(),
    "popularity": T.DoubleType(),
    "poster_path": T.StringType(),
    "tagline": T.StringType(),
    "genres": T.StringType(),
    "production_companies": T.StringType(),
    "production_countries": T.StringType(),
    "spoken_languages": T.StringType(),
    "keywords": T.StringType(),
}


def ler_cabecalho(caminho: Path) -> list[str]:
    with open(caminho, newline="", encoding="utf-8") as f:
        return next(csv.reader(f))


def montar_schema(cabecalho: list[str]) -> T.StructType:
    """Monta o schema NA ORDEM das colunas do arquivo.

    O Spark aplica o schema por posição; montar a partir do cabeçalho deixa o
    pipeline robusto se o Kaggle mudar a ordem das colunas.
    """
    faltando = set(TIPOS_CSV) - set(cabecalho)
    if faltando:
        raise ValueError(f"Colunas obrigatórias ausentes no CSV: {sorted(faltando)}")
    extras = [c for c in cabecalho if c not in TIPOS_CSV]
    if extras:
        log.warning("Colunas não mapeadas serão lidas como texto e ignoradas: %s", extras)

    campos = [T.StructField(c, TIPOS_CSV.get(c, T.StringType()), True) for c in cabecalho]
    campos.append(T.StructField(COLUNA_CORROMPIDA, T.StringType(), True))
    return T.StructType(campos)


def ler_csv(spark: SparkSession, caminho: Path, limite: int | None = None) -> DataFrame:
    schema = montar_schema(ler_cabecalho(caminho))
    df = (
        spark.read.format("csv")
        .schema(schema)
        .option("header", True)
        .option("multiLine", True)  # sinopses com quebra de linha
        .option("quote", '"')
        .option("escape", '"')  # aspas dentro de texto vêm duplicadas ("")
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", COLUNA_CORROMPIDA)
        .option("dateFormat", "yyyy-MM-dd")
        .option("encoding", "UTF-8")
        .load(str(caminho))
    )
    if limite:
        df = df.limit(limite)
    return df


def separar_invalidos(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Retorna (validos, rejeitados_schema).

    Obs.: o Spark exige cache antes de filtrar só pela coluna de registro corrompido.
    """
    df = df.cache()
    invalidos = df.filter(F.col(COLUNA_CORROMPIDA).isNotNull()).select(
        F.lit("schema").alias("motivo"), F.col(COLUNA_CORROMPIDA).alias("linha_original")
    )
    validos = df.filter(F.col(COLUNA_CORROMPIDA).isNull()).drop(COLUNA_CORROMPIDA)
    return validos, invalidos
