"""Etapa 4 — Armazenamento em Parquet (camada trusted) e registros rejeitados."""
import logging
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession

log = logging.getLogger(__name__)


def gravar_parquet(df: DataFrame, destino: Path) -> None:
    """Grava particionado por ano_lancamento (compressão snappy, padrão do Spark)."""
    (
        df.repartition("ano_lancamento")
        .write.mode("overwrite")
        .partitionBy("ano_lancamento")
        .parquet(str(destino))
    )
    log.info("Parquet gravado em %s", destino)


def ler_parquet(spark: SparkSession, origem: Path) -> DataFrame:
    return spark.read.parquet(str(origem))


def gravar_rejeitados(df: DataFrame, destino: Path) -> None:
    df.coalesce(1).write.mode("overwrite").json(str(destino))
    log.info("Registros rejeitados gravados em %s", destino)


def tamanho_pasta_mb(pasta: Path) -> float:
    return sum(p.stat().st_size for p in Path(pasta).rglob("*") if p.is_file()) / 1e6
