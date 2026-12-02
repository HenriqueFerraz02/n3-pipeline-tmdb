"""Criação da SparkSession."""
import os
from pathlib import Path

from pyspark.sql import SparkSession

from .config import MONGO_SPARK_CONNECTOR, Config


def criar_spark(cfg: Config, com_conector_mongo: bool = True) -> SparkSession:
    # Os processos Python dos executores precisam enxergar o pacote tmdb_pipeline
    src = str(Path(__file__).resolve().parents[1])
    caminhos = os.environ.get("PYTHONPATH", "").split(os.pathsep)
    if src not in caminhos:
        os.environ["PYTHONPATH"] = os.pathsep.join([src, *filter(None, caminhos)])

    builder = (
        SparkSession.builder.appName("pipeline-tmdb-mongodb")
        .master("local[*]")
        .config("spark.driver.memory", cfg.spark_driver_memory)
        .config("spark.sql.shuffle.partitions", cfg.spark_shuffle_partitions)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.showConsoleProgress", "false")
    )
    if com_conector_mongo:
        # Baixa o MongoDB Spark Connector do Maven Central na 1ª execução
        builder = builder.config("spark.jars.packages", MONGO_SPARK_CONNECTOR)
        builder = builder.config("spark.mongodb.write.connection.uri", cfg.mongo_uri)
        builder = builder.config("spark.mongodb.read.connection.uri", cfg.mongo_uri)

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
