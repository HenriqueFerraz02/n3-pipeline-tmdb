"""Configurações do pipeline (lidas de variáveis de ambiente / arquivo .env)."""
import os
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path

try:  # o .env é opcional
    from dotenv import load_dotenv

    load_dotenv()
except ImportError:  # pragma: no cover
    pass

RAIZ = Path(__file__).resolve().parents[2]

KAGGLE_DATASET = "asaniczka/tmdb-movies-dataset-2023-930k-movies"
NOME_ARQUIVO_CSV = "TMDB_movie_dataset_v11.csv"

# Versão do conector compatível com Spark 3.5 / Scala 2.12
MONGO_SPARK_CONNECTOR = "org.mongodb.spark:mongo-spark-connector_2.12:10.4.0"


@dataclass
class Config:
    data_carga: date = field(default_factory=date.today)

    # Pastas (camadas do data lake local)
    dir_raw: Path = RAIZ / "data" / "raw"
    dir_trusted: Path = RAIZ / "data" / "trusted" / "filmes"
    dir_rejeitados: Path = RAIZ / "data" / "rejeitados"
    dir_amostra: Path = RAIZ / "data" / "amostra"
    dir_saidas: Path = RAIZ / "saidas"

    # MongoDB
    mongo_uri: str = os.getenv("MONGO_URI", "mongodb://localhost:27017")
    mongo_db: str = os.getenv("MONGO_DB", "tmdb")
    colecao_filmes: str = "filmes"
    colecao_resumo: str = "resumo_genero_ano"

    # Spark
    spark_driver_memory: str = os.getenv("SPARK_DRIVER_MEMORY", "4g")
    spark_shuffle_partitions: int = int(os.getenv("SPARK_SHUFFLE_PARTITIONS", "8"))

    # Regras de negócio (planilha de mapeamento da N2)
    votos_minimos_nota_confiavel: int = 10
    duracao_maxima_revisao: int = 600

    @property
    def data_carga_str(self) -> str:
        return self.data_carga.isoformat()
