import sys
from datetime import date
from pathlib import Path

import pytest

RAIZ = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(RAIZ / "src"))
sys.path.insert(0, str(RAIZ))

from tmdb_pipeline import transformacao, validacao  # noqa: E402
from tmdb_pipeline.config import Config  # noqa: E402
from tmdb_pipeline.spark import criar_spark  # noqa: E402

AMOSTRA = RAIZ / "data" / "amostra" / "tmdb_amostra.csv"
DATA_CARGA = date(2026, 11, 17)


@pytest.fixture(scope="session")
def spark():
    s = criar_spark(Config(spark_driver_memory="1g"), com_conector_mongo=False)
    yield s
    s.stop()


@pytest.fixture(scope="session")
def etapas(spark):
    """Executa leitura -> validação -> limpeza sobre a amostra e devolve cada etapa."""
    bruto = validacao.ler_csv(spark, AMOSTRA)
    validos, inv_schema = validacao.separar_invalidos(bruto)
    validos, inv_ident = transformacao.separar_sem_identificacao(validos)
    limpo = transformacao.transformar(transformacao.remover_duplicados(validos), DATA_CARGA).cache()
    return {"bruto": bruto, "inv_schema": inv_schema, "inv_ident": inv_ident,
            "validos": validos, "limpo": limpo}


@pytest.fixture(scope="session")
def filmes(etapas):
    return {r["id"]: r.asDict(recursive=True) for r in etapas["limpo"].collect()}
