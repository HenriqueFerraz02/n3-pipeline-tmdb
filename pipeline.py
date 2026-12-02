"""Pipeline de Big Data: TMDB Movies (CSV) -> Parquet -> MongoDB.

Exemplos:
    python pipeline.py --fonte amostra                 # roda com a amostra do repositório
    python pipeline.py --fonte kaggle                  # baixa o dataset completo do Kaggle
    python pipeline.py --fonte arquivo --arquivo ~/Downloads/TMDB_movie_dataset_v11.csv
    python pipeline.py --fonte kaggle --limite 100000  # só as primeiras 100 mil linhas
    python pipeline.py --fonte amostra --ate parquet   # para antes do MongoDB
"""
import argparse
import json
import logging
import sys
import time
from datetime import date
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent / "src"))

from tmdb_pipeline import armazenamento, captura, ingestao, transformacao, validacao  # noqa: E402
from tmdb_pipeline.config import Config  # noqa: E402
from tmdb_pipeline.spark import criar_spark  # noqa: E402

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)-7s | %(message)s", datefmt="%H:%M:%S")
log = logging.getLogger("pipeline")


def args():
    p = argparse.ArgumentParser(description="Pipeline TMDB -> MongoDB")
    p.add_argument("--fonte", choices=["kaggle", "arquivo", "amostra"], default="amostra")
    p.add_argument("--arquivo", help="caminho do CSV quando --fonte arquivo")
    p.add_argument("--limite", type=int, help="processa só as N primeiras linhas (testes)")
    p.add_argument("--writer", choices=["spark", "pymongo"], default="spark",
                   help="como gravar no MongoDB (padrão: MongoDB Spark Connector)")
    p.add_argument("--ate", choices=["captura", "parquet", "mongodb"], default="mongodb",
                   help="última etapa a executar")
    p.add_argument("--data-carga", type=date.fromisoformat, help="AAAA-MM-DD (padrão: hoje)")
    return p.parse_args()


class Cronometro:
    def __init__(self):
        self.tempos = {}

    def etapa(self, nome):
        cron = self

        class _Ctx:
            def __enter__(self):
                log.info("▶ %s", nome)
                self.t = time.perf_counter()

            def __exit__(self, *exc):
                cron.tempos[nome] = round(time.perf_counter() - self.t, 2)
                log.info("✔ %s (%.1fs)", nome, cron.tempos[nome])

        return _Ctx()


def main():
    a = args()
    cfg = Config(data_carga=a.data_carga or date.today())
    cron = Cronometro()
    rel: dict = {"data_carga": cfg.data_carga_str, "fonte": a.fonte}

    # 1. Captura -----------------------------------------------------------------
    with cron.etapa("1. Captura"):
        csv_raw = captura.capturar(cfg, a.fonte, a.arquivo)
        rel["arquivo_raw"] = str(csv_raw.relative_to(cfg.dir_raw.parents[1]))
        rel["tamanho_csv_mb"] = round(csv_raw.stat().st_size / 1e6, 2)
    if a.ate == "captura":
        return

    spark = criar_spark(cfg, com_conector_mongo=(a.ate == "mongodb" and a.writer == "spark"))
    try:
        # 2. Leitura e validação -------------------------------------------------
        with cron.etapa("2. Leitura e validação (schema explícito)"):
            bruto = validacao.ler_csv(spark, csv_raw, a.limite)
            validos, inv_schema = validacao.separar_invalidos(bruto)
            validos, inv_ident = transformacao.separar_sem_identificacao(validos)
            rejeitados = inv_schema.unionByName(inv_ident).cache()
            rel["linhas_lidas"] = bruto.count()
            rel["rejeitadas_schema"] = inv_schema.count()
            rel["rejeitadas_sem_id_ou_titulo"] = inv_ident.count()
            if rejeitados.count():
                armazenamento.gravar_rejeitados(
                    rejeitados, cfg.dir_rejeitados / f"data_carga={cfg.data_carga_str}"
                )

        # 3. Limpeza e transformação ---------------------------------------------
        with cron.etapa("3. Limpeza e transformação"):
            antes = validos.count()
            sem_dup = transformacao.remover_duplicados(validos)
            limpo = transformacao.transformar(
                sem_dup, cfg.data_carga, cfg.votos_minimos_nota_confiavel, cfg.duracao_maxima_revisao
            ).cache()
            rel["duplicados_removidos"] = antes - limpo.count()
            rel["filmes_limpos"] = limpo.count()
            rel["filmes_com_alerta_qualidade"] = limpo.filter("size(alertas_qualidade) > 0").count()

        # 4. Parquet ---------------------------------------------------------------
        with cron.etapa("4. Armazenamento em Parquet (particionado por ano)"):
            armazenamento.gravar_parquet(limpo, cfg.dir_trusted)
            rel["tamanho_parquet_mb"] = round(armazenamento.tamanho_pasta_mb(cfg.dir_trusted), 2)
            rel["particoes_ano"] = sum(1 for p in cfg.dir_trusted.glob("ano_lancamento=*"))
        if a.ate == "parquet":
            return

        # 5. MongoDB ---------------------------------------------------------------
        with cron.etapa("5. Ingestão no MongoDB"):
            df_parquet = armazenamento.ler_parquet(spark, cfg.dir_trusted)
            rel["writer_mongodb"] = a.writer
            rel.update(ingestao.ingerir(df_parquet, cfg, a.writer))
            if rel["filmes_no_mongodb"] != rel["filmes_limpos"]:
                log.warning("Contagem no MongoDB difere do Parquet!")
    finally:
        rel["tempo_por_etapa_s"] = cron.tempos
        salvar_relatorio(cfg, rel)
        spark.stop()


def salvar_relatorio(cfg: Config, rel: dict):
    cfg.dir_saidas.mkdir(parents=True, exist_ok=True)
    caminho = cfg.dir_saidas / f"relatorio_carga_{cfg.data_carga_str}.json"
    caminho.write_text(json.dumps(rel, indent=2, ensure_ascii=False), encoding="utf-8")

    print("\n" + "=" * 62)
    print(" RELATÓRIO DA CARGA ".center(62, "="))
    print("=" * 62)
    for k, v in rel.items():
        if isinstance(v, dict):
            print(f"{k}:")
            for k2, v2 in v.items():
                print(f"    {k2:<48} {v2}")
        else:
            print(f"{k:<52} {v}")
    print("=" * 62)
    print(f"Relatório salvo em {caminho}\n")


if __name__ == "__main__":
    main()
