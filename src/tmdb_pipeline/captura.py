"""Etapa 1 — Captura.

Baixa o TMDB_movie_dataset_v11.csv pela API do Kaggle (ou usa um arquivo local /
a amostra do repositório) e guarda uma cópia SEM ALTERAÇÕES na camada raw,
com a data da carga no nome do arquivo.
"""
import logging
import shutil
import subprocess
import tempfile
from pathlib import Path

from .config import KAGGLE_DATASET, NOME_ARQUIVO_CSV, Config

log = logging.getLogger(__name__)


def _destino_raw(cfg: Config) -> Path:
    cfg.dir_raw.mkdir(parents=True, exist_ok=True)
    nome = NOME_ARQUIVO_CSV.replace(".csv", f"_{cfg.data_carga_str}.csv")
    return cfg.dir_raw / nome


def baixar_do_kaggle(cfg: Config) -> Path:
    """Usa o CLI do Kaggle: kaggle datasets download -d <dataset> --unzip.

    Requer credenciais (KAGGLE_USERNAME/KAGGLE_KEY no .env ou ~/.kaggle/kaggle.json).
    """
    destino = _destino_raw(cfg)
    if destino.exists():
        log.info("Arquivo da carga de hoje já existe em %s — reaproveitando", destino)
        return destino

    with tempfile.TemporaryDirectory() as tmp:
        cmd = ["kaggle", "datasets", "download", "-d", KAGGLE_DATASET, "-p", tmp, "--unzip"]
        log.info("Executando: %s", " ".join(cmd))
        try:
            subprocess.run(cmd, check=True)
        except FileNotFoundError as e:
            raise RuntimeError("CLI 'kaggle' não encontrado. Rode: pip install kaggle") from e
        except subprocess.CalledProcessError as e:
            raise RuntimeError(
                "Falha no download do Kaggle. Confira KAGGLE_USERNAME e KAGGLE_KEY no .env "
                "ou baixe o CSV manualmente e use --fonte arquivo --arquivo <caminho>."
            ) from e

        csvs = list(Path(tmp).rglob("*.csv"))
        if not csvs:
            raise RuntimeError("Nenhum CSV encontrado no pacote baixado do Kaggle")
        shutil.move(str(csvs[0]), destino)

    log.info("CSV bruto salvo em %s (%.1f MB)", destino, destino.stat().st_size / 1e6)
    return destino


def copiar_arquivo_local(cfg: Config, origem: Path) -> Path:
    origem = Path(origem)
    if not origem.exists():
        raise FileNotFoundError(origem)
    destino = _destino_raw(cfg)
    if origem.resolve() != destino.resolve():
        shutil.copyfile(origem, destino)
    log.info("CSV bruto copiado para %s", destino)
    return destino


def capturar(cfg: Config, fonte: str, arquivo: str | None = None) -> Path:
    if fonte == "kaggle":
        return baixar_do_kaggle(cfg)
    if fonte == "arquivo":
        if not arquivo:
            raise ValueError("--fonte arquivo exige --arquivo <caminho do CSV>")
        return copiar_arquivo_local(cfg, Path(arquivo))
    if fonte == "amostra":
        return copiar_arquivo_local(cfg, cfg.dir_amostra / "tmdb_amostra.csv")
    raise ValueError(f"Fonte desconhecida: {fonte}")
