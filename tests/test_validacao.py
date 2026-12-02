from conftest import AMOSTRA
from tmdb_pipeline import validacao


def test_schema_segue_ordem_do_cabecalho():
    cab = validacao.ler_cabecalho(AMOSTRA)
    schema = validacao.montar_schema(cab)
    assert [f.name for f in schema.fields][:-1] == cab
    assert schema["id"].dataType.simpleString() == "int"
    assert schema["release_date"].dataType.simpleString() == "date"


def test_le_todas_as_linhas_inclusive_multilinha(etapas):
    assert etapas["bruto"].count() == 43


def test_linhas_fora_do_schema_sao_rejeitadas(etapas):
    linhas = [r["linha_original"] for r in etapas["inv_schema"].collect()]
    assert len(linhas) == 2
    assert any(l.startswith("abc,") for l in linhas)          # id não numérico
    assert any("15/07/2010" in l for l in linhas)              # data fora do padrão


def test_filme_sem_titulo_e_rejeitado(etapas):
    motivos = [r["motivo"] for r in etapas["inv_ident"].collect()]
    assert motivos == ["sem_titulo"]
