import datetime as dt


def test_duplicado_mantem_registro_com_mais_votos(etapas, filmes):
    assert etapas["limpo"].filter("id = 27205").count() == 1
    assert filmes[27205]["votos"] == 34495


def test_quantidade_final(etapas):
    assert etapas["limpo"].count() == 39


def test_zeros_viram_nulo(filmes):
    f = filmes[1149947]
    assert f["orcamento"] is None and f["receita"] is None and f["duracao_min"] is None
    assert f["data_lancamento"] is None and f["ano_lancamento"] is None


def test_lucro_roi_e_data(filmes):
    f = filmes[27205]
    assert f["lucro"] == 825532764 - 160000000
    assert f["roi"] == 5.16
    assert f["data_lancamento"] == dt.date(2010, 7, 15)
    assert (f["ano_lancamento"], f["mes_lancamento"]) == (2010, 7)


def test_lucro_nao_calculado_sem_receita(filmes):
    roma = filmes[426426]  # receita 0 no CSV
    assert roma["receita"] is None and roma["lucro"] is None and roma["roi"] is None


def test_listas_viram_arrays_sem_espacos(filmes):
    assert filmes[27205]["generos"] == ["Action", "Science Fiction", "Adventure"]
    assert filmes[900005]["generos"] == ["Documentary"]   # "Documentary, " -> sem item vazio
    assert filmes[1149947]["produtoras"] == []


def test_nota_confiavel(filmes):
    assert filmes[27205]["nota_confiavel"] is True
    assert filmes[900005]["nota_confiavel"] is False      # 8 votos


def test_texto_e_idioma_normalizados(filmes):
    assert filmes[900005]["titulo"] == "Documentário Muito Longo"
    assert filmes[900005]["idioma_original"] == "pt"


def test_alertas_de_qualidade(filmes):
    assert filmes[900003]["alertas_qualidade"] == ["status_desconhecido"]
    assert filmes[900003]["status"] is None
    assert filmes[900004]["alertas_qualidade"] == ["nota_fora_da_faixa"]
    assert filmes[900004]["nota_media"] is None
    assert set(filmes[900005]["alertas_qualidade"]) == {"imdb_id_invalido", "duracao_acima_de_600_min"}
    assert filmes[900005]["imdb_id"] is None
    assert filmes[27205]["alertas_qualidade"] == []


def test_data_carga(filmes):
    assert filmes[27205]["data_carga"] == dt.date(2026, 11, 17)
