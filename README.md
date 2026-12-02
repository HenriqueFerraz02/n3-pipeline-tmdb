# Pipeline de Big Data: TMDB Movies → MongoDB

**Avaliação N3 — Desenvolvimento com Linguagens Disruptivas I**
Centro Universitário UNICESUSC · Análise e Desenvolvimento de Sistemas · Florianópolis, 2026

**Integrantes:** Henrique Hoepers Ferraz · Lucas de Azevedo Corso · Luis Gustavo Angelo · Richard Pompeo

Implementação do pipeline de ingestão especificado na Avaliação N2: o *Full TMDB Movies Dataset* (Kaggle, ~1 milhão de filmes) é capturado em CSV, validado e limpo com **Apache Spark (PySpark)**, gravado em **Parquet** particionado por ano e carregado no **MongoDB** pelo **MongoDB Spark Connector**, no modelo de agregados definido na N2.

---

## 1. Fluxo

```mermaid
flowchart LR
    K[Kaggle API<br/>TMDB_movie_dataset_v11.csv] -->|1. Captura| R[(data/raw<br/>CSV bruto + data da carga)]
    R -->|2. Leitura com schema explícito| V{Validação}
    V -->|fora do schema / sem título| X[(data/rejeitados<br/>JSON)]
    V -->|3. Limpeza e transformação| T[(data/trusted/filmes<br/>Parquet por ano_lancamento)]
    T -->|4. Spark Connector| M[(MongoDB<br/>coleção filmes)]
    M -->|$unwind + $group + $out| S[(resumo_genero_ano)]
    M --> A[analises.py<br/>tabelas + gráficos]
```

| Etapa | O que faz | Código |
|---|---|---|
| 1. Captura | `kaggle datasets download` e cópia sem alterações para `data/raw/TMDB_movie_dataset_v11_AAAA-MM-DD.csv` | `src/tmdb_pipeline/captura.py` |
| 2. Leitura e validação | Spark lê o CSV com **schema explícito** (tipos da N2); linhas que não respeitam o schema e filmes sem título vão para `data/rejeitados/` | `validacao.py` |
| 3. Limpeza e transformação | duplicados por id, 0 → nulo, datas, arrays, lucro, ROI, nota confiável, alertas de qualidade | `transformacao.py` |
| 4. Parquet | grava `data/trusted/filmes/` particionado por `ano_lancamento` | `armazenamento.py` |
| 5. MongoDB | monta o documento do agregado Filme, grava a coleção `filmes`, cria índices e a coleção `resumo_genero_ano` | `ingestao.py` |
| Saídas | relatório da carga + análises da seção 6 da N2 | `pipeline.py`, `analises.py` |

## 2. Estrutura do repositório

```
├── pipeline.py                  # executa o pipeline (CLI)
├── analises.py                  # consultas no MongoDB + gráficos (demonstração das saídas)
├── src/tmdb_pipeline/           # uma etapa por módulo
├── consultas/consultas_mongosh.js  # consultas prontas para o mongosh
├── data/amostra/tmdb_amostra.csv   # 43 linhas para teste rápido (inclui linhas "sujas" de propósito)
├── tests/                       # testes automatizados (pytest)
├── Dockerfile · docker-compose.yml
└── requirements.txt · .env.example
```

## 3. Como executar

### Opção A — Docker (recomendado; funciona igual no Windows, macOS e Linux)

Pré-requisito: [Docker Desktop](https://www.docker.com/products/docker-desktop/) instalado e aberto.

```bash
git clone <url-do-repositorio>
cd n3-pipeline-tmdb

# 1. arquivo de configuração (no Windows/PowerShell: copy .env.example .env)
cp .env.example .env

# 2. sobe o MongoDB e o mongo-express (interface web em http://localhost:8081)
docker compose up -d mongo mongo-express

# 3. constrói a imagem do pipeline (só na primeira vez; baixa Java, Spark e o conector)
docker compose build pipeline

# 4. roda o pipeline com a amostra do repositório (~30 s)
docker compose run --rm pipeline python pipeline.py --fonte amostra

# 5. mostra as saídas: tabelas no terminal + CSVs e gráficos em ./saidas
docker compose run --rm pipeline python analises.py
```

**Com o dataset completo do Kaggle:**

1. Em kaggle.com → *Settings* → *API* → *Create New Token*, pegue usuário e chave e coloque em `KAGGLE_USERNAME` e `KAGGLE_KEY` no `.env`.
2. Em Docker Desktop → *Settings* → *Resources*, deixe pelo menos **6 GB de memória**.
3. Rode:

```bash
docker compose run --rm pipeline python pipeline.py --fonte kaggle
docker compose run --rm pipeline python analises.py
```

Se o computador for mais fraco, processe só uma parte com `--limite 200000`. Se preferir baixar o CSV pelo navegador, coloque o arquivo na pasta `data/` e rode `--fonte arquivo --arquivo data/TMDB_movie_dataset_v11.csv`.

### Opção B — Local (Linux, macOS ou WSL)

Pré-requisitos: **Python 3.10 ou 3.11**, **Java 17** e um MongoDB rodando (pode ser só o do compose: `docker compose up -d mongo`).

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env
python pipeline.py --fonte amostra
python analises.py
```

> No Windows nativo (sem WSL) o Spark precisa do `winutils.exe` para gravar Parquet. Use a Opção A ou o WSL.

### Parâmetros do `pipeline.py`

| Parâmetro | Valores | Padrão | Para quê |
|---|---|---|---|
| `--fonte` | `amostra`, `kaggle`, `arquivo` | `amostra` | origem do CSV |
| `--arquivo` | caminho | — | CSV local quando `--fonte arquivo` |
| `--limite` | número | todas | processa só as N primeiras linhas |
| `--ate` | `captura`, `parquet`, `mongodb` | `mongodb` | última etapa a executar |
| `--writer` | `spark`, `pymongo` | `spark` | `pymongo` é uma alternativa caso o conector não possa ser baixado |
| `--data-carga` | `AAAA-MM-DD` | hoje | data registrada na carga |

## 4. Regras implementadas

Seguem a seção 5 da N2 e a planilha `N2_TMDB_mapeamento.xlsx`.

| Regra | Implementação |
|---|---|
| Schema explícito | `TIPOS_CSV` em `validacao.py`; montado na ordem do cabeçalho do arquivo |
| Linhas fora do schema | modo `PERMISSIVE` + `columnNameOfCorruptRecord` → `data/rejeitados/` com motivo `schema` |
| Filmes sem id ou título | descartados → `data/rejeitados/` com motivo `sem_id` / `sem_titulo` |
| Duplicados pelo id | `row_number()` por id, mantém o registro com mais votos |
| `budget`, `revenue`, `runtime` = 0 | viram nulo ("não informado") |
| `release_date` | vira data + `ano` e `mes` |
| Campos de lista | `split` + `trim` → arrays sem itens vazios |
| `lucro` e `roi` | só quando orçamento e receita existem; ROI com 2 casas |
| `nota_confiavel` | `true` quando `vote_count >= 10` |
| Domínio (planilha) | status fora da lista, nota fora de 0–10, `imdb_id` fora do padrão `tt+dígitos`, duração > 600 min, votos/popularidade negativos → campo `alertas_qualidade` (o valor inválido vira nulo; duração > 600 é mantida para revisão) |
| Texto | espaços extras removidos, vazio vira nulo, idioma em minúsculas |
| Parquet | particionado por `ano_lancamento` |
| MongoDB | coleção `filmes` (um documento por filme, `_id` = id do TMDB) e `resumo_genero_ano` via `$unwind` + `$group` + `$out` |
| Índices | `generos`, `lancamento.ano`, `avaliacao.popularidade`, `idioma_original` |

## 5. Saídas esperadas

### 5.1 Relatório da carga (terminal + `saidas/relatorio_carga_AAAA-MM-DD.json`)

Execução com a amostra:

```
==============================================================
===================== RELATÓRIO DA CARGA =====================
==============================================================
data_carga                                           2026-11-17
fonte                                                amostra
arquivo_raw                                          data/raw/TMDB_movie_dataset_v11_2026-11-17.csv
linhas_lidas                                         43
rejeitadas_schema                                    2
rejeitadas_sem_id_ou_titulo                          1
duplicados_removidos                                 1
filmes_limpos                                        39
filmes_com_alerta_qualidade                          3
particoes_ano                                        24
writer_mongodb                                       spark
filmes_no_mongodb                                    39
documentos_resumo_genero_ano                         86
indices                                              ['_id_', 'generos', 'lancamento_ano', 'popularidade', 'idioma_original']
```

A amostra tem linhas com problemas de propósito, para mostrar cada regra funcionando:

| Linha da amostra | Problema | Resultado |
|---|---|---|
| `id = abc` | id não numérico | rejeitada (schema) |
| `release_date = 15/07/2010` | data fora do padrão | rejeitada (schema) |
| `id 900001` | título vazio | rejeitada (sem_titulo) |
| Inception repetido com 120 votos | duplicado | fica só o registro com 34.495 votos |
| Filme Independente X | data vazia, valores 0 | orçamento, receita, duração e data nulos |
| Status Estranho | status `Unknown` | status nulo + alerta `status_desconhecido` |
| Nota Fora da Faixa | nota 12,5 | nota nula + alerta `nota_fora_da_faixa` |
| Documentário Muito Longo | 900 min, imdb `1234567`, idioma `PT`, espaços extras | alertas + idioma `pt` + título limpo |
| Projeto Futuro | sinopse com vírgula, aspas e quebra de linha | lida corretamente (multiLine) |

### 5.2 Pastas geradas

```
data/raw/TMDB_movie_dataset_v11_2026-11-17.csv     # cópia fiel do arquivo baixado
data/rejeitados/data_carga=2026-11-17/part-*.json  # linhas descartadas + motivo
data/trusted/filmes/ano_lancamento=2010/part-*.snappy.parquet
saidas/relatorio_carga_2026-11-17.json
saidas/analises/*.csv  e  saidas/graficos/*.png    # gerados por analises.py
```

### 5.3 Documento na coleção `filmes`

```json
{
  "_id": 27205,
  "titulo": "Inception",
  "titulo_original": "Inception",
  "sinopse": "A thief who steals secrets from inside dreams is offered one last job...",
  "tagline": null,
  "adulto": false,
  "duracao_min": 148,
  "idioma_original": "en",
  "imdb_id": "tt1375666",
  "lancamento": { "status": "Released", "data": ISODate("2010-07-15"), "ano": 2010, "mes": 7 },
  "financeiro": { "orcamento": 160000000, "receita": 825532764, "lucro": 665532764, "roi": 5.16 },
  "avaliacao": { "nota_media": 8.364, "votos": 34495, "popularidade": 83.95, "nota_confiavel": true },
  "generos": ["Action", "Science Fiction", "Adventure"],
  "produtoras": ["Legendary Pictures", "Syncopy", "Warner Bros. Pictures"],
  "paises_producao": ["United Kingdom", "United States of America"],
  "idiomas_falados": ["English", "French", "Japanese", "Swahili"],
  "palavras_chave": ["rescue", "mission", "dream", "subconscious", "heist"],
  "midia": { "homepage": null, "poster": "/...", "fundo": "/..." },
  "alertas_qualidade": [],
  "data_carga": ISODate("2026-11-17")
}
```

### 5.4 Análises (`python analises.py`)

Respondem à seção 6 da N2 usando o Aggregation Framework:

| Análise | Saída |
|---|---|
| Visão geral da carga | tabela |
| Tendência de gêneros por década (usa `resumo_genero_ano`) | tabela + `01_tendencia_generos.png` |
| ROI e lucro médio por gênero | tabela + `02_roi_por_genero.png` |
| Produtoras mais lucrativas | tabela |
| Sazonalidade (receita por mês) | tabela + `03_sazonalidade.png` |
| Nota média por idioma (só notas confiáveis) | tabela + `04_nota_por_idioma.png` |
| Mercado por país e cinema brasileiro | tabelas |
| Prova de uso de índice | plano da consulta mostrando `IXSCAN` |

Também dá para mostrar os dados direto no banco: **mongo-express** em http://localhost:8081 ou as consultas de `consultas/consultas_mongosh.js`:

```bash
docker exec -i tmdb-mongo mongosh tmdb < consultas/consultas_mongosh.js
```

## 6. Testes

```bash
docker compose run --rm pipeline python -m pytest -q
# ou, local: python -m pytest -q
```

São 18 testes. Eles cobrem a leitura com schema, as rejeições, cada regra de limpeza, o formato do documento, os índices, a coleção `resumo_genero_ano` (com MongoDB simulado pelo `mongomock`) e as análises.

## 7. Problemas comuns

| Sintoma | Solução |
|---|---|
| `Falha no download do Kaggle` | confira `KAGGLE_USERNAME`/`KAGGLE_KEY` no `.env` ou use `--fonte arquivo` |
| `OutOfMemoryError` / Java heap | aumente `SPARK_DRIVER_MEMORY` no `.env` e a memória do Docker, ou use `--limite` |
| Erro ao baixar `mongo-spark-connector` | rode com `--writer pymongo` (mesmo resultado, gravação via PyMongo) |
| `ServerSelectionTimeoutError` | o MongoDB não está de pé: `docker compose up -d mongo` |
| Porta 27017 ocupada | já existe um MongoDB local; pare-o ou mude a porta no `docker-compose.yml` |

---

Fonte dos dados: [Full TMDB Movies Dataset (Kaggle, asaniczka)](https://www.kaggle.com/datasets/asaniczka/tmdb-movies-dataset-2023-930k-movies). A amostra em `data/amostra` tem valores aproximados e sinopses escritas pelo grupo, só para testes.
