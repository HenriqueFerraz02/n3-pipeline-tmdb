// Consultas para demonstrar no mongosh / MongoDB Compass / mongo-express.
// Rodar:  docker exec -i tmdb-mongo mongosh tmdb < consultas/consultas_mongosh.js
//   ou copiar e colar no mongosh:  use tmdb

// 1) Quantidade de documentos nas duas coleções
print("filmes:", db.filmes.countDocuments());
print("resumo_genero_ano:", db.resumo_genero_ano.countDocuments());

// 2) Um documento do agregado Filme (arrays e subdocumentos embutidos)
printjson(db.filmes.findOne({ _id: 27205 }));

// 3) Índices criados pelo pipeline
printjson(db.filmes.getIndexes().map(i => i.name));

// 4) Top 10 filmes de Ficção Científica mais populares (usa os índices generos/popularidade)
db.filmes.find({ generos: "Science Fiction" }, { titulo: 1, "lancamento.ano": 1, "avaliacao.popularidade": 1 })
  .sort({ "avaliacao.popularidade": -1 }).limit(10).forEach(printjson);

// 5) Prova de uso de índice: deve aparecer IXSCAN
printjson(db.filmes.find({ generos: "Drama" }).explain().queryPlanner.winningPlan);

// 6) Gêneros com maior ROI médio (orçamento >= US$ 1 mi, ao menos 30 filmes)
db.filmes.aggregate([
  { $match: { "financeiro.orcamento": { $gte: 1000000 }, "financeiro.receita": { $ne: null } } },
  { $unwind: "$generos" },
  { $group: { _id: "$generos", filmes: { $sum: 1 }, roi_medio: { $avg: "$financeiro.roi" } } },
  { $match: { filmes: { $gte: 30 } } },
  { $sort: { roi_medio: -1 } },
  { $limit: 10 }
]).forEach(printjson);

// 7) Sazonalidade: receita média por mês de lançamento
db.filmes.aggregate([
  { $match: { "lancamento.mes": { $ne: null }, "financeiro.receita": { $ne: null } } },
  { $group: { _id: "$lancamento.mes", filmes: { $sum: 1 }, receita_media: { $avg: "$financeiro.receita" } } },
  { $sort: { _id: 1 } }
]).forEach(printjson);

// 8) Cinema brasileiro mais popular
db.filmes.find({ paises_producao: "Brazil", "avaliacao.nota_confiavel": true },
               { titulo: 1, titulo_original: 1, "lancamento.ano": 1, "avaliacao.nota_media": 1 })
  .sort({ "avaliacao.popularidade": -1 }).limit(10).forEach(printjson);

// 9) Coleção pré-agregada: evolução de Drama na década de 2010
db.resumo_genero_ano.find({ "_id.genero": "Drama", "_id.ano": { $gte: 2010, $lt: 2020 } })
  .sort({ "_id.ano": 1 }).forEach(printjson);

// 10) Registros com alerta de qualidade
db.filmes.aggregate([
  { $unwind: "$alertas_qualidade" },
  { $group: { _id: "$alertas_qualidade", qtd: { $sum: 1 } } },
  { $sort: { qtd: -1 } }
]).forEach(printjson);
