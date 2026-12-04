# Demonstração do Sillo · P2

Inicie o painel conforme o [README do protótipo](README.md). O painel usa arquivos locais e funciona offline.

1. Compare o mouse com 31 referências CATMAT. A estimativa e o teto são distintos.
2. Abra o notebook sigiloso. Mostre que o preço não vira zero e que não há teto de compra.
3. Abra o mouse histórico. O preço homologado simula receita, não custo do vencedor.
4. Se sobrar tempo, mostre o filtro TI em 1 a 7 dias e o piloto de compra.

Os filtros por categoria são heurísticos, usam texto de itens de material e não classificam equivalência. As categorias podem se sobrepor. Os dias são contados a partir de 03/12/2026, data-base do ZIP, não do relógio de hoje. O CSV da triagem continua exportando a fila completa; o CSV histórico continua separado.

O piloto compara três itens da família mouse USB com preço de tabela local da Coletek de 01/06/2026. É uma referência de catálogo, não cotação, e não comprova estoque, quantidade disponível, entrega, impostos ou equivalência com o edital. Não alimenta o Simulador Histórico. O banco guarda o hash do arquivo de origem do piloto.

As instruções para preparar as bases estão no [README do protótipo](README.md).
