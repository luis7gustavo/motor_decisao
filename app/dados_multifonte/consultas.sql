-- Execute conectado a sillo_multifonte.duckdb em modo somente leitura.
SELECT * FROM qualidade_por_fonte ORDER BY conjunto, fonte, tipo;

-- Busca de itens pelas duas origens. Troque o texto conforme necessário.
SELECT conjunto, fonte, chave_licitacao, controle_pncp, descricao, unidade, url_origem
FROM itens_com_descricao
WHERE contains(lower(descricao), 'mouse usb')
LIMIT 30;

-- Pesquisa de licitações, sem presumir prazo vigente.
SELECT conjunto, fonte, controle_pncp, titulo, orgao, dia_publicacao, dia_encerramento, url_origem
FROM licitacoes_unificadas
WHERE contains(lower(coalesce(titulo, descricao)), 'equipamento de inform')
LIMIT 30;

-- Ligações explícitas, nunca inferidas por aproximação textual.
SELECT * FROM vinculos_pncp LIMIT 100;
