CREATE TABLE casos(identidade VARCHAR, numero_item BIGINT, sequencial BIGINT, descricao VARCHAR, unidade VARCHAR, objeto VARCHAR, modalidade VARCHAR, uf VARCHAR, srp BOOLEAN, encerramento DATE, resultado DATE, origem VARCHAR, grupo BIGINT, nivel VARCHAR, faltam VARCHAR, cotacao_data DATE, cotacao_fonte VARCHAR, preco_hom DECIMAL(22,8), qtd DECIMAL(22,8), receita DECIMAL(22,2), teto_unit DECIMAL(22,8), teto_total DECIMAL(22,2), teto_custo DECIMAL(22,2), reserva DECIMAL(22,2), lucro_alvo DECIMAL(22,2), custo_produto DECIMAL(22,2), custo_conhecido DECIMAL(22,2), custo_total DECIMAL(22,2), lucro DECIMAL(22,2), margem_pct DECIMAL(18,4), cotacao_unit DECIMAL(22,8), frete DECIMAL(22,2), tributos DECIMAL(22,2), embalagem DECIMAL(22,2), outros DECIMAL(22,2), PRIMARY KEY(identidade, numero_item, sequencial));
INSERT INTO casos VALUES ('16695025000197-1-001036/2026',5,1,'MOUSE - TIPO SENSOR: OPTICO; BOTOES: SEM BOTOES; RESOLUCAO: CONFORME FABRICANTE; INTERFACE DE CONEXAO: USB;','1,00 UNIDADE','Compra de insumos de proteção individual, contenção ambiental e conservação automotiva, bem como a aquisição integrada de suprimentos de tecnologia da informação e infraestrutura elétrica','Pregão - Eletrônico','MG',FALSE,'2026-10-30','2026-11-27','ZIP 02/12',NULL,'teto','cotação de produto, frete, tributos, embalagem e outros',NULL,NULL,48.00000000,50.00000000,2400.00,36.00000000,1800.00,2040.00,240.00,360.00,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL);

CREATE TABLE configuracao(referencia DATE);
INSERT INTO configuracao VALUES ('2026-12-03');

CREATE TABLE fontes(arquivo VARCHAR, sha256 VARCHAR);

CREATE TABLE resumo(n BIGINT, compras BIGINT, itens BIGINT, inicio DATE, fim DATE, estimados BIGINT, parciais BIGINT, tetos BIGINT, complemento BIGINT);
INSERT INTO resumo VALUES (1,1,1,'2026-10-30','2026-10-30',0,0,1,0);
