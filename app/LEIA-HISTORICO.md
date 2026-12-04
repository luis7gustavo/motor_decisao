# Simulador Histórico do Sillo

Siga as instruções do [README do protótipo](README.md) e acesse a rota /historico. O painel roda apenas no seu computador; feche o terminal para encerrar.

A tela diferencia teto, custo parcial e custo estimado; não tem campos para preencher. A fonte adicional usa as três exportações PNCP de novembro, conciliadas por compra + item com verificação adicional do ID do item. Apresenta materiais somente. Não soma alternativas nem inventa totais de lote. A pasta e as bases originais não são modificadas.

O CSV está no próprio simulador. Arquivos de origem e hashes estão em **Método e fontes**. A margem de 15% e a reserva de 10% são premissas, não observações de mercado.

## Para manter o histórico

O pré-cálculo recebe --fontes (parquets compras, itens, resultados do Atender Real), --data-base, --extra (opcional, diretório com compra_2026_11.csv.zip, compra_item_2026_11.csv.zip e item_resultado_2026_11.csv.zip) e --saida (use caminho novo; não sobrescreve banco). O painel lê historico.duckdb e atender_real.duckdb ao lado de painel.py.

A opção --cotacoes é uma integração de dados para quem mantém a base, não um formulário do painel. CSV UTF-8 com ponto e vírgula. Valores monetários em R$, decimais com ponto e sem separador de milhar. Colunas: identidade;numero_item;sequencial;data;validade;quantidade;preco_unit;frete;tributos;embalagem;outros;equivalencia_verificada;fonte. Fonte deve apontar à cotação original. Valide moeda, a exata equivalência com o edital e a quantidade, entrega, condições, validade, apuração dos tributos e ausência de dupla contagem antes de carregar. Use zero só para custo comprovadamente inexistente; deixe em branco quando desconhecido. Sem quantidade igual, cotação com data anterior e válida no encerramento e equivalência conferida (sim), a linha fica fora. Se despesas faltam, o painel não calcula margem. Não inclua dados pessoais desnecessários.

Execute testar_historico.py para regras, testar_integracao_historico.py para base e HTTP e testar.py para regressão do Atender Real inicial.
