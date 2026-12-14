# Sillo | Inteligência para compras públicas

O Sillo ajuda pequenos fornecedores a decidir quais licitações vale a pena analisar antes de cotar. Ele reúne dados do Portal Nacional de Contratações Públicas (PNCP), explica de onde vêm as referências e separa o que é observado, simulado ou ainda não confirmado.

**Entrega P2 · Projeto Integrador II.** Aplicação de apoio à decisão humana. Não envia propostas, não confirma abertura ao vivo e não garante custo, margem ou viabilidade.

## Um caso para ver em dois minutos

Na Vitrine, compare dois itens de TI:

1. **Mouse com referências CATMAT:** compare a referência de preço com o teto calculado pelo cenário. O teto indica quanto seria possível pagar *sob as premissas informadas*, não quanto um fornecedor realmente cobra.
2. **Notebook com orçamento sigiloso:** sem referência suficiente, o painel não trata o preço como zero nem calcula um teto. A próxima ação é revisar o edital e buscar evidências antes de cotar.

Comece pela [demonstração local](#rodar-a-demonstração), veja o [roteiro dos três casos](app/DEMO-P2.md) ou abra os [slides da demonstração](docs/Sillo_P2_Apresentacao_Atualizada.pdf).

## Rodar a demonstração

Com Python 3.12 ou 3.13, execute na raiz do repositório. Se for baixar o código por Git, `git clone --depth 1 https://github.com/luis7gustavo/motor_decisao.git` evita baixar o histórico antigo.

```text
python -m pip install -r app/requirements.txt
python app/preparar_amostra.py --saida dados-demo
python app/painel.py --db dados-demo/atender_real.duckdb --evidencias demo/fichas-ti.json
```

Abra [a Vitrine local](http://127.0.0.1:8781/vitrine). A amostra pública gera os bancos no seu computador: **3 contratações na triagem, 70 itens no Atender Real, 79 itens na busca, 10 fichas de evidências e 1 resultado histórico**. As telas funcionam sem internet depois da instalação; links para os PDFs e o PNCP precisam de conexão. A amostra não contém o catálogo comercial, o acervo integral nem os vetores do piloto. Para a base maior e o catálogo autorizado, siga o [guia de reprodução](app/README.md).

## Testar o laboratório na amostra pública

A amostra contém exemplos das quatro famílias de TI, mas é pequena demais para reproduzir o benchmark de 1.800 itens. O preparo inicial baixa o modelo multilíngue público. Não envia as consultas ou os itens a um serviço externo.

```text
python -m pip install -r app/requirements-ml.txt
python app/busca_ml.py --acervo dados-demo/acervo_busca.sqlite --por-familia 25 --saida dados-demo/busca_ml.local.npz
python app/painel.py --db dados-demo/atender_real.duckdb --evidencias demo/fichas-ti.json --busca-ml dados-demo/busca_ml.local.npz
```

Abra [o laboratório local](http://127.0.0.1:8781/acervo/lab). Encerre primeiro outra instância do painel que use a mesma porta.

## O que está nesta entrega

| Parte | O que faz |
|---|---|
| **Vitrine** | Mostra três casos: mouse com comparáveis, notebook com orçamento sigiloso e mouse com homologação. |
| **Atender Real** | Organiza a triagem, mostra a qualidade da evidência, as referências de preço e a próxima ação. Os cálculos já vêm preenchidos. |
| **Simulador Histórico** | Usa quantidade e valor homologados para simular receita e tetos. Não determina o custo do vencedor nem comprova pagamento. |
| **Piloto de compra** | Compara preços de catálogo com o teto, caso a equipe carregue um catálogo autorizado. Catálogo não é cotação válida. |
| **Explorar acervo** | Busca por item, fonte, órgão ou publicação. Permite abrir a descrição, a origem e, quando há vínculo exato, a ficha de evidências. |
| **Fichas de evidências** | Extraem campos conferidos em PDFs oficiais, com trecho, página, fonte e indicação do que não foi confirmado. Não são verificação de vigência. |
| **Laboratório de ML** | Compara busca textual com a busca híbrida em notebooks, monitores, mouses e teclados. É opcional e ainda depende de revisão humana de relevância. |
| **Coleta incremental** | Prova de conceito separada que lê metadados de atualizações do PNCP. Ainda não atualiza o painel automaticamente. |

O acervo do ambiente da equipe é maior que a amostra pública: a base do Atender Real cobre 44.597 contratações; o histórico reúne 20.436 sequências por contratação e item; e o índice multifonte tem 3.678.263 registros de itens com descrição. A base normalizada soma 9.615.415 registros de diferentes tipos, **não** 9.615.415 licitações. Valores de fontes externas não alimentam as simulações financeiras.

## Documentação da apresentação

- [Diagrama de funcionamento](docs/ARQUITETURA.md)
- [Roteiro da demonstração](app/DEMO-P2.md) e [escopo da entrega](docs/ENTREGA-P2.md)
- **Slides atualizados para a banca:** [PDF](docs/Sillo_P2_Apresentacao_Atualizada.pdf) e [PowerPoint editável](docs/Sillo_P2_Apresentacao_Atualizada.pptx), com dados verificados, três casos, roteiro e acesso à demonstração.
- [Versão acadêmica anterior: triagem e classificação (PDF)](docs/Sillo_Apresentacao_P2.pdf) e [PowerPoint](docs/Sillo_Apresentacao_P2.pptx). O painel e o classificador acadêmico são frentes complementares; as métricas não são intercambiáveis.
- [Metodologia do Histórico](app/LEIA-HISTORICO.md) · [Acervo e evidências](app/LEIA-ACERVO.md) · [Laboratório de ML](app/LEIA-BUSCA-ML.md) · [Resultado do piloto de ML](app/RESULTADO-PILOTO-ML.md)
- [Normalização multifonte](app/dados_multifonte/LEIA-ME.md) · [Coleta incremental do PNCP](app/coleta_pncp/LEIA-PNCP-INCREMENTAL.md)

O projeto anterior de compra para revenda não integra a versão atual do Sillo. O código da entrega não inclui credenciais, bancos completos, catálogo comercial, PDFs integrais de editais ou arquivos locais da equipe.
