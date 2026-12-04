# Sillo | Base normalizada de licitações

A base reúne o índice de fontes abertas do sandbox e o recorte PNCP usado no P2, sem alterar os arquivos originais nem o painel. O resultado é um DuckDB independente. Os arquivos brutos e os bancos permanecem locais, fora do GitHub.

## Arquivos

- `base-nova/sillo_multifonte.duckdb`: leia em modo somente leitura.
- `base-nova/auditoria.json`: contagens reconciliadas e identificação das entradas.
- `base-nova/qualidade_por_fonte.csv`: cobertura por fonte, tipo, descrição e chave de compra, além de datas e valores não convertidos.
- `consultas.sql`: exemplos de consulta conjunta e de conferência.
- `normalizar.py`: rotina reproduzível em Python 3.12+ com DuckDB 1.4.3 e a extensão oficial SQLite (`INSTALL sqlite;` uma vez, se não estiver instalada).

## Qual tabela usar

| Objeto | Uso |
|---|---|
| `registros` | Uma linha por registro de entrada. Preserva fonte, tipo original, arquivo/hash/linha/URL quando informados e valores brutos. |
| `registros_integrados` | As mesmas linhas com chave comum de licitação quando possível e o tipo de vínculo. Itens de fontes com a mesma descrição continuam registros diferentes. |
| `licitacoes_unificadas` | Uma versão por chave conhecida, priorizando PNCP. As outras versões continuam em `registros`. Licitações sem chave não foram presumidas duplicatas. |
| `itens_com_descricao` | Itens com texto não vazio para busca, triagem e NLP. Descrição presente não implica qualidade, categoria ou equivalência. |
| `resultados_pncp` | Resultados oficiais do recorte PNCP, separados de lances, contratos, atas e referências externas. |
| `vinculos_pncp` | Somente controles explícitos confirmados no recorte do PNCP. Nenhuma associação por nome, preço, texto ou semelhança. |

## Regras

A chave nativa usa fonte + identificador para não juntar códigos locais de portais distintos. Só usamos controle PNCP explícito, pelo identificador da fonte ou por URL do PNCP, confirmado no recorte e sem conflito. A chave de uma licitação não estabelece equivalência dos itens. `sem_vinculo` não significa que a licitação jamais apareceu no PNCP, apenas que o cruzamento não foi confirmado.

Datas são convertidas para o dia civil quando o formato é reconhecível, sem mudar o fuso do valor bruto. A coluna `dia_publicacao` em resultados do PNCP carrega o dia informado do resultado quando vem do campo `data_resultado`. O índice externo contém campos heterogêneos. Casas decimais são padronizadas e valores originais são mantidos. Branco e formato inválido ficam nulos. Zero externo é só um valor informado, sem validação de preço. As medidas externas não devem alimentar o simulador financeiro sem validação da unidade, semântica do campo e proveniência. PNCP publicado também não prova custo executado ou vigência hoje.

## Reexecutar

```text
python normalizar.py --indice "C:/caminho/open_sources/index.sqlite" --zip "C:/caminho/radar_licita_para_luis_02-12.zip" --saida ./base-nova
```

A saída precisa ser nova. O ZIP tem caminho interno definido pelo pacote do P2. O processo não grava nem transmite os dados de origem. Um banco com `.incompleto.duckdb` não é entrega final.
