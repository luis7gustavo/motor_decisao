# Sillo | Explorar acervo

No painel, clique em **Explorar acervo**. Se o índice ainda não estiver disponível, gere-o pelos passos abaixo. A aba funciona localmente e usa um índice próprio; as bases do Atender Real e do Simulador Histórico não mudaram.

- Digite termos como `mouse USB`, `papel A4` ou `notebook 16 GB`. Todos os termos precisam aparecer no mesmo item. A busca não distingue acentos; algumas unidades, como `16GB` e `16 GB`, são padronizadas.
- Você pode combinar fonte, órgão informado e intervalo de publicação, mesmo sem digitar um termo. Quando houver filtro de período, itens sem data não aparecem. A data preferida é a publicação da contratação na mesma fonte, quando disponível.
- Cada resultado abre uma ficha com a descrição completa, unidade, fonte, identificadores e link público quando existir. Um link da origem pode levar ao portal ou arquivo em vez do edital.
- Os resultados são itens do acervo, não uma lista de licitações abertas. A busca não calcula preço, margem nem equivalência.

## Reproduzir o índice

Com DuckDB 1.4.3 e um Python cujo SQLite tenha FTS5, use o DuckDB normalizado da equipe ou siga o [guia de normalização](dados_multifonte/LEIA-ME.md). Em seguida, execute a partir de `app/`:

```text
python preparar_acervo.py --base /caminho/sillo_multifonte.duckdb --saida ./acervo_busca.sqlite
python painel.py --port 8781
```

Para preparar o ambiente e as bases das demais telas, consulte o [guia do painel](README.md). A saída do índice tem de ser nova. É possível passar `--acervo` ao painel para indicar outro índice preparado. Abra `http://127.0.0.1:8781/acervo`. O índice e as bases não devem ser versionados. O painel não usa extensões de navegador nem serviços externos para buscar.

## Evidências do edital (piloto local)

Passe o lote curado explicitamente, sem versionar o JSON nem os PDFs:

```text
python painel.py --port 8781 --evidencias fichas_ti.local.json
python validar_evidencias_reais.py --evidencias fichas_ti.local.json
```

Em **Explorar acervo**, procure pela descrição, cole um controle completo ou abra a lista de editais conferidos. O selo aparece somente quando o item do PNCP tem o controle exato de uma ficha importada. Não há associação por título, similaridade ou por outra fonte. O mesmo documento pode ser mostrado em itens diferentes da mesma contratação. A ficha separa resumo, trecho, página física do PDF e campos não confirmados. O navegador pode abrir ou baixar o PDF, conforme o leitor.

Os links apontam para arquivos oficiais, mas o painel não verifica novas versões, retificações ou vigência. O hash identifica o PDF conferido anteriormente; não é uma verificação em tempo real. Nenhum valor financeiro, prazo ou status do Atender Real é substituído. Sem lote a busca continua funcionando; se o arquivo fornecido for inválido, o painel informa o erro e não carrega o lote.
