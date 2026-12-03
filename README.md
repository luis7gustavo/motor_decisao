# Sillo

**Sillo ajuda revendedores a decidir o que vale a pena comprar para revender.** O sistema cruza preços de fornecedores com ofertas e históricos de mercado, estima a margem depois dos custos e mostra quais evidências sustentam a recomendação. O resultado é uma lista de produtos priorizada para análise humana, não uma ordem de compra.

## Que problema o Sillo resolve?

Um produto anunciado por R$ 200 pode parecer uma boa compra a R$ 120. Mas o anúncio pode ser de outra versão, incluir acessórios que o fornecedor não vende ou estar desatualizado. Além disso, o preço anunciado não é o que sobra depois das taxas e do frete. A ideia do Sillo é juntar essas informações antes de comprometer dinheiro com estoque.

A versão deste repositório é voltada à **compra para revenda**. Ela não executa compras automáticas nem inclui o fluxo de licitações do PNCP.

## Como o motor chega à recomendação

1. **Coleta as referências.** Importa catálogos de fornecedores e reúne ofertas, preços e sinais de mercado das fontes configuradas. Os registros originais e o estado de cada execução ficam disponíveis para consulta.
2. **Procura produtos comparáveis.** Padroniza textos e preços e compara o item do fornecedor com as referências. Quando o nome é parecido, mas o modelo ou a variante não bate, a confiança da comparação cai.
3. **Estima margem e demanda.** Usa preços de referências qualificadas para estimar o preço de revenda. Desconta o custo do fornecedor e os percentuais configurados para despesas, como taxas e frete. Sinais como diversidade de fontes, avaliações e vendas informadas ajudam a estimar demanda quando estão disponíveis. Esses sinais não são garantia de venda.
4. **Aplica critérios de risco e guarda a decisão.** A heurística combina margem, evidência, confiança da comparação e alertas de risco. Cada rodada guarda a recomendação e os dados usados para que o resultado possa ser revisado depois.

### O que significa cada resultado?

| Resultado | Como usar |
| --- | --- |
| `comprar_teste` | Candidato para avaliar um lote pequeno. Confirme o modelo exato, o estoque e o custo real antes de comprar. |
| `revisar` | Há potencial, mas uma informação precisa ser verificada. A fila de revisão permite registrar a decisão e o motivo. |
| `ignorar` | A oportunidade não atende aos critérios com os dados disponíveis. Pode voltar à análise quando surgirem novas evidências. |

**Exemplo ilustrativo:** se o preço de revenda estimado é R$ 200, o fornecedor cobra R$ 120 e as despesas estimadas somam R$ 30, sobram R$ 50 por unidade, uma margem estimada de 25%. Se os anúncios forem de um modelo diferente, essa conta não basta para recomendar a compra. Quando falta um preço de mercado comparável, o motor sinaliza o problema em vez de tratar o preço como zero.

## Como os dados são organizados

| Camada | O que guarda |
| --- | --- |
| **Bronze** | Dados próximos da fonte: catálogos, ofertas, preços e respostas originais quando disponíveis. |
| **Silver** | Registros normalizados, com nomes, preços e chaves de produto mais fáceis de comparar. |
| **Gold** | Oportunidades, estimativas, recomendações, fatores de risco e histórico das rodadas do motor. |
| **Controle e revisão** | Estado das execuções, verificações de qualidade e decisões humanas. Uma revisão não apaga a recomendação original. |

O núcleo usa **Python, FastAPI e PostgreSQL**. O Docker Compose organiza os serviços locais; o Prefect ajuda a agendar e acompanhar coletas; e o Alembic registra as migrações. A consulta pode ser feita pela API, pela fila de revisão ou por exportações para o Power BI.

## Primeira execução

Com Docker Desktop e PowerShell, abra a raiz do repositório. Configure o `.env` conforme o [guia de operação local](docs/uso_local_e_importacao.md) e suba os serviços:

```powershell
docker compose --profile control up -d --build
Invoke-RestMethod http://127.0.0.1:8010/health
```

- **Ver as fontes configuradas:** `docker compose exec -T api python sillo.py collect list --all`.
- **Consultar o resumo do motor:** `Invoke-RestMethod http://127.0.0.1:8010/decision-engine/summary`.
- **Abrir a fila de revisão:** `http://127.0.0.1:8010/review`. Em um banco novo, aplique as migrações conforme o guia.
- **Acompanhar o Prefect:** `http://127.0.0.1:4200`.

Com o banco vazio, primeiro importe um catálogo e carregue referências de mercado. O [guia de operação](docs/uso_local_e_importacao.md) mostra como preparar os dados e executar o motor. Algumas fontes exigem autenticação ou podem estar indisponíveis. Não versione `.env`, tokens, dumps nem dados sensíveis.

## Onde está cada parte

| Caminho | Responsabilidade |
| --- | --- |
| `pipelines/collection/` | Configuração e execução das rotinas de coleta. |
| `pipelines/decision_engine/` | Comparação de produtos, pontuação e recomendações. |
| `app/` | API e operação local, incluindo a fila de revisão. |
| `alembic/`, `scripts/`, `sillo.py` | Migrações, tarefas operacionais e interface de linha de comando. |
| `docs/`, `tests/` | Documentação e testes automatizados. |

**Leituras complementares:** [visão do produto](docs/sillo_documentacao.md), [arquitetura técnica](docs/arquitetura_tecnica.md), [Coleta V2](docs/collection_v2/README.md), [fila de revisão](docs/fila_revisao.md), [Power BI](docs/power_bi_dashboard.md) e [restauração do ambiente](docs/RESTAURACAO_POS_FORMATACAO.md).

Como referência histórica, a rodada documentada em maio de 2026 avaliou **5.139 produtos**, dos quais **2** foram marcados como `comprar_teste`, **34** como `revisar` e **5.103** como `ignorar`. Esses números descrevem aquela execução, não a cobertura ou o desempenho comercial atual.
