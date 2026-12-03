# Sillo

![Logo do Sillo](docs/assets/sillo-logo.png)

Projeto de inteligência para decisões de compra. Este repositório contém o **motor de compra para revenda**: reúne dados de mercado e catálogos de fornecedores, estima margem e confiança e encaminha oportunidades para decisão humana.

Os resultados do motor são `comprar_teste`, `revisar` ou `ignorar`. `comprar_teste` indica um candidato para análise, não uma compra automática. O código desta versão não inclui o fluxo de compras públicas pelo PNCP.

## Comece por aqui

| Quero… | Onde encontrar |
| --- | --- |
| Entender o produto e a identidade Sillo | [Documentação do produto](docs/sillo_documentacao.md) · [Versão visual](docs/sillo_documentacao.html) |
| Entender os componentes e o fluxo de dados | [Arquitetura técnica](docs/arquitetura_tecnica.md) |
| Instalar, operar ou importar e exportar dados | [Guia de operação local](docs/uso_local_e_importacao.md) |
| Configurar ou analisar as rotinas de coleta | [Documentação da Coleta V2](docs/collection_v2/README.md) · [OAuth do Mercado Livre](docs/mercado_livre_ngrok.md) |
| Registrar ou revisar uma decisão | [Fila de revisão](docs/fila_revisao.md) |
| Montar a análise no Power BI | [Guia do Power BI](docs/power_bi_dashboard.md) |
| Restaurar o ambiente | [Guia de restauração](docs/RESTAURACAO_POS_FORMATACAO.md) · [Inventário de referência de setembro de 2026](docs/AMBIENTE_PRE_FORMATACAO_20260926.md) |

## Executar localmente

Na raiz da sua cópia do repositório, com Docker Compose e as variáveis locais configuradas conforme o [guia de operação](docs/uso_local_e_importacao.md):

```powershell
docker compose --profile control up -d --build
Invoke-RestMethod http://127.0.0.1:8010/health
```

- API: `http://127.0.0.1:8010`
- Fila de revisão: `http://127.0.0.1:8010/review`
- Prefect: `http://127.0.0.1:4200`

A inicialização sobe o perfil de controle. Para habilitar fontes, executar coletas, importar catálogos ou rodar o motor, consulte primeiro os requisitos e os comandos no [guia de operação](docs/uso_local_e_importacao.md). Não versione `.env`, tokens, logs, dumps ou dados sensíveis.

## Como o código está organizado

- `app/`: API FastAPI e operação.
- `pipelines/`, `features/`, `entity_resolution/`, `ml/` e `optimizer/`: ingestão, transformação e componentes analíticos.
- `alembic/`, `docker/` e `config/`: migrações, infraestrutura local e configuração.
- `scripts/` e `sillo.py`: utilitários e interface de linha de comando.
- `docs/` e `tests/`: documentação e testes.

O fluxo usa as camadas Bronze (dados brutos), Silver (normalização) e Gold (oportunidades e histórico). A fila de revisão registra decisões humanas sem substituir a recomendação original.

## Referências de desenvolvimento

Os números e estados abaixo são recortes históricos, não um painel da operação atual. Consulte também o [relatório das mudanças da Coleta V2](docs/Relatorio_Mudancas_Coleta_SILLO_2026-08-14.docx).

<details>
<summary>Resultados registrados em maio e agosto de 2026</summary>

### Motor heurístico

Referência histórica de 26/05/2026:

| Indicador | Valor |
| --- | ---: |
| Produtos pontuados no Gold | 5.139 |
| `comprar_teste` | 2 |
| `revisar` | 34 |
| `ignorar` | 5.103 |
| Versao do motor | `heuristic_v2_confidence_guard` |

Tabelas principais:

| Tabela | Linhas |
| --- | ---: |
| `bronze.market_web_listings_raw` | 14.516 |
| `bronze.price_history_raw` | 3.459 |
| `bronze.supplier_products_raw` | 7.527 |
| `silver.supplier_products_normalized` | 7.527 |
| `gold.decision_opportunities` | 5.139 |
| `gold.decision_opportunity_snapshots` | 12.661 |

Fornecedores carregados:

| Fornecedor | Registros Bronze |
| --- | ---: |
| MegaMix | 4.720 |
| Mirao | 2.807 |

### Coleta V2

Validado em 2026-08-14:

| Fonte | Agendamento | Situação no snapshot |
| --- | --- | --- |
| Amazon | ativo | HTTP adaptativo, canario e coleta completa |
| Kabum | ativo | HTTP adaptativo, 420 itens na validacao de referencia |
| Cia Informatica | ativo | catalogo publico com canario |
| Grupo Tek | ativo | catalogo publico com canario |
| Mirao | ativo | catalogo de fornecedor; itens sem preco valido sao contabilizados e nao persistidos |
| Mercado Livre | pausado | requer credenciais OAuth completas; renovacao automatica implementada |
| Terabyte | pausado | acesso publico classificado como bloqueado |
| Buscape e Zoom | pausado | fontes sem acesso publico estavel; nenhum bloqueio e contornado |

Nessa versão, a plataforma usava Prefect para agendamento, retries e observabilidade; Crawlee para
fila, politicas de requisicao e coleta; e contratos tipados para impedir que uma
execucao inconsistente seja marcada como sucesso.

</details>
