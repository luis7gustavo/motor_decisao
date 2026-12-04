# Como o Sillo funciona

```mermaid
flowchart LR
  A["PNCP: recorte histórico"] --> B["Preparar dados locais"]
  E["Fontes abertas"] --> F["Normalização multifonte"]
  A --> F
  F --> G["Índice textual de itens"]
  B --> H["Atender Real"]
  B --> I["Simulador Histórico"]
  G --> J["Ficha do item e origem"]
  K["Trechos conferidos de editais"] --> J
  I -. "mesmo controle, item e unidade" .-> J
  G --> L["Laboratório: texto + busca semântica"]
  L --> J
  M["Coletor incremental em teste"] -. "ainda não alimenta o painel" .-> B
  J --> N["Revisão humana"]
  H --> N
  I --> N
```

- **Dados:** cada registro conserva sua fonte. O acervo de pesquisa não é uma lista de oportunidades abertas nem uma base financeira única.
- **Simulação:** o painel mostra valores de referência do PNCP e cenários de teto. Valores externos e a busca semântica não entram no cálculo.
- **Vínculo:** um trecho do edital é evidência da contratação. Sem correspondência verificável, o painel não sugere que itens ou preços de fontes diferentes sejam equivalentes.
