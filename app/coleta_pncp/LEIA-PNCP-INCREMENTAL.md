# Sillo · Atualização incremental do PNCP

O coletor consulta **apenas metadados de contratações** no endpoint oficial `GET /api/consulta/v1/contratacoes/atualizacao`. Não envia propostas, não altera o Sillo nem baixa PDF, itens ou resultados. Use uma base SQLite exclusiva no sandbox.

```powershell
python pncp_incremental.py --db pncp_incremental.sqlite --inicio 2025-02-03 --ate 2025-02-03 --modalidade 6 --uf DF
python pncp_incremental.py --db pncp_incremental.sqlite --ate 2025-02-04 --modalidade 6 --uf DF
python -m unittest -v testar_pncp_incremental
```

Python 3.10+ sem dependências externas. `--inicio` só é necessário na primeira execução de cada combinação de modalidade e UF. O ciclo lê até três dias fechados no horário de Brasília, sem lacunas. Por padrão revisita o último dia processado: uma retificação cria nova versão, uma resposta idêntica não cria nova versão; as observações preservam a proveniência de cada leitura. O `--ate` não significa que todas as fontes compradoras, modalidades ou dias estão atualizados.

O coletor trabalha em sequência, com no máximo uma requisição por segundo e até três tentativas por página nas falhas transitórias. Recusa redirecionamentos, páginas inconsistentes, repetição de chaves durante uma paginação, respostas acima de 8 MiB e mudanças na contagem entre páginas. Comece com UF explícita. Se o teto por dia for insuficiente, refine por UF ou aumente o limite dentro da faixa permitida. Use `--pausa caminho\\arquivo.lock` para impedir leituras quando esse arquivo existir.

A data só avança depois da janela inteira validada e persistida na mesma transação. Consulte `checkpoint` (progresso por escopo), `execucoes` (janelas concluídas), `paginas` (URL, horário UTC, hash SHA-256 e bytes compactados), `versoes` (uma linha por controle e hash canônico), `observacoes` (vínculo entre página, linha e versão). Uma falha deixa a transação anterior intacta.

**Limites:** não mede cobertura nacional; valida cardinalidade e chaves mas a API não fornece snapshot atômico de várias páginas. A base é de apoio, não confirma vigência, integridade dos documentos ou custo. Não sobrescreve os acervos vigentes, e a tarefa não instala agendamento do coletor.
