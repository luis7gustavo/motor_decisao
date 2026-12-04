# Sillo | Laboratório de busca híbrida

Experimento separado da busca padrão em **Explorar acervo → Laboratório**. Compara o texto do acervo (FTS5) e o ranking híbrido (FTS5 + MiniLM multilíngue local), em notebooks, monitores, mouses e teclados. Não altera o acervo, as fichas, o Atender Real ou o Simulador Histórico.

## Executar no sandbox

Use um ambiente Python do sandbox com as dependências do painel: a extensão é opcional.

```text
python -m pip install -r requirements.txt -r requirements-ml.txt
python busca_ml.py --por-familia 450 --saida busca_ml.local.npz
python painel.py --port 8781 --busca-ml busca_ml.local.npz --evidencias fichas_ti.local.json
```

Acesse `http://127.0.0.1:8781/acervo/lab`. Omita `--evidencias` quando não houver um lote de PDFs curado. O preparo inicial baixa o modelo público; nenhuma descrição da base é enviada ao fornecedor do modelo. Depois de ter o cache, pode preparar com `--offline`. O painel só abre o modelo local, e não faz download. Pacotes, vetores, bases e relatórios gerados não devem ser commitados. Um recorte com vetores de outro índice ou artefato de modelo é recusado.

## Casos para testar

- `computador portátil com 16 GB de RAM`: termos equivalentes podem aparecer; armazenamento não substitui RAM.
- `monitor 24 polegadas`: mede apenas quando o texto declara tamanho sem ambiguidade; não confunde 24 cm com 24 polegadas.
- `rato de computador com fio`: busca semântica pode recuperar descrições com “mouse”, mas divergência explícita de fio é excluída.
- `teclado ABNT2 com fio`: leia o campo conferido e abra o texto original. Kits mistos não entram quando o pedido é avulso.

Confirmado pelo texto não significa comprovado no edital ou compatível com todos os requisitos. A heurística não cobre todas as formulações, tipos de conexão ou especificações. Valores ausentes e ambíguos não são confirmados. Os itens fora do recorte podem continuar aparecendo pelo texto integral. O laboratório não muda a busca padrão.

Quando já existir **homologação do mesmo item**, a ficha mostra o preço homologado histórico e o vínculo com o simulador. Exige PNCP, controle exato, número do item e unidade correspondente. Não é comparação por similaridade, preço recomendado, confirmação de pagamento ou estimativa de custo.

## Avaliação e decisão de promoção

```text
python avaliar_busca_ml.py --vetores busca_ml.local.npz --grupo todos --saida ml-auditoria/rodada
python medir_relevancia_ml.py --revisao ml-auditoria/rodada/revisao-cega.csv --mapa ml-auditoria/rodada/mapa-ranking.csv
python -m unittest discover -p "testar*.py"
```

O teste compara a busca atual, a busca textual com as mesmas regras e a híbrida. São 20 consultas de desenvolvimento e 10 reservadas; preserve um conjunto de consultas humanas não usado em ajuste para uma futura decisão de promoção. O relatório automático conta resultados, divergências explícitas e tempo; isso **não mede relevância humana**. Itens exclusivos são ocorrências consulta–item, não itens únicos.

Na revisão cega, preencher `nota_0_1_2`: 0 = irrelevante ou conflita com requisito explícito; 1 = família correta, mas requisito importante ausente, ambíguo ou insuficiente; 2 = descrição atende à intenção e aos requisitos explícitos da consulta. Não olhar `mapa-ranking.csv` antes de concluir. O medidor calcula precisão, nDCG e recall restrito ao conjunto de candidatos revisado, apenas para consultas com revisão completa. Não usar o benchmark para dizer que o modelo estima custo ou chance de ganhar.
