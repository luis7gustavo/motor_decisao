# Resultado do ciclo de busca híbrida

Sandbox local, rodada de 30 consultas. O modelo vetorizou 1.800 descrições (450 por família de TI), não todo o acervo. O texto da base, as consultas e os vetores nunca foram enviados ao fornecedor do modelo.

| Medida automática, até 10 posições por consulta | Texto atual | Texto + regras | Híbrida + regras |
|---|---:|---:|---:|
| Resultados retornados | 240 | 211 | 300 |
| Divergências explícitas detectadas entre os resultados | 11 | 0 | 0 |
| Resultados em que as regras encontraram requisitos coincidentes no texto | 78 | 76 | 144 |
| Mediana da consulta local | 75 ms | não medida isoladamente | 97 ms |
| p95 da consulta local | 318 ms | não medido isoladamente | 360 ms |

A híbrida encontrou candidatos nas 30 consultas; a textual teve duas sem retorno. Houve 175 ocorrências consulta–item na híbrida que não apareceram no top 10 de **texto + regras**, mas isso não equivale a 175 acertos. Os zeros na linha de divergência refletem, em parte, regras que removem os casos que elas próprias detectam. Ainda faltam rótulos humanos: a planilha cega da rodada final tem 467 ocorrências para revisão.

Nos 20 casos de desenvolvimento, rodar 3.600 itens em vez de 1.800 trouxe mais candidatos exclusivos frente a texto + regras (104 contra 100), mas menos coincidências textuais verificadas (100 contra 104). Foi mantido o recorte menor. Teste de navegador: “rato de computador com fio” não retornou pela busca textual e retornou “mouse com fio” no piloto.

As fichas abrem a descrição original, a evidência de edital quando curada e a homologação histórica do **mesmo item** quando há vínculo verificável. Não há cálculo de preço recomendado, custo ou equivalência entre contratações. As bases e a versão principal não foram alteradas.
