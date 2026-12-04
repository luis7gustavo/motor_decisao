# Sillo · Protótipo P2

Painel local de apoio à decisão em compras públicas. A Vitrine apresenta casos reais, o Atender Real organiza oportunidades pela cobertura dos dados, o Simulador Histórico estima tetos retrospectivos e o Piloto compara preços unitários de catálogo com o teto de compra. A interface é somente leitura e não envia propostas.

A data-base da demonstração é **03/12/2026**. O painel não consulta o PNCP ao vivo. O teto de produto usa 10% de reserva para despesas e 15% de margem-alvo. Essas são premissas, não custos observados. Preço homologado não prova entrega, recebimento nem custo do vencedor.

## Rodar a versão da apresentação

Use Python 3.12 ou 3.13. No terminal, entre em `app/` e instale `requirements.txt` em um ambiente virtual. No Windows, por exemplo:

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
```

Se você recebeu a base já pronta pelo canal da equipe, coloque **atender_real.duckdb**, **historico.duckdb** e **fila_de_triagem.csv** ao lado de `painel.py`. Inicie:

```powershell
.\.venv\Scripts\python.exe painel.py --port 8781
```

Abra `http://127.0.0.1:8781/vitrine`. Em macOS/Linux, use `.venv/bin/python` no lugar do executável do Windows. A instalação pode exigir internet; a aplicação roda offline e escuta apenas na própria máquina. Links oficiais abrem no PNCP quando houver internet.

## Recriar os arquivos locais

Com o ZIP PNCP ampliado usado no P2 e o JSON de catálogo fornecido pela equipe (snapshot Coletek de 01/06/2026):

```text
python preparar_demo.py /caminho/radar_licita_para_luis_02-12.zip --catalogo /caminho/coletek_catalog_raw.json --saida ./dados-p2
python painel.py --db ./dados-p2/atender_real.duckdb --port 8781
```

Se tiver os três ZIPs complementares de novembro, passe `--extra /caminho/da/pasta` para reproduzir também essa ampliação histórica. Sem eles, o Histórico usa somente o ZIP principal. A opção `--cotacoes` é exclusiva para dados documentados que passaram pela validação descrita em [LEIA-HISTORICO.md](LEIA-HISTORICO.md). A pasta de saída precisa ser nova. O painel da Vitrine é específico para os casos do acervo P2, não para qualquer ZIP.

Para rodar todos os testes de regressão, use a base completa da equipe ao lado dos scripts e execute `python -B -m unittest discover -p "testar*.py"`. Sem a base, rode `python -B -m unittest testar_historico` para as regras do cálculo histórico.

O GitHub guarda código, testes e documentação. Não contém os bancos, o ZIP original, o catálogo, cotações, credenciais, registros de execução nem o túnel temporário.

- [Roteiro da demonstração](DEMO-P2.md)
- [Interface visual](LEIA-VISUAL.md)
- [Método do Histórico](LEIA-HISTORICO.md)

O [guia da Busca Multifonte](LEIA-ACERVO.md) explica como preparar o índice local opcional para a aba **Explorar acervo**.
