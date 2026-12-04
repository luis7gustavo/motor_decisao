"""Valida o percurso HTTP contra a base e o lote reais, sem gravar nas bases."""
from argparse import ArgumentParser
from html.parser import HTMLParser
from pathlib import Path
from threading import Thread
from time import perf_counter
from urllib.parse import urlencode
from urllib.request import urlopen

import evidencias_ui as ev
import painel


class Links(HTMLParser):
    def __init__(self, content):
        super().__init__()
        self.links = []
        self.feed(content)

    def handle_starttag(self, tag, attrs):
        href = dict(attrs).get("href")
        if tag == "a" and href:
            self.links.append(href)


def validar(base, acervo, arquivo):
    fichas = ev.carregar(arquivo)
    srv = painel.ThreadingHTTPServer(("127.0.0.1",0), painel.handler(base, acervo, arquivo))
    worker = Thread(target=srv.serve_forever, daemon=True)
    worker.start()
    url = f"http://127.0.0.1:{srv.server_port}"
    def get(path):
        with urlopen(url+path, timeout=12) as resposta:
            return resposta.read().decode("utf-8")
    try:
        from_inicio = set(Links(get("/acervo")).links)
        n_confirmados = n_pendentes = 0
        tempos = []
        for controle,ficha in fichas.items():
            alvo = "/acervo?"+urlencode(dict(q=controle,fonte="pncp"))
            assert alvo in from_inicio, controle
            inicio = perf_counter()
            busca = get(alvo)
            assert "Edital com evidências" in busca, controle
            detalhe = next(link for link in Links(busca).links if link.startswith("/acervo/item?"))
            html = get(detalhe)
            tempos.append(perf_counter()-inicio)
            links = Links(html).links
            assert painel.H(controle) in html and "Próxima ação" in html, controle
            assert ficha["portal"] in links and "não foram verificadas" in html, controle
            assert "não de cada item" in html, controle
            for campo in ficha["campos"].values():
                if campo["estado"] == ev.CONFIRMADO:
                    assert campo["url_pagina"] in links and painel.H(campo["trecho"]) in html, controle
                    n_confirmados += 1
                else:
                    assert painel.H(campo["motivo"]) in html, controle
                    n_pendentes += 1
            assert html.count("Confirmado no PDF consultado") == sum(c["estado"]==ev.CONFIRMADO for c in ficha["campos"].values())
            assert html.count(">Não confirmado<") == sum(c["estado"]==ev.PENDENTE for c in ficha["campos"].values())
        for query in ("mouse USB", "notebook", "papel A4"):
            assert "data-acervo-item" in get("/acervo?"+urlencode({"q":query})), query
        print(f"{len(fichas)} fichas via HTTP; {n_confirmados} campos com trecho/página; {n_pendentes} não confirmados; "
              f"máximo busca + ficha: {max(tempos):.2f} s.")
    finally:
        srv.shutdown()
        srv.server_close()
        worker.join()


if __name__ == "__main__":
    cli = ArgumentParser(description=__doc__)
    cli.add_argument("--base", type=Path, default=Path("atender_real.duckdb"))
    cli.add_argument("--acervo", type=Path, default=Path("acervo_busca.sqlite"))
    cli.add_argument("--evidencias", type=Path, required=True)
    a = cli.parse_args()
    validar(a.base, a.acervo, a.evidencias)
