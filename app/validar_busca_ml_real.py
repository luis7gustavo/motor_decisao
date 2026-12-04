"""Percurso HTTP real: abrir laboratório, comparar, seguir ficha e histórico."""
from argparse import ArgumentParser
from html.parser import HTMLParser
from urllib.parse import urlencode, urlsplit
from urllib.request import urlopen

class Links(HTMLParser):
    def __init__(self, html):
        super().__init__()
        self.lista = []
        self.feed(html)

    def handle_starttag(self, tag, attrs):
        alvo = dict(attrs).get("href")
        if tag == "a" and alvo:
            self.lista.append(alvo)


def checar(url, item_historico=None):
    try:
        u = urlsplit(url)
        if u.scheme != "http" or u.hostname not in ("localhost","127.0.0.1") or not u.port:
            raise ValueError
    except ValueError:
        raise AssertionError("Informe apenas o endereço HTTP local do sandbox.") from None
    base = f"{u.scheme}://{u.netloc}"

    def get(path):
        with urlopen(base+path,timeout=12) as resp:
            assert resp.status==200, path
            return resp.read().decode("utf-8")

    assert "/acervo/lab" in Links(get("/acervo")).lista
    assert "Laboratório de busca híbrida" in get("/acervo/lab")
    for q in ("computador portátil com 16 GB de RAM","monitor 24 polegadas",
              "rato de computador com fio","keyboard ABNT2"):
        page = get("/acervo/lab?"+urlencode({"q":q}))
        assert "Busca textual" in page and "Busca híbrida de TI" in page
        hibrida = page.split("<h2>Busca híbrida de TI</h2>",1)[1]
        links = [link for link in Links(hibrida).lista if link.startswith("/acervo/item?")]
        assert links, q
        ficha = get(links[0])
        assert "Ficha do item" in ficha and "Evidências do edital" in ficha
    if item_historico:
        ficha = get("/acervo/item?"+urlencode({"id":item_historico}))
        assert "Homologação deste item no acervo" in ficha
        assert "não provam custo" in ficha
        urls = [a for a in Links(ficha).lista if a.startswith("/historico?")]
        assert urls and "homologado" in get(urls[0]).lower()
    print("HTTP verificado: laboratório, quatro famílias, fichas" +
          (" e histórico oficial." if item_historico else "."))


if __name__=="__main__":
    cli=ArgumentParser(description=__doc__)
    cli.add_argument("url")
    cli.add_argument("--item-historico", type=int)
    a=cli.parse_args()
    checar(a.url,a.item_historico)
