"""Teste de instalação e navegação a partir de um checkout sem bancos."""
from html.parser import HTMLParser
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Thread
from urllib.parse import urlencode
from urllib.request import urlopen
import unittest

from preparar_amostra import AMOSTRA, preparar
import evidencias_ui
import painel


class Links(HTMLParser):
    def __init__(self, html):
        super().__init__()
        self.lista = []
        self.feed(html)

    def handle_starttag(self, tag, attrs):
        valores = dict(attrs)
        if tag == "a" and "href" in valores:
            self.lista.append(valores)


class AmostraPublicaTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = TemporaryDirectory()
        cls.base = Path(cls.tmp.name)/"demo"
        cls.n = preparar(cls.base)
        fichas = AMOSTRA/"fichas-ti.json"
        cls.fichas = evidencias_ui.carregar(fichas)
        cls.server = painel.ThreadingHTTPServer(("127.0.0.1",0),painel.handler(cls.base/"atender_real.duckdb",evidencias=fichas))
        cls.worker = Thread(target=cls.server.serve_forever,daemon=True)
        cls.worker.start()
        cls.url = f"http://127.0.0.1:{cls.server.server_port}"

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()
        cls.server.server_close()
        cls.worker.join()
        cls.tmp.cleanup()

    def get(self,path):
        with urlopen(self.url+path,timeout=12) as r:
            self.assertEqual(r.status,200)
            return r.read().decode('utf-8')

    def test_vitrine_e_tres_casos(self):
        vitrine = self.get("/vitrine")
        self.assertIn("AMOSTRA PÚBLICA P2",vitrine)
        fichas = [a["href"] for a in Links(vitrine).lista if "data-caso" in a]
        self.assertEqual(len(fichas),3)
        for path in fichas:
            self.assertTrue(self.get(path))
        for path in ("/","/historico","/metodologia","/piloto","/fila.csv"):
            self.assertTrue(self.get(path))
        self.assertIn("Catálogo não incorporado",self.get("/piloto"))

    def test_busca_e_evidencias(self):
        self.assertEqual(self.n,79)
        self.assertEqual(len(self.fichas),10)
        for identidade,f in self.fichas.items():
            consulta = "/acervo?"+urlencode(dict(q=identidade,fonte="pncp"))
            links = [a["href"] for a in Links(self.get(consulta)).lista if a["href"].startswith("/acervo/item?")]
            self.assertTrue(links,identidade)
            ficha = self.get(links[0])
            self.assertIn("Evidências do edital",ficha)
            self.assertIn(f["portal"],ficha)
            self.assertIn("Próxima ação",ficha)
