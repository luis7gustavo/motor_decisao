from copy import deepcopy
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
import json

import evidencias_ui as ev
import painel


def ficha_exemplo():
    controle = "00509968000148-1-004207/2026"
    pdf = "https://pncp.gov.br/api/pncp/v1/orgaos/00509968000148/compras/2026/4207/arquivos/1"
    campos = {k: dict(estado=ev.PENDENTE, motivo="Confira o termo de referência.") for k in ev.CAMPOS}
    campos["objeto"] = dict(estado=ev.CONFIRMADO, pagina_pdf=2, url_pagina=pdf+"#page=2",
                            resumo="Resumo <teste>", trecho="Trecho <teste>")
    return dict(identidade=controle, vigencia="nao_verificada", orgao_pncp="Órgão de teste",
                portal="https://pncp.gov.br/app/editais/00509968000148/2026/4207",
                consultado_em_utc="2026-12-04T02:36:41+00:00", campos=campos,
                documento=dict(url=pdf, doc=1, n_paginas=3, titulo="Teste", sha256="a"*64))


class EvidenciaTest(TestCase):
    def test_exata_e_so_pncp(self):
        f = ficha_exemplo()
        c = f["identidade"]
        dados = {c: f}
        self.assertIs(ev.encontrar(dados, "pncp", "pncp", c), f)
        for origem, grupo, ident in (("tce_rs","fontes_abertas",c), ("pncp","fontes_abertas",c),
                                     ("pncp","pncp",c+" "), ("pncp","pncp",None)):
            self.assertIsNone(ev.encontrar(dados, origem, grupo, ident))

    def test_campos_e_escapamento(self):
        f = ev.validar(ficha_exemplo())
        html = ev.bloco(painel, f)
        for texto in ("1 de 6", "Próxima ação", "#page=2", "Não confirmado", "contratação",
                      "não foram verificadas", "Trecho &lt;teste&gt;", "retificações"):
            self.assertIn(texto, html)
        self.assertNotIn("<teste>", html)
        self.assertEqual(html.count("#page="), 1)

    def test_vazio_tem_proximo_passo(self):
        html = ev.bloco(painel, None)
        self.assertIn("Sem ficha de evidências", html)
        self.assertIn("Próxima ação", html)
        self.assertNotIn("#page", html)

    def test_rejeita_lote_inconsistente(self):
        f = ficha_exemplo()
        casos = [[f, f], {"ficha":f}, [None], []]
        for key, value in (("url_pagina", "https://example.com"), ("pagina_pdf",4), ("pagina_pdf", True)):
            x = deepcopy(f)
            x["campos"]["objeto"][key] = value
            casos.append([x])
        x = deepcopy(f)
        x["portal"] = "https://pncp.gov.br/app/editais/00509968000148/2026/666"
        casos.append([x])
        with TemporaryDirectory() as d:
            arq = Path(d)/"fichas.json"
            self.assertEqual(ev.carregar(None), {})
            for dados in casos:
                with self.subTest(dados=dados):
                    arq.write_text(json.dumps(dados), encoding="utf-8")
                    with self.assertRaisesRegex(ValueError,"lote local"):
                        ev.carregar(arq)
            arq.write_text(json.dumps([f]), encoding="utf-8")
            self.assertEqual(ev.carregar(arq), {f["identidade"]:f})
