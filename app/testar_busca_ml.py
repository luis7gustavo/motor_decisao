"""Contratos de busca e de apresentação, sem depender do download do modelo."""
from types import SimpleNamespace
import unittest

import busca_ml as ml
import busca_ml_ui
import painel


class RegrasBuscaML(unittest.TestCase):
    def test_aliases_e_acessorios(self):
        for frase, esperado in (
            ("Computador portátil de alto desempenho", "notebook"), ("Laptops corporativos","notebook"),
            ("Monitor 24 polegadas", "monitor"), ("Monitores 24 pol.","monitor"),
            ("Mouse USB óptico","mouse"), ("Rato óptico USB","mouse"),
            ("Keyboard ABNT2","teclado"), ("Mouse pad com apoio",""),
            ("Suporte para monitor",""), ("Capa para notebook",""), ("Papel A4",""),
            ("Capa case notebook", ""), ("Monitor multiparâmetro compacto", ""),
            ("Conjunto atualização microcomputador componentes mouse e teclado", ""),
        ):
            self.assertEqual(ml.familia(frase), esperado or None, frase)

    def test_ram_nao_confunde_ssd_nem_minimo(self):
        q = "notebook com 16 GB de RAM"
        for texto, esperado in (
            ("Notebook memória RAM: 8 GB","diverge"),
            ("Notebook memória RAM de 8 GB","diverge"),
            ("Notebook memória RAM de no mínimo, 32 GB","diverge"),
            ("Notebook com 16 GB RAM","coincide"),
            ("Notebook memória ram: 16GB; SSD: 512GB","coincide"),
            ("Notebook SSD: 16 GB","nao_confirmado"),
            ("Notebook memória RAM: 8 a 16 GB","nao_confirmado"),
            ("Notebook memória RAM: 16 GB ou 32 GB de RAM","nao_confirmado"),
            ("Notebook memória RAM: superior a 8 GB","nao_confirmado"),
            ("Notebook memória RAM: mínimo de 16 GB","nao_confirmado"),
            ("Notebook com 2x8 GB de RAM","nao_confirmado"),
        ):
            self.assertEqual(ml.estado(q,texto,"notebook"),esperado,texto)
        self.assertEqual(ml.estado("Notebook pelo menos 16 GB de RAM","Notebook RAM: 32 GB","notebook"),"coincide")
        self.assertEqual(ml.estado("Notebook 16 GB","Notebook RAM: 8 GB","notebook"),"sem_requisito")

    def test_monitor_decimal_e_medida_declarada(self):
        self.assertEqual(ml.estado("Monitor 23,8 polegadas", 'Monitor 23.8"', "monitor"),"coincide")
        self.assertEqual(ml.estado("Monitor 24 polegadas", 'Monitor 23.8"', "monitor"),"diverge")
        self.assertEqual(ml.estado("Monitor de até 22 polegadas", 'Monitor 21,5 pol.', "monitor"),"coincide")
        self.assertEqual(ml.estado("Monitor 24 polegadas", 'Monitor 21,5 a 24 pol.', "monitor"),"nao_confirmado")
        self.assertEqual(ml.estado("Monitor 24 polegadas","Monitor 24 cm","monitor"),"nao_confirmado")
        self.assertEqual(ml.estado("Monitor 22 polegadas","Monitor com tela no mínimo, 23,8 polegadas","monitor"),"diverge")

    def test_perifericos_e_kits(self):
        self.assertTrue(ml.kit_misto("Conjunto teclado e mouse com fio"))
        self.assertFalse(ml.kit_misto("Kit teclado com cabo USB"))
        self.assertFalse(ml.kit_misto("Notebook com mouse incluso"))
        self.assertEqual(ml.estado("teclado ABNT2 com fio","Teclado sem fio ABNT2","teclado"),"diverge")
        self.assertEqual(ml.estado("teclado ABNT2 com fio","Teclado com fio ABNT1","teclado"),"diverge")
        self.assertEqual(ml.estado("keyboard ABNT2","Teclado ABNT2","teclado"),"coincide")
        self.assertEqual(ml.estado("teclado ABNT2 com fio","Teclado ABNT2","teclado"),"nao_confirmado")
        self.assertEqual(ml.estado("mouse sem fio", "Mouse sem fio e com fio", "mouse"),"nao_confirmado")
        self.assertEqual(ml.estado("mouse com fio", "Mouse USB", "mouse"),"nao_confirmado")

    def test_painel_sem_modelo(self):
        status, html = busca_ml_ui.render(None, {}, painel, {})
        self.assertEqual(status,404)
        self.assertIn("busca textual continua disponível",html)

    def test_duas_colunas_origem_e_escape(self):
        row = dict(id=7, descricao="<teste> Notebook", fonte="pncp", orgao="Teste",
                   regra="nao_confirmado", metodo="Semântica")
        piloto = SimpleNamespace(ids=[7], buscar=lambda _:dict(
            textual=[],hibrida=[row],familia="notebook",divergencias_detectadas=1))
        status, html = busca_ml_ui.render(piloto, {"q":["notebook"]}, painel, {})
        self.assertEqual(status,200)
        for s in ("Busca textual","Busca híbrida de TI","Especificação não confirmada",
                  "/acervo/item?id=7","&lt;teste&gt;","ficaram fora da busca híbrida"):
            self.assertIn(s,html)
        self.assertNotIn("<teste>",html)
        self.assertEqual(busca_ml_ui.render(piloto,{"q":["x","y"]},painel,{})[0],400)
