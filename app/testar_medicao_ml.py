from unittest import TestCase
from medir_relevancia_ml import resumir


class AvaliacaoML(TestCase):
    def test_notas_ausentes_nao_viram_falsos_negativos(self):
        rotulos = [dict(codigo="A", consulta="mouse", nota_0_1_2="2"),
                   dict(codigo="B", consulta="mouse", nota_0_1_2="")]
        mapa = [dict(codigo="A",consulta="mouse",posicao_textual="2",posicao_hibrida="1"),
                dict(codigo="B",consulta="mouse",posicao_textual="1",posicao_hibrida="2")]
        r = resumir(rotulos,mapa)
        self.assertEqual(r["consultas_com_revisao_completa"],0)
        self.assertNotIn("textual",r)
        rotulos[1]["nota_0_1_2"]="0"
        r = resumir(rotulos,mapa,k=1)
        self.assertEqual(r["textual"]["precisao"],0)
        self.assertEqual(r["hibrida"]["precisao"],1)
        self.assertEqual(r["hibrida"]["ndcg"],1)
        self.assertEqual(r["hibrida"]["recall_no_pool"],1)

    def test_rejeita_mapa_incorreto(self):
        with self.assertRaises(ValueError):
            resumir([dict(codigo="A",consulta="a",nota_0_1_2="1")],
                    [dict(codigo="A",consulta="b",posicao_textual="1",posicao_hibrida="1")])
