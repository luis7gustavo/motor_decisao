import unittest
from datetime import date
from decimal import Decimal as D
from historico import calcular, escolher

def cot(data='2026-11-21', validade='2026-11-24', quantidade='100', preco='60', frete='200', tributos='300', embalagem='100', outros='0', **extra):
    return dict(data=data, validade=validade, quantidade=quantidade, preco_unit=preco,
        frete=frete, tributos=tributos, embalagem=embalagem, outros=outros,
        equivalencia_verificada='sim', fonte='arquivo: oferta 301', **extra)

class Historico(unittest.TestCase):
    fechamento = date(2026, 11, 24)
    def test_teto_sem_confundir_com_custo(self):
        p = calcular('100', '100', None)
        self.assertEqual((p['receita'],p['teto_unit'],p['teto_total'],p['teto_custo']), (D(10000),D(75),D(7500),D(8500)))
        self.assertIsNone(p['custo_total'])
        self.assertIsNone(p['lucro'])
    def test_so_cotacao_valida_antes_do_encerramento(self):
        entradas = [cot(data='2026-11-24'),cot(data='2026-11-25',validade='2026-11-26'),
                    cot(validade='2026-11-23'),cot(quantidade='10'),cot(quantidade='200'),
                    cot(preco='NaN'),{**cot(),'equivalencia_verificada':'nao'},cot()]
        self.assertEqual(escolher(entradas, self.fechamento, D(100)),entradas[-1])
    def test_dados_completos(self):
        p = calcular('100', '100', cot())
        self.assertEqual((p['custo_total'],p['lucro'],p['margem_pct']),(D(6600),D(3400),D(34)))
    def test_dados_parciais(self):
        p = calcular('100','100',cot(frete=''))
        self.assertEqual(p['custo_conhecido'],D(6400))
        self.assertEqual(p['faltam'],'frete')
        self.assertIsNone(p['custo_total'])
        self.assertIsNone(p['margem_pct'])
    def test_prejuizo_e_arredondamento(self):
        self.assertEqual(calcular('100','100',cot(preco='105'))['lucro'],D(-1100))
        self.assertEqual(calcular('0.03','100',None)['teto_unit'],D('0.0225'))
    def test_preco_fracionario_preservado(self):
        self.assertEqual(calcular('0.009','1000',None)['receita'],D(9))
if __name__=='__main__':
    unittest.main()
