import re
from testar_p2 import Demo
from vitrine_p2 import COMPARAVEL, SIGILO, PASSADO
from urllib.parse import urlencode

class ProximaAcao(Demo):
 def test_acoes_nos_tres_casos(self):
  params=[('/licitacao',dict(id=COMPARAVEL[0],item=COMPARAVEL[1]),'Confira se a disputa é por item ou lote'),
          ('/licitacao',dict(id=SIGILO[0],item=SIGILO[1]),'Confira o orçamento no edital'),
          ('/historico',dict(id=PASSADO[0],item=PASSADO[1],seq=PASSADO[2]),'Compare o teto com uma cotação da época')]
  for path,q,expected in params:
   with self.subTest(path=path,q=q):
    html=self.get(path+'?'+urlencode(q))
    self.assertIn(expected,html)
    self.assertIn('Próxima ação',html)
    self.assertIn('Consulta oficial não registrada',html)
    self.assertLess(html.index(expected),html.index("class='money-triplet'"))
    self.assertNotRegex(html,r'<(?:form|input|script|select|textarea)\b')
 def test_lista_separa_evidencia_e_acao(self):
  html=self.get('/?cat=ti&ate=7&o=prazo')
  self.assertIn('Situação e prazo no ZIP',html)
  self.assertIn('Evidência na base',html)
  self.assertRegex(html,r'<th[^>]*>Próxima ação</th>')
  self.assertIn('Consulta oficial não registrada',html)
 def test_piloto_nivela_a_evidencia_sem_lucro_falso(self):
  html=self.get('/piloto')
  self.assertIn('Itens com preço de catálogo',html)
  self.assertIn('Cotações válidas',html)
  self.assertIn('Custos completos',html)
