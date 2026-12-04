from testar_p2 import Demo
from vitrine_p2 import COMPARAVEL,SIGILO,PASSADO
from urllib.parse import urlencode
import re

class Visual(Demo):
 def test_fila_tem_cinco_colunas_e_cartoes_responsivos(self):
  html=self.get('/?cat=ti&ate=7&o=prazo')
  header=re.search(r"<table[^>]+class='[^']*lista-adaptavel[^']*'[^>]*>.*?</thead>",html,re.S).group()
  self.assertEqual(len(re.findall(r'<th\b',header)),5)
  for label in ('Licitação','Situação e prazo no ZIP','Evidência na base','Referência de preço','Próxima ação'):
   self.assertIn(label,header)
   self.assertIn("data-label='"+label+"'",html)
  self.assertIn('@media(max-width:760px)',html)
 def test_fichas_preservam_valores_e_nao_inventam_custos(self):
  for ident,item,seq in (COMPARAVEL+ (None,),SIGILO+ (None,),PASSADO):
   q={'id':ident,'item':item}
   if seq is not None: q['seq']=seq
   html=self.get(('/historico' if seq else '/licitacao')+'?'+urlencode(q))
   for label in ('Referência de venda','Teto de compra','Custo documentado','Não comprovado'):
    self.assertIn(label,html)
   self.assertLess(html.index('Próxima ação'),html.index('Referência de venda'))
   self.assertNotIn('ROI do cenário',html)
  self.assertIn('ROI no limite',self.get('/metodologia'))
 def test_vitrine_curta_e_piloto_tem_legendas(self):
  html=self.get('/vitrine')
  self.assertEqual(html.count('data-caso'),3)
  self.assertNotIn('#item-',html) # links devem abrir a decisão no topo
  self.assertEqual(html.count('O que mostra'),3)
  self.assertEqual(html.count('O que não prova'),3)
  html=self.get('/piloto')
  self.assertIn('tipo-publicado',html)
  self.assertIn('tipo-cenario',html)
  self.assertIn('tipo-pendente',html)
