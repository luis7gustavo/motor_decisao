import re,threading,unittest
from pathlib import Path
from urllib.request import urlopen
from html import unescape
import duckdb
import painel

class Demo(unittest.TestCase):
 @classmethod
 def setUpClass(cls):
  cls.s=painel.ThreadingHTTPServer(('127.0.0.1',0),painel.handler(Path('atender_real.duckdb').resolve()))
  cls.t=threading.Thread(target=cls.s.serve_forever,daemon=True);cls.t.start()
 @classmethod
 def tearDownClass(cls):
  cls.s.shutdown();cls.s.server_close();cls.t.join()
 def get(self,p):
  with urlopen(f'http://127.0.0.1:{self.s.server_port}'+unescape(p),timeout=16) as r: return r.read().decode()
 def test_vitrine_abre_tres_casos_e_fontes(self):
  s=self.get('/vitrine')
  routes=re.findall(r"data-caso href='([^']+)'",s)
  self.assertEqual(len(routes),3)
  for p in routes: self.assertIn('PNCP oficial',self.get(p))
  self.assertEqual(len(re.findall(r'https://pncp.gov.br/app/editais/[^\'"]+',s)),3)
  self.assertIn('Orçamento sigiloso',s)
 def test_filtros_e_paginacao(self):
  with duckdb.connect('atender_real.duckdb',read_only=True) as c:
   n=c.sql("""select count(*) from painel join categoria_p2 using(identidade)
    where grupo='proxima' and categoria='ti' and dias between 1 and 7""").fetchone()[0]
  self.assertGreater(n,30)
  s=self.get('/?cat=ti&ate=7&o=prazo')
  self.assertIn(painel.fmt(n)+' registros exibíveis',s)
  self.assertIn('p=2&amp;g=prioridade&amp;o=prazo&amp;cat=ti&amp;ate=7',s)
  self.assertNotIn('<form',s)
  with duckdb.connect('atender_real.duckdb',read_only=True) as c:
   n2=c.sql("select count(*) from painel join categoria_p2 using(identidade) where grupo='proxima' and categoria='escritorio' and dias between 1 and 15").fetchone()[0]
  self.assertGreater(n2,30)
  self.assertIn(painel.fmt(n2)+' registros exibíveis',self.get('/?cat=escritorio&ate=15'))
 def test_custos_do_piloto_nao_sao_cotacao(self):
  s=self.get('/piloto')
  self.assertEqual(s.count('data-piloto'),3)
  self.assertIn('Referência de compra, não cotação',s)
  self.assertIn('Sem custo total nem margem',s)
  self.assertNotIn('<input',s)
