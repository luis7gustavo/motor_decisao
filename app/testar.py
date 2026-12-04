from __future__ import annotations
import csv
from datetime import date
from html.parser import HTMLParser
from pathlib import Path
import json
import threading
import unittest
from urllib.request import urlopen, Request
from urllib.error import HTTPError
from urllib.parse import urlencode
import duckdb
from painel import handler, ThreadingHTTPServer

BASE=Path(__file__).resolve().parent
DATABASE=BASE/'atender_real.duckdb'

class Shape(HTMLParser):
    def __init__(self):
        super().__init__();self.forbidden=[]
    def handle_starttag(self,tag,attrs):
        if tag in {'input','form','textarea','select','script'}:self.forbidden.append(tag)

class ResultTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.db=duckdb.connect(str(DATABASE),read_only=True)
        cls.m=json.loads(cls.db.execute('select json from metadados').fetchone()[0])
        cls.service=ThreadingHTTPServer(('127.0.0.1',0),handler(DATABASE))
        cls.th=threading.Thread(target=cls.service.serve_forever,daemon=True)
        cls.th.start()
        cls.url='http://127.0.0.1:'+str(cls.service.server_port)
    @classmethod
    def tearDownClass(cls):
        cls.service.shutdown();cls.service.server_close();cls.th.join();cls.db.close()
    def page(self,route):
        with urlopen(self.url+route,timeout=10) as f:
            self.assertEqual(f.status,200)
            return f.read().decode('utf-8')
    def test_reconciliacao_total(self):
        self.assertEqual(self.db.execute('select count(*) from painel').fetchone()[0],44597)
        self.assertEqual(self.db.execute('select count(*) from ficha_item').fetchone()[0],1261084)
        refs=self.db.execute('select sum(n_res) from ficha_item').fetchone()[0]
        self.assertEqual(refs+self.m['resultados_sem_item'],self.m['resultados_zip'])
        self.assertEqual(self.db.execute('select count(*) from painel where escore<0 or escore>100').fetchone()[0],0)
        self.assertEqual(self.m['cotacoes_confirmadas'],0)
    def test_sigilo_e_limites(self):
        self.assertEqual(self.db.execute('''select count(*) from ficha_item
          where orcamento_sigiloso and (estim_unit is not null or teto_total is not null)''').fetchone()[0],0)
        self.assertEqual(self.db.execute('''select count(*) from ficha_item
          where teto_total is not null and (material_ou_servico<>'M' or qtd<=0 or teto_total<0
          or abs(teto_total-round(alvo_unit*qtd*0.75,2))>0.001
          or abs(capital_no_teto-round(alvo_unit*qtd*0.85,2))>0.001)''').fetchone()[0],0)
        self.assertEqual(self.db.execute('''select count(*) from painel
          where soma_integral_itens_no_snapshot is not null
          and (n_itens_com_estimativa<>n_itens or n_itens<>n_itens_esperados)''').fetchone()[0],0)
        self.assertEqual(self.db.execute('''select count(*) from painel
          where grupo='proxima' and (dias not between 1 and 30 or situacao<>'Divulgada no PNCP')''').fetchone()[0],0)
    def test_telas_sem_campos_e_ficha_reconciliada(self):
        ident=self.db.execute("""select identidade from painel where grupo='proxima' and n_cenarios>0
          and n_itens>0 order by escore desc,dias asc,identidade limit 1""").fetchone()[0]
        routes=('/atender-hoje','/?p=2','/?g=encerrada','/metodologia','/licitacao?'+urlencode({'id':ident}))
        texts=[]
        for route in routes:
            html=self.page(route);p=Shape();p.feed(html);self.assertFalse(p.forbidden,(route,p.forbidden))
            texts.append(html)
        self.assertIn('Viabilidade não confirmada',texts[-1])
        self.assertIn('Teto de compra unitário',texts[-1])
        self.assertIn('Capital no cenário',texts[-1])
        self.assertIn(ident,texts[-1])
        self.assertIn('ROI no limite',texts[-2])
        x=Request(self.url+'/licitacao?'+urlencode({'id':ident}), data=b'',method='POST')
        with self.assertRaises(HTTPError) as e:urlopen(x,timeout=10)
        self.assertEqual(e.exception.code,501)
    def test_csv_corresponde_fila(self):
        with urlopen(self.url+'/fila.csv',timeout=10) as r:
            text=r.read().decode('utf-8-sig');self.assertEqual(r.headers['Content-Type'],'text/csv; charset=utf-8')
        import io
        self.assertEqual(sum(1 for _ in csv.DictReader(io.StringIO(text,newline=""),delimiter=";")),self.m['prioridade'])

if __name__=='__main__':unittest.main(verbosity=2)
