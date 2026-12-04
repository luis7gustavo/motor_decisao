from __future__ import annotations
import csv, io, tempfile, threading, unittest
from pathlib import Path
from unittest.mock import patch
from urllib.request import urlopen,Request
from urllib.error import HTTPError
import duckdb
import historico as hist
import painel

ROOT=Path(__file__).resolve().parent

class Local(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.db=ROOT/'historico.duckdb'
        with duckdb.connect(str(cls.db),read_only=True) as c:
            cls.cases,cls.complement=c.execute('select n,complemento from resumo').fetchone()
            cls.first=c.execute('select identidade,numero_item,sequencial from casos order by encerramento desc,identidade,numero_item,sequencial limit 1').fetchone()
        cls.srv=painel.ThreadingHTTPServer(('127.0.0.1',0),painel.handler(ROOT/'atender_real.duckdb'))
        cls.thread=threading.Thread(target=cls.srv.serve_forever,daemon=True)
        cls.thread.start()
        cls.url=f'http://127.0.0.1:{cls.srv.server_port}'
    @classmethod
    def tearDownClass(cls):
        cls.srv.shutdown()
        cls.srv.server_close()
        cls.thread.join()
    def get(self,path):
        with urlopen(self.url+path,timeout=25) as r:
            self.assertEqual(r.status,200)
            return r.read().decode('utf-8-sig')
    def test_browser_paths(self):
        paths=['/atender-hoje','/historico','/historico?metodo=1','/historico?nivel=estimado',
            '/historico?p=2', '/historico?id='+self.first[0]+'&item='+str(self.first[1])+'&seq='+str(self.first[2])]
        for p in paths:
            with self.subTest(path=p):
                html=self.get(p)
                self.assertIn('Simulador Histórico',html)
                self.assertNotRegex(html,r'<(?:form|input|script|select|textarea)\b')
        self.assertIn('Custo total, resultado e margem indisponíveis',self.get(paths[-1]))
        self.assertIn('Nenhum resultado',self.get('/historico?nivel=estimado'))
        with self.assertRaises(HTTPError) as e: self.get('/historico?id=nao-existe&item=1&seq=1')
        self.assertEqual(e.exception.code,404)
        with self.assertRaises(HTTPError) as e: urlopen(Request(self.url+'/historico',method='POST'),timeout=5)
        self.assertEqual(e.exception.code,501)
    def test_csv_and_bounds(self):
        data=list(csv.DictReader(io.StringIO(self.get('/historico.csv')),delimiter=';'))
        self.assertEqual(len(data),self.cases)
        self.assertGreater(self.complement,0)
        self.assertTrue(all(r['custo_total']=='' and r['nivel']=='teto' for r in data))
        with duckdb.connect(str(self.db),read_only=True) as c:
            self.assertEqual(c.execute('select count(*) from casos where encerramento>=resultado+1 or teto_total>teto_custo or teto_custo>receita').fetchone()[0],0)
            self.assertGreater(c.execute("select count(*) from casos where modalidade='Dispensa'").fetchone()[0],0)

class Controlled(unittest.TestCase):
    def test_build_accepts_good_partial_and_rejects_post_deadline(self):
        rows=[('x-1',i,1,'obj','UN','obj','Pregão','DF',False,'2026-11-23','2026-11-24','100','10','ZIP 02/12',None) for i in (1,2,3)]
        rows.append((*rows[0][:2],2,*rows[0][3:10],'2026-12-09',*rows[0][11:]))
        with tempfile.TemporaryDirectory() as t:
            p=Path(t)
            for n in ('compras','itens','resultados'): (p/f'{n}.parquet').write_bytes(b'test-fixture')
            with (p/'cot.csv').open('w',encoding='utf-8',newline='') as f:
                w=csv.writer(f,delimiter=';');w.writerow(hist.QUOTE_FIELDS)
                for i,d,frete in [(1,'2026-11-22','40'),(2,'2026-11-22',''),(3,'2026-11-24','40')]:
                    w.writerow(['x-1',i,1,d,'2026-11-24','10','60',frete,'20','10','0','sim','fixture'])
            db=p/'out.duckdb'
            with patch.object(hist,'original',return_value=rows):
                hist.build(p,db,hist.date(2026,12,3),quotes=p/'cot.csv')
            with duckdb.connect(str(db),read_only=True) as c:
                got=c.execute('select nivel,custo_total,lucro,faltam from casos order by numero_item').fetchall()
            self.assertEqual(got[0],('estimado',hist.Decimal(670),hist.Decimal(330),''))
            self.assertEqual(got[1],('parcial',None,None,'frete'))
            self.assertEqual(got[2][0],'teto')
            self.assertEqual(len(got),3)
if __name__=='__main__':unittest.main()
