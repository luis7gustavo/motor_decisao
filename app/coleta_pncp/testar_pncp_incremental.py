from contextlib import closing
from datetime import date
import hashlib
import json
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import unittest
from urllib.parse import parse_qs,urlsplit
import zlib

from pncp_incremental import collect, Erro

def dto(num,**kwargs):
    return {'numeroControlePNCP':f'17989386000109-1-{num:06}/2025','modalidadeId':6,
            'objetoCompra':f'Teste {num}', 'dataAtualizacaoGlobal':'2025-01-01T15:00:00',**kwargs}

def page(rows, number=1, total=None, size=10):
    total=len(rows) if total is None else total
    p=(total+size-1)//size
    return 200,json.dumps(dict(data=rows,totalRegistros=total,totalPaginas=p,numeroPagina=number)).encode()

class Incremental(unittest.TestCase):
    def setUp(self):
        self.tmp=TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.db=Path(self.tmp.name)/'test.sqlite'
        self.d1=date(2025,1,1)
        self.d2=date(2025,1,2)
        self.d3=date(2025,1,3)

    def query(self,sql):
        with closing(sqlite3.connect(self.db)) as d:
            return d.execute(sql).fetchall()

    def go(self, first=None, last=None, fetch=None, **opts):
        return collect(self.db,first,last or self.d1,uf='DF',page_size=10,fetch=fetch,today=date(2025,1,10),**opts)

    def test_round_trip_and_observations(self):
        rows=[dto(i) for i in range(1,12)]
        def f(url):
            q=parse_qs(urlsplit(url).query)
            self.assertEqual(q['uf'],['DF'])
            self.assertEqual(q['dataInicial'],['20250101'])
            n=int(q['pagina'][0])
            return page(rows[:10] if n==1 else rows[10:],n,11)
        self.assertEqual(self.go(self.d1,fetch=f)['versoes_novas'],11)
        self.assertEqual(self.go(fetch=f)['versoes_novas'],0)
        self.assertEqual(self.query('SELECT COUNT(*) FROM observacoes'),[(22,)])
        for body,sha,url in self.query('SELECT corpo_zlib,sha256,url FROM paginas'):
            self.assertEqual(hashlib.sha256(zlib.decompress(body)).hexdigest(),sha)
            self.assertTrue(url.startswith('https://pncp.gov.br/'))
        self.assertEqual(self.query('SELECT ate FROM checkpoint'),[('2025-01-01',)])

    def test_partial_rolls_back_everything(self):
        self.go(self.d1,fetch=lambda u:page([dto(1)]))
        def f(url):
            q=parse_qs(urlsplit(url).query)
            if q['dataInicial']==['20250102']: raise Erro('simular falha de rede')
            return page([dto(2)])
        with self.assertRaises(Erro):
            self.go(last=self.d2,fetch=f)
        self.assertEqual(self.query('SELECT ate FROM checkpoint'),[('2025-01-01',)])
        self.assertEqual(self.query('SELECT count(*) FROM versoes'),[(1,)])
        self.assertEqual(self.query('SELECT count(*) FROM execucoes'),[(1,)])

    def test_empty_204_is_audited(self):
        self.go(self.d1,fetch=lambda u:(204,b''))
        self.assertEqual(self.query('SELECT http_status FROM paginas'),[(204,)])
        self.assertEqual(self.query('SELECT count(*) FROM versoes'),[(0,)])

    def test_duplicate_moving_pages_do_not_checkpoint(self):
        rows=[dto(i) for i in range(1,11)]
        def f(url):
            n=int(parse_qs(urlsplit(url).query)['pagina'][0])
            return page(rows if n==1 else [rows[0]],n,11)
        with self.assertRaisesRegex(Erro,'repetido'):
            self.go(self.d1,fetch=f)
        self.assertEqual(self.query('SELECT count(*) FROM checkpoint'),[(0,)])
        self.assertEqual(self.query('SELECT count(*) FROM paginas'),[(0,)])

    def test_budget_exhaustion_does_not_checkpoint(self):
        with self.assertRaisesRegex(Erro,'páginas'):
            self.go(self.d1,fetch=lambda u:page([dto(i) for i in range(1,11)],1,100),max_pages=2)
        self.assertEqual(self.query('SELECT count(*) FROM checkpoint'),[(0,)])

    def test_bad_schema_does_not_checkpoint(self):
        with self.assertRaisesRegex(Erro,'JSON'):
            self.go(self.d1,fetch=lambda u:(200,b'{"data": []}'))
        self.assertEqual(self.query('SELECT count(*) FROM checkpoint'),[(0,)])

    def test_overlap_and_retification(self):
        self.go(self.d1,fetch=lambda u:page([dto(1)]))
        days=[]
        revised=dto(1)
        revised['objetoCompra']='Retificado'
        def f(url):
            q=parse_qs(urlsplit(url).query)
            days.append(q['dataInicial'][0])
            if q['dataInicial']==['20250101']: return page([revised])
            return (204,b'')
        self.assertEqual(self.go(last=self.d2,fetch=f)['versoes_novas'],1)
        self.assertEqual(days,['20250101','20250102'])
        self.assertEqual(self.query('SELECT count(*) FROM versoes'),[(2,)])
        self.assertEqual(self.query('SELECT ate FROM checkpoint'),[('2025-01-02',)])

    def test_no_gaps_or_time_travel(self):
        self.go(self.d1,fetch=lambda u:(204,b''))
        with self.assertRaises(Erro):
            self.go(last=date(2025,1,8),fetch=lambda u:self.fail('no request'))
        with self.assertRaises(Erro):
            self.go(first=self.d3,last=self.d3,fetch=lambda u:self.fail('no request'))
        with self.assertRaises(Erro):
            self.go(last=date(2025,1,10),fetch=lambda u:self.fail('no request'))

if __name__=='__main__':
    unittest.main()
