from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Thread
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import Request,urlopen
import json, sqlite3, unittest

import acervo_ui as a
import painel
from preparar_acervo import SCHEMA

class BuscaMultifonte(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp=TemporaryDirectory()
        cls.index=Path(cls.tmp.name)/'busca.sqlite'
        with closing(sqlite3.connect(cls.index)) as d:
            d.executescript(SCHEMA)
            for id, fonte, orgao, publicado, texto, url in [
                (1,'pncp','Universidade Federal','2026-07-29','Notebook 16GB com memória expansível <script>','https://pncp.gov.br/app/editais/17989386000109/2026/48'),
                (2,'tce_rs','Município de Exemplo','2025-04-03','Notebook com 16 GB de memória','javascript:alert(1)'),
                (3,'ba',None,None,'Cadeira de escritório','file:///C:/exemplo.pdf')]:
                d.execute("""insert into itens (id,registro_id,conjunto,fonte,
                  descricao,texto_busca,orgao,orgao_busca,publicado,unidade,url_registro,arquivo)
                  values (?,?,?,?,?,?,?,?,?,?,?,?)""",[id,str(id),'pncp' if fonte=='pncp' else 'fontes_abertas',fonte,
                              texto,a.normal(texto),orgao,a.normal(orgao or ''),publicado,'UN',url,'fixture.csv'])
            d.executemany('insert into meta values (?,?)',[(k,json.dumps(v)) for k,v in
                [('versao',1),('itens',3),('fontes',[['pncp',1],['tce_rs',1],['ba',1]])]])
            d.execute("insert into busca(busca) values ('rebuild')")
            d.commit()
        cls.server=painel.ThreadingHTTPServer(('127.0.0.1',0),painel.handler(Path('atender_real.duckdb').resolve(),cls.index))
        cls.thread=Thread(target=cls.server.serve_forever,daemon=True)
        cls.thread.start()
        cls.url=f'http://127.0.0.1:{cls.server.server_port}'

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown(); cls.server.server_close(); cls.thread.join(); cls.tmp.cleanup()

    def request(self,path,**params):
        url=self.url+path+('?' + urlencode(params) if params else '')
        try:
            with urlopen(url,timeout=8) as r:
                return r.status,r.read().decode('utf-8'),r.headers
        except HTTPError as err:
            return err.code,err.read().decode('utf-8'),err.headers

    def test_termos_e_unidades(self):
        status,html,headers=self.request('/acervo',q='NOTEbôok 16GB')
        self.assertEqual(status,200)
        self.assertEqual(html.count('data-acervo-item'),2)
        self.assertIn("form-action 'self'",headers['Content-Security-Policy'])
        self.assertIn('Explorar acervo',html)

    def test_filtros_combinados(self):
        status,html,_=self.request('/acervo',q='notebook 16 GB',orgao='UNIVERSIDÁDE',fonte='pncp',de='2026-01-01',ate='2026-12-31')
        self.assertEqual(status,200)
        self.assertEqual(html.count('data-acervo-item'),1)
        self.assertIn('Universidade Federal',html)

    def test_data_ausente_nao_entra_no_periodo(self):
        _,html,_=self.request('/acervo',q='cadeira',de='2024-01-01')
        self.assertIn('Nenhum item encontrado',html)

    def test_filtros_sem_termo_e_sem_resultados(self):
        status,html,_=self.request('/acervo',fonte='ba')
        self.assertEqual(status,200)
        self.assertEqual(html.count('data-acervo-item'),1)
        self.assertIn('Data não informada',html)
        self.assertIn('Nenhum item encontrado',self.request('/acervo',q='zzqqyyxx')[1])

    def test_ficha_origem_e_escape(self):
        status,html,_=self.request('/acervo/item',id='1',q='notebook')
        self.assertEqual(status,200)
        self.assertIn('https://pncp.gov.br/app/editais/17989386000109/2026/48',html)
        self.assertIn('&lt;script&gt;',html)
        self.assertNotIn('<script>',html)
        self.assertEqual(self.request('/acervo/item',id='999')[0],404)
        for row in ('2','3'):
            html=self.request('/acervo/item',id=row)[1]
            self.assertNotIn('javascript:',html)
            self.assertNotIn('file://',html)
            self.assertIn('não tem um link público',html)

    def test_entrada_invalida(self):
        self.assertEqual(self.request('/acervo',de='2026-14-01')[0],400)
        self.assertEqual(self.request('/acervo',p='51')[0],400)
        self.assertEqual(self.request('/acervo',q='""---')[0],400)
        self.assertEqual(self.request('/acervo/item',id='-1')[0],400)
        self.assertIn('"notebook" AND "or" AND "cadeira"', a.consulta('notebook OR cadeira'))

    def test_indisponibilidade_e_telas_preservadas(self):
        status,_,headers=self.request('/atender-hoje')
        self.assertEqual(status,200)
        self.assertIn("form-action 'none'",headers['Content-Security-Policy'])
        self.assertEqual(a.render(self.index.with_suffix('.missing'),'/acervo',{},painel,{})[0],503)
        rq=Request(self.url+'/acervo',headers={'Host':'exemplo.com'})
        with self.assertRaises(HTTPError) as e:
            urlopen(rq,timeout=5)
        self.assertEqual(e.exception.code,403)

    def test_permite_apenas_enderecos_sensiveis_ao_contexto(self):
        for url in ('http://127.0.0.1','https://portal.local','http://login@portal.gov.br',
                    'http://portal.gov.br:9000','https://portal.gov.br\\evil.com','//portal.gov.br',
                    'http://127.1','http://localhost.localhost','http://169.254.169.254'):
            self.assertIsNone(a.url_segura(url))
        self.assertEqual(a.url_segura('https://publico.gov.br/arquivo'),'https://publico.gov.br/arquivo')

if __name__=='__main__':
    unittest.main()
