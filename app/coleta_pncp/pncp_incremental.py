"""Sillo: coleta incremental de contratações da API pública de consulta PNCP."""
from __future__ import annotations

import argparse
from contextlib import closing
from datetime import date, datetime, timedelta, timezone
import hashlib
import json
from pathlib import Path
import re
import sqlite3
import sys
import time
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import HTTPRedirectHandler, Request, build_opener
from uuid import uuid4
import zlib

ENDPOINT = 'https://pncp.gov.br/api/consulta/v1/contratacoes/atualizacao'
MAX_BYTES = 8 * 1024 * 1024
BRASILIA = timezone(timedelta(hours=-3))
UFS = set('AC AL AP AM BA CE DF ES GO MA MT MS MG PA PB PR PE PI RJ RN RS RO RR SC SP SE TO'.split())
CONTROL = re.compile(r'[0-9]{14}-1-[0-9]{1,12}/[0-9]{4}')
SCHEMA = """
CREATE TABLE IF NOT EXISTS checkpoint(escopo TEXT PRIMARY KEY, comeco TEXT NOT NULL, ate TEXT NOT NULL, verificado_utc TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS execucoes(id TEXT PRIMARY KEY, escopo TEXT NOT NULL, inicio TEXT NOT NULL, fim TEXT NOT NULL, gravado_utc TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS paginas(execucao TEXT NOT NULL REFERENCES execucoes(id), dia TEXT NOT NULL,
 pagina INTEGER NOT NULL, url TEXT NOT NULL, obtido_utc TEXT NOT NULL, http_status INTEGER NOT NULL,
 sha256 TEXT NOT NULL, corpo_zlib BLOB NOT NULL, PRIMARY KEY(execucao,dia,pagina));
CREATE TABLE IF NOT EXISTS versoes(controle TEXT NOT NULL, sha256 TEXT NOT NULL, corpo_json TEXT NOT NULL,
 atualizado_na_fonte TEXT, PRIMARY KEY(controle,sha256));
CREATE TABLE IF NOT EXISTS observacoes(execucao TEXT NOT NULL, dia TEXT NOT NULL, pagina INTEGER NOT NULL,
 linha INTEGER NOT NULL, controle TEXT NOT NULL, sha256 TEXT NOT NULL, PRIMARY KEY(execucao,dia,pagina,linha),
 FOREIGN KEY(execucao,dia,pagina) REFERENCES paginas(execucao,dia,pagina),
 FOREIGN KEY(controle,sha256) REFERENCES versoes(controle,sha256));
"""

class Erro(RuntimeError):
    pass

def utcnow():
    return datetime.now(timezone.utc).isoformat(timespec='seconds')

def digest(body):
    return hashlib.sha256(body).hexdigest()

def canonical(row):
    return json.dumps(row,sort_keys=True,ensure_ascii=False,separators=(',',':'),allow_nan=False)

class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self,*args,**kwargs):
        return None

class Client:
    def __init__(self, hold=None):
        self.open=build_opener(NoRedirect)
        self.last=0.0
        self.hold=hold

    def get(self, url):
        assert url.startswith(ENDPOINT+'?')
        for attempt in range(3):
            if self.hold is not None and self.hold.exists():
                raise Erro('Coleta pausada pelo arquivo de bloqueio.')
            time.sleep(max(0,1-(time.monotonic()-self.last)))
            self.last=time.monotonic()
            try:
                with self.open.open(Request(url,headers={'User-Agent':'Sillo/0.1 (consulta publica incremental)',
                    'Accept':'application/json'}),timeout=18) as response:
                    if response.status not in (200,204):
                        raise Erro(f'HTTP {response.status} inesperado.')
                    body=response.read(MAX_BYTES+1)
                    if len(body)>MAX_BYTES:
                        raise Erro('Resposta excedeu o limite de 8 MiB.')
                    return response.status,body
            except HTTPError as exc:
                with exc:
                    if exc.code not in (429,500,502,503,504) or attempt==2:
                        raise Erro(f'API retornou HTTP {exc.code}.') from None
                    ra=exc.headers.get('Retry-After','')
                    if ra and (not ra.isdecimal() or int(ra)>12):
                        raise Erro(f'API pediu aguardar (HTTP {exc.code}); tente em outro ciclo.') from None
                    time.sleep(max(2**attempt,int(ra or 0)))
            except (URLError,TimeoutError):
                if attempt==2:
                    raise Erro('Não foi possível concluir a leitura da API.') from None
                time.sleep(2**attempt)

def fetch_day(db,fetch,run,day,modality,uf,size,page_cap,budget):
    ymd=day.strftime('%Y%m%d')
    iso=day.isoformat()
    expected=None
    seen=set()
    for page in range(1,page_cap+1):
        if budget[0]<=0:
            raise Erro('Limite de páginas por execução atingido; checkpoint preservado.')
        budget[0]-=1
        params=dict(dataInicial=ymd,dataFinal=ymd,codigoModalidadeContratacao=modality,pagina=page,tamanhoPagina=size)
        if uf:
            params['uf']=uf
        url=ENDPOINT+'?'+urlencode(params)
        status,body=fetch(url)
        if status not in (200,204) or not isinstance(body,bytes) or len(body)>MAX_BYTES:
            raise Erro('Resposta fora do contrato esperado.')
        if status==204:
            if page!=1 or body.strip():
                raise Erro('204 fora de uma consulta inicial vazia.')
            rows=[]
            np,nr=0,0
        else:
            try:
                data=json.loads(body)
                rows=data['data']
                np,nr,idx=(data[k] for k in ('totalPaginas','totalRegistros','numeroPagina'))
                if (not isinstance(rows,list) or any(type(x) is not int for x in (np,nr,idx))
                    or np<0 or nr<0 or idx!=page or np!=(nr+size-1)//size
                    or len(rows)!=max(0,min(size,nr-(page-1)*size))):
                    raise ValueError
            except (UnicodeError,ValueError,KeyError,TypeError):
                raise Erro(f'JSON ou paginação inválida em {iso}, página {page}.') from None
        if expected is None:
            expected=(np,nr)
            if np>page_cap or np>budget[0]+1:
                raise Erro(f'{iso} exige {np} páginas; reduza o escopo por UF ou aumente os limites permitidos.')
        elif expected!=(np,nr):
            raise Erro(f'Paginação mudou durante a leitura de {iso}; refaça o ciclo.')
        db.execute('INSERT INTO paginas VALUES(?,?,?,?,?,?,?,?)',
                   (run,iso,page,url,utcnow(),status,digest(body),zlib.compress(body,3)))
        for pos,row in enumerate(rows,1):
            control=row.get('numeroControlePNCP') if isinstance(row,dict) else None
            if not isinstance(control,str) or CONTROL.fullmatch(control) is None or control in seen:
                raise Erro(f'Controle PNCP inválido ou repetido em {iso}, página {page}; refaça o ciclo.')
            if row.get('modalidadeId',modality)!=modality:
                raise Erro('Modalidade divergente na resposta.')
            seen.add(control)
            try:
                payload=canonical(row)
            except (ValueError,TypeError):
                raise Erro(f'Valor JSON inválido em {iso}, página {page}.') from None
            rh=digest(payload.encode('utf-8'))
            updated=row.get('dataAtualizacaoGlobal')
            db.execute('INSERT OR IGNORE INTO versoes VALUES(?,?,?,?)',
                       (control,rh,payload,updated if isinstance(updated,str) else None))
            db.execute('INSERT INTO observacoes VALUES(?,?,?,?,?,?)',(run,iso,page,pos,control,rh))
        if page>=np:
            return len(seen)

def collect(path, start, through, modality=6, uf=None, *, page_size=50, max_pages=8,
            max_requests=18, overlap=1, fetch=None, hold=None, today=None):
    today=today or datetime.now(BRASILIA).date()
    if not 1<=modality<=99 or (uf is not None and uf not in UFS):
        raise Erro('Modalidade ou UF inválida.')
    if not 10<=page_size<=50 or not 1<=max_pages<=25 or not 1<=max_requests<=30 or not 0<=overlap<=2:
        raise Erro('Limites inválidos; use --help.')
    if through>=today:
        raise Erro('Use somente dias fechados no horário de Brasília.')
    scope=f'modalidade={modality};uf={uf or "*"}'
    fetch=fetch or Client(hold).get
    with closing(sqlite3.connect(path,timeout=1,isolation_level=None)) as db:
        db.execute('PRAGMA foreign_keys=ON')
        db.executescript(SCHEMA)
        db.execute('BEGIN IMMEDIATE')
        try:
            prior=db.execute('SELECT comeco,ate FROM checkpoint WHERE escopo=?',(scope,)).fetchone()
            if prior:
                origin,previous=map(date.fromisoformat,prior)
                if start is not None and start!=origin:
                    raise Erro('Início histórico diferente do checkpoint deste escopo.')
                first=max(origin,previous+timedelta(days=1-overlap))
                if through<previous:
                    raise Erro('Fim anterior ao checkpoint; use um banco separado para retroagir.')
            else:
                if start is None:
                    raise Erro('Primeira execução deste escopo requer --inicio.')
                origin=first=start
                previous=None
            if through<first:
                db.execute('ROLLBACK')
                return {'estado':'sem_janela','escopo':scope,'checkpoint':previous.isoformat() if previous else None}
            if (through-first).days>=3:
                raise Erro('Priorize até 3 dias por ciclo, sem pular intervalos.')
            before=db.execute('SELECT COUNT(*) FROM versoes').fetchone()[0]
            run=uuid4().hex
            stamped=utcnow()
            db.execute('INSERT INTO execucoes VALUES(?,?,?,?,?)',
                       (run,scope,first.isoformat(),through.isoformat(),stamped))
            remaining=[max_requests]
            total=0
            day=first
            while day<=through:
                total+=fetch_day(db,fetch,run,day,modality,uf,page_size,max_pages,remaining)
                day+=timedelta(days=1)
            after=db.execute('SELECT COUNT(*) FROM versoes').fetchone()[0]
            db.execute('INSERT INTO checkpoint VALUES(?,?,?,?) ON CONFLICT(escopo) DO UPDATE SET ate=excluded.ate,verificado_utc=excluded.verificado_utc',
                       (scope,origin.isoformat(),through.isoformat(),utcnow()))
            db.execute('COMMIT')
            return {'estado':'concluido','escopo':scope,'inicio':first.isoformat(),'checkpoint':through.isoformat(),
                    'paginas':max_requests-remaining[0],'observacoes':total,'versoes_novas':after-before,
                    'execucao':run}
        except BaseException:
            db.execute('ROLLBACK')
            raise

def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--db',type=Path,required=True,help='SQLite dedicado ao coletor de sandbox')
    parser.add_argument('--inicio',type=date.fromisoformat,help='Primeira data, AAAA-MM-DD')
    parser.add_argument('--ate',type=date.fromisoformat,required=True,help='Último dia fechado deste ciclo')
    parser.add_argument('--modalidade',type=int,default=6)
    parser.add_argument('--uf',choices=sorted(UFS))
    parser.add_argument('--tamanho-pagina',type=int,default=50)
    parser.add_argument('--limite-paginas-dia',type=int,default=8,metavar='1..25')
    parser.add_argument('--limite-paginas-ciclo',type=int,default=18,metavar='1..30')
    parser.add_argument('--sobreposicao',type=int,default=1,metavar='0..2')
    parser.add_argument('--pausa',type=Path)
    args=parser.parse_args()
    try:
        answer=collect(args.db,args.inicio,args.ate,args.modalidade,args.uf,
                       page_size=args.tamanho_pagina,max_pages=args.limite_paginas_dia,
                       max_requests=args.limite_paginas_ciclo,overlap=args.sobreposicao,hold=args.pausa)
    except (Erro,sqlite3.Error,OSError) as exc:
        print(json.dumps({'estado':'interrompido','motivo':str(exc)},ensure_ascii=False),file=sys.stderr)
        return 1
    print(json.dumps(answer,ensure_ascii=False))
    return 0

if __name__=='__main__':
    raise SystemExit(main())
