"""Simulador retrospectivo, sem usar resultados como custo de fornecedor."""
from __future__ import annotations

import argparse
import csv
from collections import defaultdict
from datetime import date, timedelta
from decimal import Decimal, InvalidOperation, ROUND_DOWN, ROUND_HALF_UP
from hashlib import file_digest
from io import TextIOWrapper
from pathlib import Path
from tempfile import TemporaryDirectory
from zipfile import ZipFile
import duckdb

ROOT = Path(__file__).resolve().parent
CENT = Decimal('.01')
MARGIN = Decimal('.15')
RESERVE = Decimal('.10')
COMPONENTS = ('frete','tributos','embalagem','outros')
DECIMAL_COLS = dict(preco_hom='decimal(22,8)', qtd='decimal(22,8)', receita='decimal(22,2)',
  teto_unit='decimal(22,8)', teto_total='decimal(22,2)', teto_custo='decimal(22,2)',
  reserva='decimal(22,2)', lucro_alvo='decimal(22,2)', custo_produto='decimal(22,2)',
  custo_conhecido='decimal(22,2)', custo_total='decimal(22,2)', lucro='decimal(22,2)',
  margem_pct='decimal(18,4)', cotacao_unit='decimal(22,8)', **{k:'decimal(22,2)' for k in COMPONENTS})
KEYS = ('identidade','numero_item','sequencial')
QUOTE_FIELDS = (*KEYS,'data','validade','quantidade','preco_unit',*COMPONENTS,'equivalencia_verificada','fonte')
SOURCES = ('compra','compra_item','item_resultado')

def number(value, zero=False):
    try:
        x = Decimal(str(value))
        if x.is_finite() and (x >= 0 if zero else x > 0) and x < 10**14:
            return x
    except (InvalidOperation, ValueError):
        pass
    return None

def asday(value):
    try:
        return date.fromisoformat(str(value)[:10])
    except ValueError:
        return None

def cent(x):
    return x.quantize(CENT, rounding=ROUND_HALF_UP)

def escolher(entries, fechamento, quantidade):
    valid=[]
    for q in entries:
        d,v=asday(q.get('data')),asday(q.get('validade'))
        p=number(q.get('preco_unit'))
        if (d and v and fechamento-timedelta(days=90) <= d < fechamento <= v and
            p is not None and number(q.get('quantidade')) == quantidade and
            str(q.get('equivalencia_verificada','')).strip().lower() == 'sim' and str(q.get('fonte','')).strip()):
            completed=sum(number(q.get(k),zero=True) is not None for k in COMPONENTS)
            valid.append((-completed,-d.toordinal(),p,str(q['fonte']),q))
    return min(valid,key=lambda x:x[:4])[-1] if valid else None

def calcular(preco, quantidade, quote):
    p,q = number(preco),number(quantidade)
    if p is None or q is None:
        raise ValueError('Valor e quantidade homologados devem ser positivos.')
    raw = p*q
    r=cent(raw)
    out={k:None for k in DECIMAL_COLS}
    out.update(preco_hom=p,qtd=q,receita=r,teto_custo=(raw*(1-MARGIN)).quantize(CENT,rounding=ROUND_DOWN),
        teto_unit=(p*(1-MARGIN-RESERVE)).quantize(Decimal('.00000001'),rounding=ROUND_DOWN),
        teto_total=(raw*(1-MARGIN-RESERVE)).quantize(CENT,rounding=ROUND_DOWN),
        reserva=cent(raw*RESERVE),lucro_alvo=cent(raw*MARGIN),
        nivel='teto',faltam='cotação de produto, frete, tributos, embalagem e outros',
        cotacao_data=None,cotacao_fonte=None)
    if quote:
        unit=number(quote['preco_unit'])
        if unit is None:
            raise ValueError('Cotação deve ter preço unitário positivo.')
        product=unit*q
        extras={k:number(quote.get(k),zero=True) for k in COMPONENTS}
        missing=[k for k,v in extras.items() if v is None]
        known=cent(product+sum(v for v in extras.values() if v is not None))
        out.update({k:cent(v) if v is not None else None for k,v in extras.items()})
        out.update(cotacao_unit=unit,cotacao_data=asday(quote['data']),cotacao_fonte=quote['fonte'],
                   custo_produto=cent(product),custo_conhecido=known,
                   nivel='parcial' if missing else 'estimado',faltam=', '.join(missing))
        if not missing:
            profit=r-known
            out.update(custo_total=known,lucro=profit,margem_pct=profit*100/r if r else None)
    return out

def rows_zip(base, name):
    path=base/f'{name}_2026_11.csv.zip'
    with ZipFile(path) as z, z.open(f'{name}_2026_11.csv') as f:
        yield from csv.DictReader(TextIOWrapper(f,encoding='utf-8-sig',newline=''),delimiter=';')

def num_key(text):
    try: return int(text)
    except (ValueError,TypeError): return None

def additional(base):
    results=defaultdict(list)
    for r in rows_zip(base,'item_resultado'):
        if not r['data_cancelamento_pncp'] and r['situacao_compra_item_resultado_nome'].lower()=='informado':
            results[r['numero_controle_PNCP_compra'],num_key(r['numero_item_pncp'])].append(r)
    items={}
    for i in rows_zip(base,'compra_item'):
        if i['material_ou_servico']!='M': continue
        key=i['numero_controle_PNCP_compra'],num_key(i['numero_item_pncp'])
        if key not in results: continue
        updated=i['data_atualizacao_pncp']
        if key not in items or updated > items[key]['data_atualizacao_pncp']:
            items[key]=i
    ids={k[0] for k in items}
    buys={}
    for b in rows_zip(base,'compra'):
        ident=b['numero_controle_PNCP']
        if ident not in ids or b['contratacao_excluida'].strip().lower() in ('true','1'): continue
        if ident not in buys or b['data_atualizacao_pncp'] > buys[ident]['data_atualizacao_pncp']:
            buys[ident]=b
    for key,i in items.items():
        b=buys.get(key[0])
        if not b: continue
        for r in results[key]:
            if r['id_compra_item'] and i['id_compra_item'] and r['id_compra_item']!=i['id_compra_item']: continue
            yield (*key,num_key(r['sequencial_resultado']),i['descricao_detalhada'] or i['descricao_resumida'],
                i['unidade_medida'],b['objeto_compra'],b['modalidade_nome'],b['unidade_orgao_uf_sigla'],
                b['srp'].strip().lower()=='true',b['data_encerramento_proposta_pncp'],r['data_resultado_pncp'],
                r['valor_unitario_homologado'],r['quantidade_homologada'],'PNCP CSV novembro',
                num_key(i['numero_grupo']) or None)

def original(base):
    with duckdb.connect() as c:
        for n in ('resultados','compras','itens'):
            p=(base/f'{n}.parquet').as_posix().replace("'","''")
            c.execute(f"create view {n} as select * from read_parquet('{p}')")
        return c.execute("""
        select identidade,numero_item,r.sequencial_resultado,i.descricao,i.unidade,b.objeto,b.modalidade,b.uf_orgao,
               b.srp,b.data_encerramento_bruta,r.data_resultado,r.valor_unitario_homologado,
               r.quantidade_homologada,'ZIP 02/12',null
        from resultados r join itens i using(identidade,numero_item) join compras b using(identidade)
        where lower(trim(r.situacao_resultado))='informado' and i.material_ou_servico='M'
        """).fetchall()

def build(base,out,reference,extra=None,quotes=None):
    by_key=defaultdict(list)
    if quotes:
        with quotes.open(encoding='utf-8-sig',newline='') as f:
            reader=csv.DictReader(f,delimiter=';')
            if not set(QUOTE_FIELDS).issubset(reader.fieldnames or ()): raise ValueError('CSV de cotação sem colunas obrigatórias.')
            for q in reader:
                by_key[q['identidade'],num_key(q['numero_item']),num_key(q['sequencial'])].append(q)
    fields=dict(identidade='varchar',numero_item='bigint',sequencial='bigint',descricao='varchar',unidade='varchar',
        objeto='varchar',modalidade='varchar',uf='varchar',srp='boolean',encerramento='date',resultado='date',
        origem='varchar',grupo='bigint',nivel='varchar',faltam='varchar',cotacao_data='date',cotacao_fonte='varchar',
        **DECIMAL_COLS)
    if out.exists(): raise FileExistsError(out)
    data={}
    for seq in (original(base),additional(extra) if extra else ()):
        for r in seq:
            ident, item, result_id, desc, un, obj, modality, uf, srp, sd, rd, p, q, origin, group=r
            key=ident,item,result_id
            d,ra=asday(sd),asday(rd)
            pv,qv=number(p),number(q)
            if (key in data or not ident or item is None or result_id is None or not (pv and qv and un and d and ra)
                    or not (date(2021,1,1) <= d <= ra <= reference) or d >= reference
                    or pv*qv < CENT or pv*qv >= 10**18):
                continue
            metrics=calcular(p,q,escolher(by_key[key],d,qv))
            data[key]=dict(identidade=ident,numero_item=item,sequencial=result_id,descricao=desc,unidade=un,
                objeto=obj,modalidade=modality,uf=uf,srp=srp,encerramento=d,resultado=ra,origem=origin,grupo=group,**metrics)
    if not data: raise ValueError('Nenhum resultado válido no recorte.')
    with duckdb.connect(str(out)) as c:
        c.execute("create table casos (" + ",".join(f'{k} {v}' for k,v in fields.items())+", primary key (identidade,numero_item,sequencial))")
        with TemporaryDirectory() as directory:
            tmp=Path(directory)/'casos.csv'
            with tmp.open('w',encoding='utf-8',newline='') as handle:
                writer=csv.writer(handle)
                writer.writerows([r'\N' if row[k] is None else row[k] for k in fields] for row in data.values())
            path=tmp.as_posix().replace("'","''")
            c.execute(f"COPY casos FROM '{path}' (FORMAT CSV, HEADER FALSE, NULL '\\N')")
        c.execute('''create table resumo as select count(*) n, count(distinct identidade) compras,
          count(distinct (identidade,numero_item)) itens, min(encerramento) inicio, max(encerramento) fim,
          count(*) filter (where nivel='estimado') estimados, count(*) filter (where nivel='parcial') parciais,
          count(*) filter (where nivel='teto') tetos, count(*) filter (where origem='PNCP CSV novembro') complemento
          from casos''')
        c.execute('create table fontes (arquivo varchar, sha256 varchar)')
        paths=[base/f'{n}.parquet' for n in ('compras','itens','resultados')]
        if extra: paths.extend(extra/f'{n}_2026_11.csv.zip' for n in SOURCES)
        if quotes: paths.append(quotes)
        for path in paths:
            with path.open('rb') as f:
                c.execute('insert into fontes values (?,?)',[path.name,file_digest(f,'sha256').hexdigest()])
        c.execute('create table configuracao as select ?::date referencia',[reference])
        print(c.sql('from resumo').fetchall())

def main():
    a=argparse.ArgumentParser()
    a.add_argument('--fontes',type=Path,required=True)
    a.add_argument('--extra',type=Path)
    a.add_argument('--cotacoes',type=Path)
    a.add_argument('--saida',type=Path,default=ROOT/'historico.duckdb')
    a.add_argument('--data-base',type=date.fromisoformat,required=True)
    p=a.parse_args()
    build(p.fontes,p.saida,p.data_base,p.extra,p.cotacoes)

if __name__=='__main__':
    main()
