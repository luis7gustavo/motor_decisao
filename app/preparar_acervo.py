"""Gera índice FTS5 da Busca Multifonte, sem alterar a base normalizada."""
from pathlib import Path
import argparse, json, os, sqlite3
from contextlib import closing
import duckdb

VERSION = 1
SCHEMA = """
create table itens(id integer primary key, registro_id text not null, conjunto text not null,
 fonte text not null, descricao text not null, texto_busca text not null,
 orgao text, orgao_busca text, publicado text, unidade text, quantidade text,
 compra_origem text, controle_pncp text, numero_item integer, fonte_id text,
 url_registro text, url_compra text, arquivo text, linha integer, sha256 text);
create virtual table busca using fts5(texto_busca, content='itens', content_rowid='id',
 tokenize='unicode61 remove_diacritics 2', detail=full);
create table meta(k text primary key,v text not null);
"""
SQL = r"""
with pais as (
 select fonte,compra_id_origem,orgao,dia_publicacao,url_origem
 from licitacoes_unificadas where compra_id_origem is not null
), linhas as (
 select r.registro_id,r.conjunto,r.fonte,r.descricao,
   regexp_replace(lower(strip_accents(r.descricao)), '([0-9])\s*(gb|tb|mb|mm|cm|mhz|ghz)\b','\1 \2','g') texto_busca,
   coalesce(p.orgao,r.orgao) orgao, lower(strip_accents(coalesce(p.orgao,r.orgao,''))) orgao_busca,
   cast(coalesce(p.dia_publicacao,r.dia_publicacao) as varchar) publicado,
   r.unidade,cast(r.quantidade as varchar) quantidade,r.compra_id_origem,r.controle_pncp,
   r.numero_item,r.fonte_id,r.url_origem,p.url_origem url_compra,
   regexp_extract(replace(r.arquivo_origem,chr(92),'/'),'[^/]+$') arquivo,
   r.linha_origem,r.sha256_origem
 from registros_integrados r left join pais p
   on r.fonte=p.fonte and r.compra_id_origem=p.compra_id_origem
 where r.tipo='item' and r.descricao is not null
) select * from linhas
"""
def build(base, target):
    base=base.resolve(strict=True)
    target=target.resolve()
    stage=target.with_suffix('.staging.sqlite')
    if target.exists() or stage.exists():
        raise FileExistsError('Use outro nome; o índice existente não será sobrescrito.')
    with closing(sqlite3.connect(stage)) as dest, duckdb.connect(str(base),read_only=True) as src:
        dest.execute('pragma journal_mode=DELETE')
        dest.execute('pragma synchronous=NORMAL')
        dest.execute('pragma cache_size=-80000')
        src.execute("set memory_limit='1600MB'; set threads=3")
        dest.executescript(SCHEMA)
        audit=json.loads(src.execute('select relatorio from auditoria').fetchone()[0])
        cur=src.execute(SQL)
        count=0
        sql="insert into itens values (NULL,"+','.join(['?']*19)+")"
        while data:=cur.fetchmany(12000):
            dest.executemany(sql,data)
            count+=len(data)
            if (count//120000)!=((count-len(data))//120000):
                dest.commit()
            if (count//600000)!=((count-len(data))//600000):
                print(f'{count} itens preparados',flush=True)
        assert count==audit['itens_com_descricao'], (count,audit['itens_com_descricao'])
        dest.commit()
        print(f'{count} itens preparados. Gerando índice textual...',flush=True)
        dest.execute("insert into busca(busca) values ('rebuild')")
        dest.execute("create index itens_fonte_data on itens(fonte,publicado)")
        sources=dest.execute("select fonte,count(*) from itens group by fonte order by 1").fetchall()
        for k,v in {'versao':VERSION,'itens':count,'fontes':sources,'snapshot':audit.get('snapshot_pncp'),
                    'coleta_pncp':audit.get('coleta_pncp')}.items():
            dest.execute('insert into meta values (?,?)',[k,json.dumps(v,ensure_ascii=False)])
        assert dest.execute("select count(*) from busca where busca match 'mouse'").fetchone()[0]>0
        dest.commit()
    os.rename(stage,target)
    print('PRONTO',target.name,count,flush=True)

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--base',type=Path,required=True)
    p.add_argument('--saida',type=Path,required=True)
    a=p.parse_args()
    build(a.base,a.saida)
if __name__=='__main__':
    main()
