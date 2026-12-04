"""Build immutable calculated snapshot, no network or input to dashboard."""
from __future__ import annotations
import argparse, csv, hashlib, json, shutil, uuid
from decimal import Decimal
from datetime import datetime, date
from pathlib import Path
from zipfile import ZipFile
import duckdb

HERE=Path(__file__).resolve().parent
INPUTS={'compras':'dados/nuvem/contratacoes.parquet','itens':'dados/nuvem/itens.parquet',
        'resultados':'dados/nuvem/resultados.parquet',
        'catmat':'dados/analises/preco_referencia_catmat.parquet',
        'homcat':'dados/analises/preco_homologado_catmat.parquet',
        'manifesto':'dados/nuvem/MANIFESTO.json'}
META_VERSION='2026-12-03.v2'
DESPESAS=10
MARGEM=15
RESERVA_RATE=Decimal(DESPESAS)/100
MARGEM_RATE=Decimal(MARGEM)/100
TETO_RATE=1-RESERVA_RATE-MARGEM_RATE
CAP_RATE=1-MARGEM_RATE
def esc(p):
    return "'"+str(p).replace("\\","/").replace("'","''")+"'"
def digest(p):
    with p.open('rb') as f: return hashlib.file_digest(f,'sha256').hexdigest()
def ingest(z,folder):
    folder.mkdir(exist_ok=True)
    with ZipFile(z) as inp:
        for name, rel in INPUTS.items():
            target=folder/(name+Path(rel).suffix)
            info=inp.getinfo('pi-ribeiro-sillo/'+rel)
            if info.file_size>150_000_000: raise ValueError('Entrada acima de 150 MB')
            with inp.open(info) as f, target.open('wb') as g: shutil.copyfileobj(f,g)
def make(zip_path, day, dest, export):
    folder=dest.parent/'fontes_processadas'
    ingest(zip_path,folder)
    current_manifest=json.loads((folder/'manifesto.json').read_text(encoding='utf-8-sig'))
    if dest.exists(): raise FileExistsError('Use um destino novo para preservar o cálculo anterior.')
    tmp=dest.with_suffix('.'+uuid.uuid4().hex[:8]+'.staging.duckdb')
    if tmp.exists(): raise FileExistsError('Existe uma execução incompleta; use outro destino.')
    con=duckdb.connect(str(tmp))
    con.execute("set threads=4; set memory_limit='1200MB';")
    orig={}
    try:
        for name, rel in INPUTS.items():
            p=folder/(name+Path(rel).suffix)
            orig[name]={'arquivo':rel,'sha256':digest(p)}
            if p.suffix=='.parquet':
                con.execute(f"create view s_{name} as select * from read_parquet({esc(p)})")
        for kind, key in [('compras','contratacoes'),('itens','itens'),('resultados','resultados')]:
            n=con.execute('select count(*) from s_'+kind).fetchone()[0]
            assert n==int(current_manifest[key]), (kind,n,current_manifest.get(key))
        for kind, keys in [('compras','identidade'),('itens','identidade, numero_item'),
                           ('catmat','codigo_catalogo, unidade_norm'),('homcat','codigo_catalogo, unidade_norm')]:
            n=con.execute(f'select count(*) from (select {keys} from s_{kind} group by {keys} having count(*)>1)').fetchone()[0]
            assert n==0, (kind,'duplicados',n)
        missing=con.execute("select count(*) from s_itens i anti join s_compras c using(identidade)").fetchone()[0]
        assert missing==0,('itens sem compra',missing)
        orphan_results=con.execute('select count(*) from s_resultados r anti join s_itens i using(identidade,numero_item)').fetchone()[0]
        con.execute(f"""
        create table ficha_item as
        with publicos as (
          select identidade,numero_item,
             count(*) as n_res,
             count(*) filter(where isfinite(valor_unitario_homologado) and valor_unitario_homologado>0) as n_preco_res,
             round(median(valor_unitario_homologado) filter(where isfinite(valor_unitario_homologado) and valor_unitario_homologado>0),2) as mediana_resultados
          from s_resultados group by 1,2
        ), base as (
          select i.identidade,i.numero_item,i.descricao,i.material_ou_servico,i.unidade,
            case when isfinite(i.quantidade) and i.quantidade>0 then try_cast(i.quantidade as decimal(30,6)) end as qtd,
            case when not coalesce(i.orcamento_sigiloso,false) and isfinite(i.valor_unitario_estimado) and i.valor_unitario_estimado>0
                then try_cast(i.valor_unitario_estimado as decimal(30,6)) end as estim_unit,
            i.codigo_catalogo, i.tipo_beneficio, i.criterio_julgamento, i.situacao_item, i.orcamento_sigiloso,
            case when r.confiavel and r.licitacoes>=3 and isfinite(r.mediana) and r.mediana>0 then round(r.mediana,2) end as catmat_m,
            case when r.confiavel and r.licitacoes>=3 and isfinite(r.mediana) and r.mediana>0 then r.licitacoes end as catmat_n,
            case when h.licitacoes>=3 and isfinite(h.mediana_homologada) and h.mediana_homologada>0 then round(h.mediana_homologada,2) end as hom_comp_unit,
            case when h.licitacoes>=3 and isfinite(h.mediana_homologada) and h.mediana_homologada>0 then h.licitacoes end as hom_comp_n,
            coalesce(p.n_res,0) n_res, coalesce(p.n_preco_res,0) n_preco_res, p.mediana_resultados
          from s_itens i
          left join s_catmat r on i.material_ou_servico='M' and i.codigo_catalogo=r.codigo_catalogo and lower(trim(i.unidade))=r.unidade_norm
          left join s_homcat h on i.material_ou_servico='M' and i.codigo_catalogo=h.codigo_catalogo and lower(trim(i.unidade))=h.unidade_norm
          left join publicos p on p.identidade=i.identidade and p.numero_item=i.numero_item
        ), alvo as (
          select *,
            round(qtd*estim_unit,2) subtotal_estim,
            case when material_ou_servico='M' and qtd>0 and estim_unit>0 then least(estim_unit,coalesce(try_cast(hom_comp_unit as decimal(30,6)),estim_unit)) end as alvo_unit
          from base
        )
        select *,
          case when estim_unit>0 and catmat_m>0 then round(100*(estim_unit/catmat_m-1),2) end as desvio_ref_catmat_pct,
          case when estim_unit>0 and mediana_resultados>0 then round(100*(1-mediana_resultados/estim_unit),2) end as desvio_homologado_pct,
          round(qtd*alvo_unit,2) as alvo_total,
          round(alvo_unit*{TETO_RATE},2) as teto_unit,
          round(qtd*alvo_unit*{TETO_RATE},2) as teto_total,
          round(qtd*alvo_unit*{RESERVA_RATE},2) as reserva_despesas,
          round(qtd*alvo_unit*{MARGEM_RATE},2) as lucro_alvo,
          round(qtd*alvo_unit*{CAP_RATE},2) as capital_no_teto,
          case when qtd*alvo_unit>0 and round(qtd*alvo_unit*{CAP_RATE},2)>0 then
             round(100*round(qtd*alvo_unit*{MARGEM_RATE},2)/round(qtd*alvo_unit*{CAP_RATE},2),2)
          end as roi_no_teto_pct
        from alvo order by identidade, numero_item
        """)
        con.execute(f"""
        create table painel as
        with item_metrics as (
            select identidade,count(*) as n_itens,
              count(*) filter(where material_ou_servico='M') as n_material,
              count(*) filter(where material_ou_servico='S') as n_servico,
              count(*) filter(where tipo_beneficio in ('Participação exclusiva para ME/EPP','Cota reservada para ME/EPP')) as n_me_epp,
              count(*) filter(where subtotal_estim is not null) as n_itens_com_estimativa,
              count(*) filter(where orcamento_sigiloso) as n_sigiloso,
              count(*) filter(where catmat_m is not null) as n_catmat,
              count(*) filter(where hom_comp_unit is not null) as n_hom_comp,
              sum(n_res)::bigint as n_resultados,
              count(*) filter(where n_preco_res>0) as n_itens_com_resultados,
              count(*) filter(where teto_total is not null) as n_cenarios,
              sum(subtotal_estim) subtotal_estim_observado
            from ficha_item group by 1
        ), base as (
            select c.identidade,c.objeto,c.modalidade,c.situacao,c.orgao,c.uf_orgao,c.municipio_orgao,c.data_publicacao_bruta,
               c.data_abertura_bruta,c.data_encerramento_bruta,
               try_cast(substr(c.data_encerramento_bruta,1,10) as date) as dia_encerramento,
               try_cast(substr(c.data_abertura_bruta,1,10) as date) as dia_abertura,
               c.n_itens_esperados,c.recursos_completos,c.dia_parcial,c.srp,
               case when isfinite(c.valor_total_estimado) and c.valor_total_estimado>0
                    then try_cast(c.valor_total_estimado as decimal(30,2)) end as valor_pncp,
               m.* exclude(identidade)
            from s_compras c join item_metrics m using(identidade)
        ), calc as (
          select *, datediff('day',date '{day}',dia_encerramento) as dias,
            round(100.0*n_material/nullif(n_itens,0),2) as materiais_pct,
            round(100.0*n_me_epp/nullif(n_itens,0),2) as meepp_pct,
            round(100.0*n_itens_com_estimativa/nullif(n_itens,0),2) as cobertura_preco_pct,
            round(100.0*n_catmat/nullif(n_material,0),2) as cobertura_catmat_pct,
            case when n_itens_esperados>0 and n_itens=n_itens_esperados then 100.00 end as cobertura_contagem_observada_pct,
            case when n_itens_esperados>0 and n_itens=n_itens_esperados and n_itens_com_estimativa=n_itens
                 then subtotal_estim_observado end as soma_integral_itens_no_snapshot
          from base
        ), classe as (
          select *,
            case
            when lower(trim(situacao)) in ('suspensa','revogada','anulada','cancelada','deserta','fracassada') then 'restrita'
            when situacao is null or lower(trim(situacao)) <> 'divulgada no pncp' then 'incerto'
            when dias is null or (dia_abertura is not null and dia_abertura>dia_encerramento) then 'incerto'
            when dias<0 then 'encerrada'
            when dias=0 then 'hoje'
            when dias>90 then 'atipico'
            when dia_abertura>date '{day}' then 'futura'
            when dias<=30 then 'proxima'
            else 'janela'
            end as grupo
          from calc
        )
        select *, cast(round(
            35*(n_material::double/nullif(n_itens,0))
            +25*(n_itens_com_estimativa::double/nullif(n_itens,0))
            +20*(n_catmat::double/greatest(n_material,1))
            +10*case when n_itens_esperados>0 and n_itens=n_itens_esperados then 1 else 0 end
            +10*case when valor_pncp is not null then 1 else 0 end,0) as integer) as escore
        from classe order by grupo,dias,escore desc,identidade
        """)
        tall=con.execute('''select count(*),sum(n_itens),sum(n_material),sum(n_me_epp),sum(n_catmat),
                     sum(n_cenarios),sum(n_resultados),count(*) filter(where recursos_completos),
                     count(*) filter(where soma_integral_itens_no_snapshot is not null),
                     count(*) filter(where n_cenarios>0),
                     count(*) filter(where grupo='proxima' and n_material>0) from painel''').fetchone()
        assert tall[0]==current_manifest['contratacoes'] and tall[1]==current_manifest['itens'] and tall[6]+orphan_results==current_manifest['resultados'],tall
        groups={g:n for g,n in con.execute('select grupo,count(*) from painel group by 1').fetchall()}
        keys=['compras','itens','materiais','me_epp','catmat','cenarios','resultados','recursos_completos',
              'compras_todos_itens_precificados','compras_com_cenario','prioridade']
        data=dict(zip(keys,tall))
        data.update({'zip':zip_path.name,'zip_sha256':digest(zip_path),'fontes':orig,
                     'versao':META_VERSION,'referencia_civil':str(day),'manifesto':current_manifest,
                     'grupos':groups,'despesas_pct':DESPESAS,'margem_alvo_pct':MARGEM,
                     'cotacoes_confirmadas':0,'viabilidade_confirmada':0,'resultados_sem_item':orphan_results,'resultados_zip':current_manifest['resultados']})
        con.execute('create table metadados as select ?::varchar as json',[json.dumps(data,ensure_ascii=False)])
        for name in INPUTS:
            if name!='manifesto': con.execute('drop view s_'+name)
        con.execute("checkpoint")
        current=con.execute("""
            select identidade as controle_pncp,
                 case when regexp_matches(objeto, '^[[:space:]]*[=+@-]') then chr(39)||objeto else objeto end as objeto,
                 case when regexp_matches(orgao, '^[[:space:]]*[=+@-]') then chr(39)||orgao else orgao end as orgao,
                 uf_orgao,dia_encerramento as encerramento_informado,
                 dias as dias_civis, escore as prioridade_informacional,n_itens,n_material,n_me_epp,
                 cobertura_preco_pct,cobertura_catmat_pct,valor_pncp,n_cenarios,
                 'Não confirmada: sem cotação atual e revisão do edital' as viabilidade
            from painel where grupo='proxima' and n_material>0 order by escoRe desc,dias,identidade
        """)
        with export.open('w',encoding='utf-8-sig',newline='') as f:
            writer=csv.writer(f,delimiter=';')
            writer.writerow([column[0] for column in current.description])
            while batch:=current.fetchmany(1000): writer.writerows(batch)
    finally: con.close()
    tmp.replace(dest)
    (dest.parent/'resumo_atender_real.json').write_text(json.dumps(data,ensure_ascii=False,indent=2),encoding='utf-8')
    print(json.dumps(data,ensure_ascii=False,indent=2))
if __name__=='__main__':
    p=argparse.ArgumentParser()
    p.add_argument('zip',type=Path)
    p.add_argument('--data-base',default=date.today().isoformat(),type=date.fromisoformat)
    p.add_argument('--saida',type=Path,default=HERE/'atender_real.duckdb')
    a=p.parse_args()
    make(a.zip,a.data_base,a.saida,a.saida.parent/'fila_de_triagem.csv')
