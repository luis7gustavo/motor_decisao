import argparse
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from zipfile import ZipFile

import duckdb

ENTRADAS = {
    'compras': 'pi-ribeiro-sillo/dados/nuvem/contratacoes.parquet',
    'itens': 'pi-ribeiro-sillo/dados/nuvem/itens.parquet',
    'resultados': 'pi-ribeiro-sillo/dados/nuvem/resultados.parquet',
}
TIPOS = {'procurement':'licitacao','item':'item','lot':'lote',
         'registry':'ata','registry_item':'item_ata','contract':'contrato',
         'notice_metadata':'metadado_edital','document_metadata':'metadado_documento',
         'bid_observation':'lance_observado','price_benchmark':'referencia_externa'}

def lit(value):
    return "'" + str(value).replace("'", "''") + "'"

MACROS = r"""
create macro limpo(a) as nullif(trim(a), '');
create macro dia(a) as case
 when regexp_full_match(trim(a), '[0-9]{4}-[0-9]{2}-[0-9]{2}([T ].*)?')
   then try_cast(substr(trim(a), 1, 10) as date)
 when regexp_full_match(trim(a), '[0-9]{2}/[0-9]{2}/[0-9]{4}([T ].*)?')
   then cast(try_strptime(substr(trim(a), 1, 10), '%d/%m/%Y') as date)
 when regexp_full_match(trim(a), '([0-9]{8}|[0-9]{14})')
   then cast(try_strptime(substr(trim(a), 1, 8), '%Y%m%d') as date)
 end;
create macro numero(a) as try_cast(case
 when regexp_full_match(trim(a), '[+-]?[0-9]+([.][0-9]+)?') then trim(a)
 when regexp_full_match(trim(a), '[+-]?[0-9]+,[0-9]+') then replace(trim(a), ',', '.')
 when regexp_full_match(trim(a), '[+-]?[0-9]{1,3}([.][0-9]{3})+,[0-9]+')
   then replace(replace(trim(a), '.', ''), ',', '.')
 when regexp_full_match(trim(a), '[+-]?[0-9]{1,3}(,[0-9]{3})+[.][0-9]+')
   then replace(trim(a), ',', '')
 end as decimal(30,8));
create macro controle(a) as case when regexp_full_match(trim(a), '[0-9]{14}-1-[0-9]{1,12}/[0-9]{4}')
 and try_cast(split_part(split_part(trim(a),'-',3),'/',1) as bigint)>0
 then split_part(trim(a),'-',1)||'-1-'||
 lpad(cast(try_cast(split_part(split_part(trim(a),'-',3),'/',1) as bigint) as varchar),
      cast(greatest(6,length(cast(try_cast(split_part(split_part(trim(a),'-',3),'/',1) as bigint) as varchar))) as integer),'0')
 ||'/'||split_part(trim(a),'/',2) end;
create macro controle_url(a) as case when regexp_full_match(trim(a),
 'https://pncp[.]gov[.]br/app/editais/[0-9]{14}/[0-9]{4}/[0-9]{1,12}/?')
 then controle(split_part(a,'/',6)||'-1-'||split_part(a,'/',8)||'/'||split_part(a,'/',7)) end;
"""

def validate_rules(db):
    values = db.execute("""select
      dia('14/05/2010 09:00:00')=date '2010-05-14',
      dia('20260728082210')=date '2026-07-28',dia('2026-11-30T23:00:00-03:00')=date '2026-11-30',
      dia('01/13/2026') is null, dia('1') is null,
      numero('1.234,50')=1234.5,numero('100,00000000')=100,
      numero('16976282.72')=16976282.72,numero('') is null,numero('1/2') is null,
      controle('00600371000104-2-000035/2024') is null,
      controle('46384111000140-1-001469/2024-000001') is null,
      controle('17989386000109-1-48/2026')='17989386000109-1-000048/2026',
      controle_url('https://pncp.gov.br/app/editais/17989386000109/2026/48')='17989386000109-1-000048/2026',
      controle_url('https://pncp.gov.br.exemplo.org/app/editais/17989386000109/2026/48') is null
      """).fetchone()
    assert all(values), values

def run(a, tmp):
    for k, f in ENTRADAS.items():
        assert f.startswith('pi-ribeiro-sillo/dados/nuvem/')
    with ZipFile(a.zip) as z:
        import shutil
        for k, n in ENTRADAS.items():
            info=z.getinfo(n)
            if info.file_size > 200_000_000:
                raise ValueError(f'Arquivo interno excessivo: {n}')
            with z.open(info) as src, (tmp/(k+'.parquet')).open('xb') as dest:
                shutil.copyfileobj(src,dest)
        manifesto=json.loads(z.read('pi-ribeiro-sillo/dados/nuvem/MANIFESTO.json').decode('utf-8-sig'))
    dbpath=a.saida/'sillo_multifonte.incompleto.duckdb'
    with duckdb.connect(str(dbpath)) as db:
        db.execute("set memory_limit='2400MB'; set threads=4; set preserve_insertion_order=false;")
        db.execute("set sqlite_all_varchar=true;")
        db.execute("load sqlite;")
        db.execute(f"attach {lit(a.indice.as_posix())} as os (type sqlite, read_only)")
        db.execute(MACROS)
        validate_rules(db)
        for k in ENTRADAS:
            db.execute(f"create temp view p_{k} as select * from read_parquet({lit((tmp/(k+'.parquet')).as_posix())})")
        for k, name in [('compras','contratacoes'),('itens','itens'),('resultados','resultados')]:
            assert db.execute(f'select count(*) from p_{k}').fetchone()[0]==manifesto[name], k
        print('Entradas conferidas; normalizando o índice externo...',flush=True)
        tipos="case kind "+" ".join(f"when {lit(k)} then {lit(v)}" for k,v in TIPOS.items())+" else 'outro' end"
        db.execute(f"""create table registros as
          select 'externo:'||id registro_id, 'fontes_abertas' conjunto, source fonte,
          {tipos} tipo, kind tipo_origem,
          limpo(source_id) fonte_id, limpo(procurement_id) compra_id_origem,
          null::varchar controle_pncp, null::bigint numero_item, null::bigint sequencial_resultado,
          limpo(title) titulo, limpo(description) descricao, limpo(unit_name) orgao,
          null::varchar uf, null::varchar municipio, limpo(modality) modalidade, limpo(status) situacao_origem,
          numero(quantity) quantidade, limpo("unit") unidade,
          numero(reference_price) valor_referencia_informado, numero(awarded_price) valor_resultado_informado,
          upper(limpo(currency)) moeda, 'sem_validacao_financeira' papel_valor,
          dia(published_at) dia_publicacao, dia(proposal_deadline) dia_encerramento,
          dia(opening_at) dia_abertura, dia(extraction_date) dia_coleta,
          published_at publicacao_bruta, proposal_deadline encerramento_bruto, opening_at abertura_bruta,
          extraction_date coleta_bruta, quantity quantidade_bruta, reference_price referencia_bruta,
          awarded_price resultado_bruto, null::varchar codigo_catalogo,
          limpo(source_file) arquivo_origem, limpo(file_sha256) sha256_origem,
          try_cast(row_number as bigint) linha_origem, limpo(original_url) url_origem
          from os.records""")
        external=db.execute("select count(*) from registros").fetchone()[0]
        audits=None
        auditfile=a.indice.parent/'audit.json'
        if auditfile.is_file():
            audits=json.loads(auditfile.read_text(encoding='utf-8-sig'))
            if audits.get('index_bytes')==a.indice.stat().st_size:
                assert external==audits['record_count'], (external,audits['record_count'])
        print(f'{external} linhas externas normalizadas; acrescentando o PNCP...',flush=True)
        db.execute(f"""insert into registros by name select
          'pncp:compra:'||identidade registro_id, 'pncp' conjunto,'pncp' fonte,
          'licitacao' tipo, 'contratacao_pncp' tipo_origem, identidade fonte_id,
          identidade compra_id_origem, identidade controle_pncp,
          objeto titulo, objeto descricao, orgao, uf_orgao uf, municipio_orgao municipio,
          modalidade, situacao situacao_origem, try_cast(valor_total_estimado as decimal(30,8)) valor_referencia_informado, 'BRL' moeda,
          'estimativa_total_publicada' papel_valor, coalesce(dia(dia_publicacao),dia(data_publicacao_bruta)) dia_publicacao,
          dia(data_encerramento_bruta) dia_encerramento, dia(data_abertura_bruta) dia_abertura, dia(adquirido_em) dia_coleta,
          data_publicacao_bruta publicacao_bruta, data_encerramento_bruta encerramento_bruto,
          data_abertura_bruta abertura_bruta, adquirido_em coleta_bruta,
          cast(valor_total_estimado as varchar) referencia_bruta, {lit(ENTRADAS['compras'])} arquivo_origem,
          origem_sha256 sha256_origem, link_origem url_origem from p_compras""")
        db.execute(f"""insert into registros by name select
          'pncp:item:'||identidade||':'||numero_item registro_id, 'pncp' conjunto, 'pncp' fonte,
          'item' tipo, 'item_pncp' tipo_origem, cast(numero_item as varchar) fonte_id,
          identidade compra_id_origem, identidade controle_pncp, numero_item,
          descricao titulo, descricao, try_cast(quantidade as decimal(30,8)) quantidade, unidade,
          case when orcamento_sigiloso is not true and valor_unitario_estimado>0
          then try_cast(valor_unitario_estimado as decimal(30,8)) end valor_referencia_informado,
          'BRL' moeda, 'estimativa_unitaria_publicada' papel_valor, situacao_item situacao_origem,
          cast(quantidade as varchar) quantidade_bruta, cast(valor_unitario_estimado as varchar) referencia_bruta, codigo_catalogo,
          {lit(ENTRADAS['itens'])} arquivo_origem from p_itens""")
        db.execute(f"""insert into registros by name select
          'pncp:resultado:' || cast(row_number() over(order by identidade,numero_item,sequencial_resultado,
            valor_unitario_homologado,quantidade_homologada,data_resultado,ni_fornecedor) as varchar) registro_id,
          'pncp' conjunto, 'pncp' fonte,'resultado' tipo,'resultado_pncp' tipo_origem,
          cast(sequencial_resultado as varchar) fonte_id, identidade compra_id_origem,
          identidade controle_pncp,numero_item,sequencial_resultado,
          try_cast(quantidade_homologada as decimal(30,8)) quantidade,
          try_cast(valor_unitario_homologado as decimal(30,8)) valor_resultado_informado,
          'BRL' moeda,'resultado_unitario_publicado' papel_valor, situacao_resultado situacao_origem,
          dia(data_resultado) dia_publicacao,data_resultado publicacao_bruta,
          cast(quantidade_homologada as varchar) quantidade_bruta,
          cast(valor_unitario_homologado as varchar) resultado_bruto,
          {lit(ENTRADAS['resultados'])} arquivo_origem from p_resultados""")
        print('PNCP reconciliado; verificando chaves e versões...',flush=True)
        report=finalizar(db,a,manifesto,external,audits)
        db.execute('detach os')
        db.execute('checkpoint')
    publicar(dbpath,a,manifesto,report)

def finalizar(db,a,manifesto,external,audits):
    db.execute("""create or replace table vinculos_pncp as
      with candidatos as (
        select fonte, compra_id_origem, controle(compra_id_origem) id_campo, controle_url(url_origem) id_url
        from registros where conjunto='fontes_abertas' and tipo='licitacao' and compra_id_origem is not null
      ), grupos as (
        select fonte,compra_id_origem, min(coalesce(id_campo,id_url)) controle_pncp
        from candidatos group by 1,2
        having count(distinct coalesce(id_campo,id_url))=1
          and not bool_or(coalesce(id_campo<>id_url,false))
      )
      select g.*, 'identificador_explicito_no_acervo_pncp' origem_vinculo
      from grupos g join p_compras p on g.controle_pncp=p.identidade
    """)
    db.execute("""create or replace table chaves_licitacao as
       select fonte,compra_id_origem,count(*) n_versoes
       from registros where tipo='licitacao' and compra_id_origem is not null group by 1,2
    """)
    db.execute("""create or replace view registros_integrados as
      select r.* exclude(controle_pncp),
        coalesce(r.controle_pncp,v.controle_pncp) controle_pncp,
        case when coalesce(r.controle_pncp,v.controle_pncp) is not null
             then 'pncp:'||coalesce(r.controle_pncp,v.controle_pncp)
             when k.compra_id_origem is not null then 'origem:'||r.fonte||':'||r.compra_id_origem
             when r.tipo='licitacao' then r.registro_id end chave_licitacao,
        case when r.controle_pncp is not null then 'pncp_original'
             when v.controle_pncp is not null then 'identificador_explicito'
             when k.compra_id_origem is not null then 'chave_local_da_fonte'
             else 'sem_vinculo' end tipo_vinculo,
        coalesce(k.n_versoes,case when r.tipo='licitacao' then 1 end) versoes_licitacao_origem
      from registros r
      left join chaves_licitacao k on r.fonte=k.fonte
        and case when r.tipo in ('licitacao','item','lote','metadado_documento','metadado_edital','resultado') then r.compra_id_origem end=k.compra_id_origem
      left join vinculos_pncp v on v.fonte=k.fonte and v.compra_id_origem=k.compra_id_origem
    """)
    db.execute("""create or replace view licitacoes_unificadas as
      select * from registros_integrados where tipo='licitacao'
      qualify row_number() over(partition by chave_licitacao order by
        (conjunto='pncp') desc,dia_coleta desc nulls last,dia_publicacao desc nulls last,
        linha_origem desc nulls last, registro_id desc)=1
    """)
    db.execute("""create or replace view itens_com_descricao as select * from registros_integrados
      where tipo='item' and descricao is not null
    """)
    db.execute("""create or replace view resultados_pncp as select * from registros_integrados
      where conjunto='pncp' and tipo='resultado'
    """)
    db.execute("""create or replace table qualidade_por_fonte as select conjunto,fonte,tipo,count(*) registros,
      count(*) filter(where descricao is not null) com_descricao,
      count(*) filter(where controle_pncp is not null) com_chave_pncp,
      count(*) filter(where chave_licitacao is not null) com_chave_compra,
      count(*) filter(where limpo(publicacao_bruta) is not null and dia_publicacao is null) publicacao_nao_convertida,
      count(*) filter(where limpo(encerramento_bruto) is not null and dia_encerramento is null) prazo_nao_convertido,
      count(*) filter(where limpo(referencia_bruta) is not null and valor_referencia_informado is null) referencia_nao_utilizavel,
      count(*) filter(where limpo(resultado_bruto) is not null and valor_resultado_informado is null) resultado_nao_convertido
      from registros_integrados group by 1,2,3""")
    stats=db.execute("""select conjunto, sum(registros)::bigint, count(distinct fonte)
      from qualidade_por_fonte group by 1 order by 1""").fetchall()
    n=db.execute('select count(*) from licitacoes_unificadas').fetchone()[0]
    kept=db.execute('select count(*) from registros_integrados').fetchone()[0]
    raw=db.execute('select count(*) from registros').fetchone()[0]
    expected=external+sum(manifesto[k] for k in ['contratacoes','itens','resultados'])
    assert raw==kept==expected,(raw,kept,expected)
    # Confirm keys without DISTINCT over the 8M wide rows.
    assert db.execute('select count(*) from vinculos_pncp').fetchone()[0]==db.execute(
      'select count(*) from (select distinct fonte,compra_id_origem from vinculos_pncp)').fetchone()[0]
    assert db.execute("""select count(*) from itens_com_descricao where descricao is null or tipo<>'item'""").fetchone()[0]==0
    report={'registros_total':raw,'fontes_abertas':external,'pncp':expected-external,
      'licitacoes_unificadas_sem_sugerir_cobertura':n,
      'linhas_de_licitacao':db.execute("select count(*) from registros where tipo='licitacao'").fetchone()[0],
      'vinculos_externos_confirmados':db.execute('select count(*) from vinculos_pncp').fetchone()[0],
      'itens_com_descricao':db.execute('select count(*) from itens_com_descricao').fetchone()[0],
      'conjuntos':stats,'snapshot_pncp':manifesto.get('snapshot'),'coleta_pncp':manifesto.get('gerado_em'),
      'indice_origem':a.indice.name,'indice_bytes':a.indice.stat().st_size,
      'hash_indice_informado_no_audit':(audits or {}).get('index_sha256'),
      'zip_pncp':a.zip.name,'versao_esquema':1}
    db.execute("create or replace table auditoria as select ?::json relatorio",[json.dumps(report,ensure_ascii=False)])
    db.execute(f"copy (select * from qualidade_por_fonte order by conjunto,fonte,tipo) to {lit((a.saida/'qualidade_por_fonte.csv').as_posix())} (header,delimiter ';')")
    # Views are independent of the attached SQLite and temporary Parquets.
    return report

def publicar(dbpath,a,manifesto,report):
    n=report['licitacoes_unificadas_sem_sugerir_cobertura']
    with duckdb.connect(str(dbpath),read_only=True) as check:
        assert check.execute('select count(*) from licitacoes_unificadas').fetchone()[0]==n
        assert check.execute('select count(*) from resultados_pncp').fetchone()[0]==manifesto['resultados']
    os.rename(dbpath,a.saida/'sillo_multifonte.duckdb')
    (a.saida/'auditoria.json').write_text(json.dumps(report,ensure_ascii=False,indent=2),encoding='utf-8')
    print(json.dumps(report,ensure_ascii=False,indent=2),flush=True)

def main():
    p=argparse.ArgumentParser()
    p.add_argument('--indice',type=Path,required=True)
    p.add_argument('--zip',type=Path,required=True)
    p.add_argument('--saida',type=Path,required=True)
    a=p.parse_args()
    a.indice=a.indice.resolve(strict=True); a.zip=a.zip.resolve(strict=True)
    a.saida=a.saida.resolve()
    a.saida.mkdir(parents=True,exist_ok=False)
    with TemporaryDirectory(prefix='sillo_pncp_',dir=a.saida) as tmp:
        run(a,Path(tmp))

if __name__=='__main__':
    main()
