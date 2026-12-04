from pathlib import Path
from hashlib import sha256
from decimal import Decimal
import json,duckdb

def preparar(db: Path, source: Path):
    data=source.read_bytes()
    offer,=[a for a in json.loads(data.decode('utf-8-sig'),parse_float=Decimal) if a['reference']=='302021300100']
    assert offer['source_snapshot_date']=='2026-06-01' and offer['price']>0 and not offer['phase_out']
    cases=[
    ('77778819000109-1-000036/2026',16,'Mouse óptico com fio','Mouse óptico com fio; a descrição do ZIP é curta.','O catálogo informa USB, mas não comprova os demais requisitos do edital.'),
    ('87366159000102-1-000474/2026',12,'Mouse óptico com fio e USB','Mouse óptico com fio, entrada USB, unidade.','Tecnologia exata do sensor e fornecimento do volume não verificados.'),
    ('18316174000123-1-000049/2026',27,'Mouse USB com cabo mínimo de 1,5 m','Mouse óptico USB com scroll, cabo de pelo menos 1,5 m, Windows, Linux e macOS.','Comprimento de cabo, botões e sistemas compatíveis não comprovados no catálogo.'),
    ]
    with duckdb.connect(str(db)) as c:
     c.execute('begin transaction')
     c.execute(r"""
     create table categoria_p2 as
     with normalized as (
      select identidade, lower(strip_accents(coalesce(descricao,''))) txt from ficha_item where material_ou_servico='M'
     )
     select distinct identidade,'ti' categoria from normalized
     where regexp_matches(txt,'\b(notebook|mouse|mousepad|computador|desktop|ssd|webcam|pendrive)\b|teclado.{0,22}(usb|abnt)|monitor.{0,24}(computador|hdmi)')
     union
     select distinct identidade,'escritorio' categoria from normalized
     where regexp_matches(txt,'\b(caneta esferografica|grampo para grampeador|grampo grampeador|grampeador|envelope kraft|pasta suspensa|papel sulfite|bloco adesivo|clips para papel)\b|papel.{0,18}(^|[^a-z0-9])a4\b')
     """)
     c.execute('create unique index categoria_p2_key on categoria_p2 (identidade,categoria)')
     c.execute('create table piloto_p2 (ordem int, identidade varchar, numero_item bigint, titulo varchar, exigencia varchar, lacuna varchar, sku varchar, produto varchar, valor_tabela decimal(18,4), fonte varchar, data_fonte date, fonte_sha varchar, primary key(identidade,numero_item))')
     for index,case in enumerate(cases,1):
      id,n,*tail=case
      found=c.execute('select qtd,teto_unit,lower(trim(unidade)) from ficha_item where identidade=? and numero_item=? and material_ou_servico=?',[id,n,'M']).fetchall()
      assert len(found)==1 and found[0][0]>0 and found[0][1]>0 and found[0][2]=='unidade'
      c.execute('insert into piloto_p2 values (?,?,?,?,?,?,?,?,?,?,?,?)',
        [index,id,n,*tail,offer['reference'],offer['description'],offer['price'],offer['source_file'],offer['source_snapshot_date'],sha256(data).hexdigest()])
     c.execute('commit')
     print(c.sql('select categoria,count(*) from categoria_p2 group by 1 order by 1').fetchall())
     print(c.sql("select count(*) from painel join categoria_p2 using(identidade) where categoria='ti' and dias between 1 and 7 and grupo='proxima'").fetchall())
