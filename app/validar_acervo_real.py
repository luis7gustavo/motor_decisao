from html.parser import HTMLParser
from pathlib import Path
from sys import argv
from time import perf_counter
from urllib.parse import urlencode
from urllib.request import urlopen
import json,re
base=argv[1].rstrip('/')
queries=['mouse USB','papel A4','notebook 16 GB','notebook 16GB','cadeira de escritório',
 'luva nitrílica','computador desktop','monitor HDMI','teclado ABNT','cartucho toner',
 'água mineral','impressora laser','café torrado','envelope kraft','grampeador',
 'ar condicionado','cabo de rede','SSD 480 GB','máscara descartável','papel sulfite']
def get(route,opts={}):
 u=base+route+('?' + urlencode(opts) if opts else '')
 start=perf_counter()
 with urlopen(u,timeout=14) as r:
  data=r.read().decode('utf-8')
  assert r.status==200
 return data,round(perf_counter()-start,3)
report=[]
for q in queries:
 html,seconds=get('/acervo',{'q':q})
 count=html.count('data-acervo-item')
 assert count>0,(q,count)
 report.append({'consulta':q,'primeira_pagina':count,'segundos':seconds})
 assert 'Explorar acervo' in html
 ref=re.search(r"href='(/acervo/item\?[^']+)'",html)
 assert ref
 if q in ('mouse USB','papel A4','notebook 16 GB'):
  from html import unescape
  ficha,_=get(unescape(ref[1]))
  assert 'Descrição original do item' in ficha and 'Origem do registro' in ficha
 opts={'q':q,'fonte':'pncp'} if q=='mouse USB' else None
 if opts:
  result,_=get('/acervo',opts)
  assert result.count("<span class='tone'>PNCP</span>")==result.count('data-acervo-item')>0
for filters in [{'q':'mouse USB','fonte':'pncp','orgao':'universidade','de':'2026-01-01','ate':'2026-12-31'},
                {'fonte':'pb','de':'2025-01-01','ate':'2026-12-31'},
                {'q':'papel A4','p':2},{'de':'2026-01-01','ate':'2026-12-31'},{'orgao':'universidade'}]:
 result,seconds=get('/acervo',filters)
 assert 'Resultados' in result and result.count('data-acervo-item')>0,filters
 print('Filtro validado',filters,seconds,flush=True)
missing,_=get('/acervo',{'fonte':'tce_rs','de':'2025-01-01','ate':'2026-12-31'})
assert 'Nenhum item encontrado' in missing
for route in ['/vitrine','/atender-hoje','/historico','/piloto','/metodologia']:
 get(route)
Path('validacao-local.json').write_text(json.dumps(report,ensure_ascii=False,indent=2),encoding='utf-8')
print('Consultas:',len(report),'máximo',max(x['segundos'] for x in report),flush=True)
