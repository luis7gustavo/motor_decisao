"""Busca local no acervo histórico, sem alteração das bases ou cálculos."""
from contextlib import closing
from datetime import date
from pathlib import Path
from urllib.parse import urlsplit
from threading import BoundedSemaphore
import ipaddress
import json
import re
import sqlite3
import time
import unicodedata

import evidencias_ui as ev

PAGE=20
MAX_PAGE=50
SLOTS=BoundedSemaphore(3)
LABELS={'pncp':'PNCP','ba':'Compras BA','es':'Compras ES','rj':'Compras RJ','mg':'Compras MG',
        'ms':'Compras MS','pb':'Compras PB','pe':'Compras PE','tce_rs':'TCE-RS','tce_pr':'TCE-PR',
        'tce_sp':'TCE-SP','tce_ba':'TCE-BA','federal_arp':'Atas federais',
        'federal_contratos':'Contratos federais','federal_legado':'Compras federais (legado)',
        'licitario':'Licitário','olhobr':'OlhoBR'}
EXEMPLOS=('mouse USB','papel A4','notebook 16 GB','cadeira de escritório','luva nitrílica')

def nome(fonte):
    return LABELS.get(fonte,fonte)

def normal(text):
    text=''.join(c for c in unicodedata.normalize('NFKD',text.casefold()) if not unicodedata.combining(c))
    return re.sub(r'([0-9])\s*(gb|tb|mb|mm|cm|mhz|ghz)\b',r'\1 \2',text)

def consulta(text):
    words=list(dict.fromkeys(w for w in re.findall(r'[^\W_]+',normal(text),re.UNICODE) if len(w)>1 or w.isdigit()))
    if not words or len(words)>12:
        raise ValueError('Digite de 1 a 12 termos de busca.')
    return ' AND '.join('"'+w+'"' for w in words)

def data_valida(s):
    if not s:
        return ''
    if not re.fullmatch(r'\d{4}-\d{2}-\d{2}',s):
        raise ValueError('Informe datas válidas.')
    try:
        return date.fromisoformat(s).isoformat()
    except ValueError:
        raise ValueError('Informe datas válidas.') from None

def params(q, fontes):
    allowed={'q':140,'fonte':50,'orgao':100,'de':10,'ate':10,'p':3}
    out={}
    for k,limit in allowed.items():
        vals=q.get(k,[''])
        if len(vals)!=1 or len(vals[0])>limit:
            raise ValueError('Revise os campos da busca.')
        out[k]=vals[0].strip()
    if out['fonte'] and out['fonte'] not in fontes:
        raise ValueError('Escolha uma fonte da lista.')
    if out['orgao'] and len(normal(out['orgao']))<2:
        raise ValueError('Informe pelo menos dois caracteres do órgão.')
    out['de'],out['ate']=data_valida(out['de']),data_valida(out['ate'])
    if out['de'] and out['ate'] and out['de']>out['ate']:
        raise ValueError('A data inicial deve vir antes da data final.')
    raw=out.pop('p')
    if raw and not re.fullmatch(r'[0-9]{1,2}',raw):
        raise ValueError('Página inválida.')
    p=int(raw or 1)
    if not 1<=p<=MAX_PAGE:
        raise ValueError('Página fora do limite. Refine a busca pelos filtros.')
    return out,p

def connect(index):
    db=sqlite3.connect(index.resolve().as_uri()+'?mode=ro&immutable=1',uri=True,timeout=0.4)
    db.row_factory=sqlite3.Row
    db.execute('pragma query_only=on')
    return db

def meta(db):
    data={k:json.loads(v) for k,v in db.execute('select k,v from meta')}
    if data.get('versao')!=1:
        raise ValueError('Índice incompatível.')
    return data

def buscar(db, filtros, pagina=1):
    wh,args=[],[]
    controle=ev.CONTROLE.fullmatch(filtros['q'])
    fulltext=bool(filtros['q']) and not controle
    if controle:
        wh.append("i.fonte='pncp' and i.conjunto='pncp' and i.controle_pncp=?")
        args.append(controle.group())
    elif fulltext:
        wh.append('busca match ?')
        args.append(consulta(filtros['q']))
    if filtros['fonte']:
        wh.append('i.fonte=?')
        args.append(filtros['fonte'])
    if filtros['orgao']:
        wh.append('instr(i.orgao_busca,?)>0')
        args.append(normal(filtros['orgao']))
    for k,op in [('de','>='),('ate','<=')]:
        if filtros[k]:
            wh.append('i.publicado'+op+'?')
            args.append(filtros[k])
    origem='busca cross join itens i on i.id=busca.rowid' if fulltext else 'itens i'
    ordem=('rank asc, i.id asc' if fulltext else
           'i.numero_item asc, i.id asc' if controle else
           'i.publicado desc, i.id desc' if filtros['fonte'] else 'i.id asc')
    lead=' and '.join(wh) or '1'
    sql=f"""select i.id,i.fonte,i.conjunto,i.controle_pncp,i.orgao,i.publicado,i.unidade,i.compra_origem,substr(i.descricao,1,300) previa
             from {origem} where {lead} order by {ordem} limit ? offset ?"""
    limite=time.monotonic()+7
    db.set_progress_handler(lambda:time.monotonic()>limite,20000)
    try:
        data=db.execute(sql,args+[PAGE+1,(pagina-1)*PAGE]).fetchall()
    finally:
        db.set_progress_handler(None,0)
    return data[:PAGE],len(data)>PAGE

def url_segura(url):
    if not url or len(url)>2048 or any(ord(c)<33 or ord(c)==127 or c=='\\' for c in url):
        return None
    try:
        a=urlsplit(url)
        host=(a.hostname or '').casefold()
        if a.scheme not in ('http','https') or a.username or a.password:
            return None
        if not re.fullmatch(r'[a-z0-9-]+(?:\.[a-z0-9-]+)+',host) or host.endswith(('.local','.localhost','.internal')):
            return None
        if a.port is not None and a.port not in (80,443):
            return None
        try:
            ipaddress.ip_address(host)
            return None
        except ValueError:
            pass
        if host.rsplit('.',1)[-1].isdigit():
            return None
        return url
    except ValueError:
        return None

def form(ui, opts, fontes):
    e=ui.H
    options="<option value=''>Todas as fontes</option>"
    for fonte, _ in sorted(fontes,key=lambda x:(x[0]!='pncp',nome(x[0]).casefold())):
        sel=' selected' if fonte==opts['fonte'] else ''
        options+=f"<option value='{e(fonte)}'{sel}>{e(nome(fonte))}</option>"
    return f"""<form class='panel acv-form' action='/acervo' method='get' role='search'>
      <div class='acv-query'><label for='acv-q'>Que item você quer encontrar?</label>
       <div><input id='acv-q' type='search' name='q' maxlength='140' value='{e(opts['q'])}' placeholder='Ex.: notebook 16 GB'>
       <button type='submit'>Buscar itens</button></div></div>
      <div class='acv-filtros'>
       <label>Fonte <select name='fonte'>{options}</select></label>
       <label>Órgão <input name='orgao' maxlength='100' value='{e(opts['orgao'])}' placeholder='Ex.: universidade'></label>
       <label>Publicado a partir de <input type='date' name='de' value='{e(opts['de'])}'></label>
       <label>Publicado até <input type='date' name='ate' value='{e(opts['ate'])}'></label>
      </div><p class='subtle'>Busque pela descrição ou cole um controle PNCP completo. Ao filtrar por período, itens sem data ficam de fora.</p>
      <a href='/acervo'>Limpar filtros</a>
      </form>"""

def lista_piloto(ui,fichas):
    if not fichas:
        return ''
    itens=''.join(f"<li><a href='{ui.link('/acervo',q=f['identidade'],fonte='pncp')}'>{ui.H(f['orgao_pncp'])}</a> · <code>{ui.H(f['identidade'])}</code></li>"
                  for f in sorted(fichas.values(),key=lambda f:f['orgao_pncp']))
    return f"""<details class='ev-amostra'><summary>Testar com {len(fichas)} editais de TI já conferidos</summary>
      <p>Escolha uma contratação para buscar pelo controle PNCP e abrir a ficha de um item. A evidência pertence à contratação.</p><ul>{itens}</ul></details>"""


def listagem(db,q,ui,m,fichas,piloto_ml=False):
    data=meta(db)
    fontes=data['fontes']
    intro=f"""<p class='soft acv-scope'><b>{ui.fmt(data['itens'])} registros de itens com descrição · {len(fontes)} fontes com itens.</b>
      Consulte o acervo histórico. Prazo informado não confirma recebimento de propostas hoje.</p>"""
    if piloto_ml:
        intro+="<p><a class='pill' href='/acervo/lab'>Laboratório: comparar busca textual e híbrida</a></p>"
    vazio={'q':'','fonte':'','orgao':'','de':'','ate':''}
    cards=''
    status=200
    try:
        opts,p=params(q,{x[0] for x in fontes})
        if any(opts.values()):
            rows,more=buscar(db,opts,p)
            cards=f"<h2 id='acv-result'>Resultados <span class='subtle'>· Página {p}</span></h2>"
            if not rows:
                cards+="<p class='panel'>Nenhum item encontrado. Tente menos termos ou retire algum filtro.</p>"
            for row in rows:
                info=[row['orgao'] or 'Órgão não informado',ui.dt(row['publicado']) if row['publicado'] else 'Data não informada',row['unidade'] or 'Unidade não informada']
                texto=row['previa']+('…' if len(row['previa'])==300 else '')
                tem_ficha=ev.encontrar(fichas,row['fonte'],row['conjunto'],row['controle_pncp']) is not None
                tag="<span class='tone'>Edital com evidências</span>" if tem_ficha else ''
                acao='Abrir ficha do item' if tem_ficha else 'Ver origem'
                cards+=f"""<article class='panel acv-item' data-acervo-item>
                  <div><span class='tone'>{ui.H(nome(row['fonte']))}</span> {tag}
                    <h3><a href='{ui.link('/acervo/item',id=row['id'],**opts,p=p)}'>{ui.H(texto)}</a></h3>
                    <p class='subtle'>{' · '.join(ui.H(x) for x in info)}</p></div>
                  <a class='pill' href='{ui.link('/acervo/item',id=row['id'],**opts,p=p)}'>{acao}</a></article>"""
            prev=f"<a class='pill' href='{ui.link('/acervo',**opts,p=p-1)}#acv-result'>← Anterior</a>" if p>1 else ''
            nxt=f"<a class='pill' href='{ui.link('/acervo',**opts,p=p+1)}#acv-result'>Próxima →</a>" if more and p<MAX_PAGE else ''
            cards+=f"<nav class='pager' aria-label='Páginas da busca'>{prev}{nxt}</nav>" if prev or nxt else ''
            if more and p==MAX_PAGE:
                cards+="<p class='subtle'>Limite de páginas alcançado. Use os filtros para reduzir a busca.</p>"
        else:
            cards="<section class='panel acv-start'><h2>Experimente uma busca</h2><div class='pills'>"
            cards+=''.join(f"<a class='pill' href='{ui.link('/acervo',q=word)}'>{ui.H(word)}</a>" for word in EXEMPLOS)
            cards+="</div><p>A busca aceita termos sem acento e reconhece medidas como 16 GB e 16GB. Você também pode filtrar sem digitar um item.</p></section>"
    except ValueError as er:
        opts=locals().get('opts',vazio)
        cards=f"<p class='alert' role='alert'>{ui.H(er)}</p>"
        status=400
    except sqlite3.OperationalError as er:
        if 'interrupted' not in str(er):
            raise
        cards="<p class='alert' role='alert'>A consulta ficou ampla demais. Acrescente um termo ou selecione uma fonte.</p>"
        status=503
    if status==200 and not any(opts.values()):
        cards=lista_piloto(ui,fichas)+cards
    return status,ui.layout('Explorar acervo','Pesquise itens do PNCP e das fontes abertas no mesmo lugar.',intro+form(ui,opts,fontes)+cards,m,area='acervo')

def ficha(db,q,ui,m,fichas,historico_db=None):
    raw=q.get('id',[''])
    values=meta(db)
    opts,p=params(q,{x[0] for x in values['fontes']})
    if len(raw)!=1 or not re.fullmatch(r'[1-9][0-9]{0,9}',raw[0]):
        raise ValueError('Identificador do item inválido.')
    row=db.execute('select * from itens where id=?',[int(raw[0])]).fetchone()
    back=ui.link('/acervo',**opts,p=p)
    nav=f"<p><a class='pill' href='{back}'>← Voltar à busca</a></p>"
    if not row:
        return 404,ui.layout('Item não encontrado','Volte aos resultados e escolha outro item.',nav,m,area='acervo')
    h=ui.H
    pairs=[('Órgão informado',row['orgao']),('Publicação informada',ui.dt(row['publicado']) if row['publicado'] else None),
           ('Unidade',row['unidade']),('Quantidade informada',row['quantidade']),('ID da fonte',row['fonte_id']),
           ('Processo na fonte',row['compra_origem']),('Controle PNCP',row['controle_pncp']),
           ('Número do item PNCP',row['numero_item']),('Arquivo de origem',row['arquivo']),('Linha de origem',row['linha'])]
    fields=''.join(f"<div><dt>{h(k)}</dt><dd>{h(v if v not in (None,'') else 'Não informado')}</dd></div>" for k,v in pairs)
    urls={}
    raw_reg=url_segura(row['url_registro'])
    raw_compra=url_segura(row['url_compra'])
    if raw_reg:
        urls[raw_reg]='Abrir fonte do item'
    if raw_compra:
        urls.setdefault(raw_compra,'Abrir fonte da contratação')
    official=None
    if row['fonte']==row['conjunto']=='pncp' and row['controle_pncp']:
        official=url_segura(ui.vitrine_p2.pncp_url(row['controle_pncp']))
        if official:
            urls[official]='Abrir edital no PNCP'
    links=''.join(f"<a class='pill' href='{h(k)}' target='_blank' rel='noopener noreferrer'>{h(v)}</a>" for k,v in urls.items())
    if not links:
        links="<p class='subtle'>A base não tem um link público associado a este item.</p>"
    sha=f"<p><b>Hash do arquivo:</b> <code>{h(row['sha256'])}</code></p>" if row['sha256'] else ''
    encontrada=ev.encontrar(fichas,row['fonte'],row['conjunto'],row['controle_pncp'])
    atalho="<p><a class='pill' href='#evidencias'>Conferir evidências do edital</a></p>" if encontrada else ""
    body=nav+atalho+f"""<article class='panel acv-ficha'><span class='tone'>{h(nome(row['fonte']))}</span>
       <h2>Descrição original do item</h2><p class='acv-descricao'>{h(row['descricao'])}</p>
       <h2>Origem do registro</h2><dl class='acv-dados'>{fields}</dl>{sha}
       <div class='pills'>{links}</div>
       <p class='subtle'>O endereço pode abrir um arquivo ou o portal de origem. Não confirma vigência, equivalência ou preço de fornecedor.</p></article>"""
    historico=''
    if historico_db is not None:
        import historico_item
        historico=historico_item.render(historico_db,ui,row)
    return 200,ui.layout('Ficha do item',f"{nome(row['fonte'])} · registro do acervo histórico",body+ev.bloco(ui,encontrada,official)+historico,m,area='acervo')

def render(index,path,q,ui,m,*,fichas=None,piloto_ml=False,historico_db=None):
    fichas=fichas or {}
    if not index or not index.is_file():
        return 503,ui.layout('Acervo indisponível','O painel principal continua disponível.',
            "<p class='panel'>O índice local da Busca Multifonte ainda não foi preparado. Veja LEIA-ACERVO.md.</p>",m,area='acervo')
    if not SLOTS.acquire(blocking=False):
        return 503,ui.layout('Busca ocupada','Tente novamente em alguns segundos.',"<p><a href='/acervo'>Voltar à busca</a></p>",m,area='acervo')
    try:
        with closing(connect(index)) as db:
            return listagem(db,q,ui,m,fichas,piloto_ml) if path=='/acervo' else ficha(db,q,ui,m,fichas,historico_db)
    except ValueError as exc:
        return 400,ui.layout('Não foi possível abrir o item','Revise o endereço ou volte à busca.',
            f"<p class='alert'>{ui.H(exc)}</p><a href='/acervo'>Voltar à busca</a>",m,area='acervo')
    except (sqlite3.Error,OSError,KeyError,TypeError):
        return 503,ui.layout('Acervo indisponível','O índice local não pôde ser lido.',
            "<p class='panel'>Confira se o índice foi preparado ou tente novamente.</p>",m,area='acervo')
    finally:
        SLOTS.release()

CSS="""
.acv-form{padding:20px;margin-bottom:18px}
.acv-form label{font-weight:750;font-size:.9rem;display:block}
.acv-form input,.acv-form select{width:100%;min-width:0;padding:10px;border:1px solid #8ea69c;border-radius:7px;font:inherit;background:#fff;color:#173632;min-height:42px;margin-top:4px}
.acv-form input:focus,.acv-form select:focus,.acv-form button:focus-visible{outline:3px solid #945a3f;outline-offset:2px}
.acv-query>div{display:grid;grid-template-columns:minmax(0,1fr) auto;gap:10px;align-items:end}
.acv-query button{border:0;border-radius:7px;color:#fff;background:#155b50;font-weight:750;padding:0 18px;min-height:42px;cursor:pointer;font-size:1rem}
.acv-filtros{margin-top:16px;display:grid;grid-template-columns:repeat(4,minmax(0,1fr));gap:11px}
.acv-item{margin:12px 0;display:grid;grid-template-columns:minmax(0,1fr) auto;gap:12px;align-items:center}
.acv-item h3{margin:7px 0;font-size:1rem;font-weight:700;overflow-wrap:anywhere}
.acv-item .subtle{margin:0}.acv-ficha{overflow-wrap:anywhere}.acv-ficha .acv-descricao{font-size:1rem;white-space:pre-wrap}
.acv-dados{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:8px}
.acv-dados>div{min-width:0;padding:8px 10px;background:#eef5f0;border-radius:7px}
.acv-dados dt{font-weight:750;font-size:.83rem}.acv-dados dd{margin:3px 0 0;font-size:.88rem}
@media(max-width:760px){.acv-filtros,.acv-dados{grid-template-columns:repeat(2,minmax(0,1fr))}}
@media(max-width:450px){.acv-form{padding:13px}.acv-query>div,.acv-item,.acv-dados{grid-template-columns:minmax(0,1fr)}.acv-item .pill{justify-self:start}}
"""
