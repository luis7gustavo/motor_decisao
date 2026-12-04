""" Sillo | Atender Real, local and read-only. """
from __future__ import annotations
from html import escape
from urllib.parse import urlsplit, parse_qs, urlencode
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from datetime import date
from decimal import Decimal
import argparse,json,webbrowser,sys,re
import historico_ui
import acervo_ui
import busca_ml_ui
import evidencias_ui
import vitrine_p2
import proxima_acao
import sillo_visual as visual
import duckdb

ROOT=Path(__file__).resolve().parent
PAGE=30
NAMES={'prioridade':'Fila de triagem','hoje':'Data de hoje no ZIP','janela':'De 31 a 90 dias',
       'futura':'Recebimento futuro','restrita':'Situação restritiva','encerrada':'Prazo anterior à data-base',
       'incerto':'Prazo ou condição incerta','atipico':'Prazo atípico','todas':'Todas as contratações','proxima':'Prazo nos próximos 30 dias'}
def H(x):
    return escape(str(x)) if x is not None else '—'
def fmt(x,n=0):
    if x is None:return '—'
    return f'{x:,.{n}f}'.replace(',','_').replace('.',',').replace('_','.')
def money(x):return 'R$ '+fmt(x,2) if x is not None else '—'
def percentage(x):return fmt(x,1)+'%' if x is not None else '—'
def dt(x):
    try:return date.fromisoformat(str(x)[:10]).strftime('%d/%m/%Y')
    except (ValueError,TypeError):return '—'
def link(route='/',**params):return H(route+('?' + urlencode(params) if params else ''))
def rows(con,sql,params=None):
    cur=con.execute(sql,params or [])
    keys=[x[0] for x in cur.description]
    return [dict(zip(keys,r)) for r in cur.fetchall()]
def pag(a):
    try:return max(1,min(1_000_000,int(a)))
    except (ValueError,TypeError):return 1
def card(title,value,sub=''):
    return f"<article class='kpi'><small>{H(title)}</small><strong>{H(value)}</strong><span>{H(sub)}</span></article>"
def pager(p,n,route='/',**kwargs):
    return "<nav class='pager' aria-label='Paginação'>"+(
        f"<a class='pill' href='{link(route,p=p-1,**kwargs)}'>← Anterior</a>" if p>1 else "")+f"<span>Página {fmt(p)} de {fmt(n)}</span>"+(
        f"<a class='pill' href='{link(route,p=p+1,**kwargs)}'>Próxima →</a>" if p<n else "")+"</nav>"
CSS='''.p2-next{padding:14px 17px;margin:12px 0 20px;background:#e8f3ea;border:1px solid #abc7b8;border-left:5px solid #155b50;border-radius:10px}.p2-next h2{margin:3px 0 6px}.p2-next-facts{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:10px;margin:10px 0 0}.p2-next-facts div{border-top:1px solid #abc7b8;padding-top:7px}.p2-next-facts dt{font-size:13px;font-weight:750}.p2-next-facts dd{font-size:14px;margin:3px 0 0}.next-list{min-width:175px}.status-list{min-width:144px}@media(max-width:700px){.p2-next-facts{grid-template-columns:1fr}}
.p2grid{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:12px;list-style:none;padding:0;margin:14px 0 20px}.p2case h2{font-size:21px;margin:10px 0}.p2links{display:flex;gap:12px;flex-wrap:wrap;align-items:center}.p2filters{padding:10px 13px 1px;background:#e8f3ea;border-radius:9px}.p2check li h3{margin:8px 0}.p2menu{flex-wrap:wrap}.p2nav{display:flex;gap:16px;flex-wrap:wrap}tr:target td{background:#e8f3ea}
@media(max-width:830px){.p2grid{grid-template-columns:1fr}.p2nav{gap:9px}}
*{box-sizing:border-box} :root{--paper:#f4f2e9;--white:#fffdfa;--ink:#173632;--muted:#465e58;--line:#cfdbd2;--teal:#155b50;--sage:#e8f3ea;--rust:#773926;--warm:#f9e7df}
body{margin:0;background:var(--paper);color:var(--ink);font:16px/1.48 system-ui,-apple-system,"Segoe UI",sans-serif}
a{color:#15564b;text-underline-offset:3px}a:focus-visible{outline:3px solid #b36545;outline-offset:3px} header{background:var(--ink);color:#fffdfa}
.shell{max-width:1270px;padding:0 30px;margin:auto}.menu{display:flex;align-items:center;justify-content:space-between;gap:20px;padding:16px 0;border-bottom:1px solid #527269}
.menu a{color:#edf5ef}.brand{font-weight:750;font-size:19px;text-decoration:none}.brand small{margin-left:10px;color:#c5dcd1;font-weight:500}
.hero{padding:33px 0 31px}.eyebrow{text-transform:uppercase;letter-spacing:.12em;font-size:11px;font-weight:800}.hero h1{font:700 clamp(28px,4vw,53px)/1.08 Georgia,serif;margin:.29em 0}.hero p{color:#d4e5db;margin:0;max-width:792px}
main{padding-bottom:55px}.content{padding-top:23px}.alert,.soft{padding:11px 14px;border-left:4px solid #b46b4f;background:var(--warm);color:var(--rust);border-radius:4px;margin:10px 0 19px}
.soft{background:var(--sage);border-color:var(--teal);color:var(--ink)}.cards{display:grid;grid-template-columns:repeat(4,minmax(0,1fr));gap:11px;margin:17px 0 23px}
.kpi{padding:13px 14px;background:var(--white);border:1px solid var(--line);border-radius:12px;min-width:0}.kpi small,.kpi span{display:block;color:var(--muted)}.kpi strong{display:block;font-size:clamp(19px,2vw,29px);line-height:1.17;margin:7px 0 4px;overflow-wrap:anywhere}
.kpi span{font-size:12px}.subtle{font-size:13px;color:var(--muted)}h2{font-size:23px;margin:24px 0 7px} h3{font-size:18px;margin:7px 0} p{margin:7px 0 11px}.pills{display:flex;flex-wrap:wrap;gap:7px;margin:10px 0 16px}
.pill{display:inline-block;text-decoration:none;padding:6px 10px;border-radius:100px;background:var(--white);border:1px solid var(--line);font-size:13px;font-weight:700}.active{background:var(--ink);color:white;border-color:var(--ink)}
.scroller{overflow:auto;border:1px solid var(--line);background:var(--white);border-radius:12px}table{width:100%;border-collapse:collapse;min-width:890px}th,td{text-align:left;padding:12px 11px;border-bottom:1px solid var(--line);vertical-align:top}
thead th{background:var(--sage);font-size:12px;color:#24483f;white-space:nowrap}tbody tr:last-child td{border-bottom:none}.tbltext{min-width:250px;width:39%;}.num{white-space:nowrap;font-variant-numeric:tabular-nums}.meta{display:block;color:var(--muted);font-size:12px;margin-top:4px}.pager{display:flex;justify-content:center;align-items:center;gap:13px;margin:19px auto;font-size:14px}
.tone{display:inline-block;background:var(--sage);border-radius:4px;padding:3px 5px;color:var(--teal);font-weight:bold}.facts{display:grid;grid-template-columns:1.15fr 1fr;gap:12px;margin:15px 0}.panel{background:var(--white);border:1px solid var(--line);border-radius:12px;padding:15px 17px}.panel p{font-size:14px}.panel h3{margin:0 0 13px}
details{margin:17px 0;border:1px solid var(--line);border-radius:9px;padding:13px 14px;background:var(--white)}summary{cursor:pointer;font-weight:bold}code{font:12px/1.5 ui-monospace,monospace;overflow-wrap:anywhere}
@media(max-width:780px){.shell{padding:0 15px}.cards{grid-template-columns:repeat(2,minmax(0,1fr))}.facts{grid-template-columns:1fr}.hero{padding:23px 0}}
'''
def layout(title,sub,content,m,*,area=None):
    acervo_current=" aria-current='page'" if area=='acervo' else ''
    area_css=acervo_ui.CSS+evidencias_ui.CSS+busca_ml_ui.CSS if area=='acervo' else ''
    eyebrow='ACERVO HISTÓRICO · PNCP E FONTES ABERTAS' if area=='acervo' else 'BASE HISTÓRICA PNCP · ZIP 02/12 · SOMENTE LEITURA'
    if m.get('amostra_publica'):
        eyebrow='AMOSTRA PÚBLICA P2 · DADOS HISTÓRICOS · SOMENTE LEITURA'
    return f"""<!doctype html><html lang='pt-BR'><meta charset='UTF-8'><meta name='viewport' content='width=device-width, initial-scale=1'><title>{H(title)} · Sillo</title><style>{CSS}{visual.CSS}{area_css}</style><body><a class="skip" href="#conteudo">Ir ao conteúdo</a>
    <header><div class='shell'><nav class='menu p2menu' aria-label='Navegação principal'><a class='brand' href='/vitrine'>Sillo <small>Painel</small></a><div class='p2nav'><a href='/vitrine'>Vitrine</a><a href='/'>Atender Real</a><a href='/acervo'{acervo_current}>Explorar acervo</a><a href='/historico'>Simulador Histórico</a><a href='/piloto'>Piloto de compra</a><a href='/metodologia'>Métricas e fontes</a></div></nav><div class='hero'><div class='eyebrow'>{eyebrow}</div>
    <h1>{H(title)}</h1><p>{H(sub)}</p></div></div></header><main class='shell' id='conteudo'><div class='content'>{content}</div></main></body></html>"""
def home(con,q,m):
    g=q.get('g',['prioridade'])[0]
    if g not in NAMES:g='prioridade'
    ord=q.get('o',['evidencia'])[0]
    orders={'evidencia':'escore desc,dias asc nulls last,identidade','prazo':'dias asc nulls last,escore desc,identidade'}
    if ord not in orders:ord='evidencia'
    wh='true' if g=='todas' else ('grupo=? and n_material>0' if g=='prioridade' else 'grupo=?')
    params=[] if g=='todas' else ['proxima' if g=='prioridade' else g]
    cat=q.get('cat',['todas'])[0]
    ate=q.get('ate',['todos'])[0]
    if cat not in vitrine_p2.CATEGORIAS: cat='todas'
    if ate not in vitrine_p2.PRAZOS: ate='todos'
    if cat!='todas':
        wh+=' and exists (select 1 from categoria_p2 c where c.identidade=painel.identidade and c.categoria=?)'
        params.append(cat)
    if ate!='todos':
        wh+=' and dias between 1 and ?'
        params.append(int(ate))
    n=con.execute('select count(*) from painel where '+wh,params).fetchone()[0]
    totalp=max(1,(n+PAGE-1)//PAGE);p=min(totalp,pag(q.get('p',['1'])[0]))
    batch=rows(con,f"select * from painel where {wh} order by {orders[ord]} limit ? offset ?",params+[PAGE,(p-1)*PAGE])
    stats="<dl class='base-strip' aria-label='Volume do acervo'>"+''.join(
        f"<div><dt>{label}</dt><dd>{fmt(m[key])}</dd></div>" for key,label in
        [('compras','contratações'),('itens','itens observados'),('prioridade','na fila inicial'),('cenarios','tetos calculados')])+"</dl>"
    groups=[('prioridade',m['prioridade']),('hoje',m['grupos'].get('hoje',0)),
            ('janela',m['grupos'].get('janela',0)),('futura',m['grupos'].get('futura',0)),('restrita',m['grupos'].get('restrita',0)),
            ('encerrada',m['grupos'].get('encerrada',0)),('incerto',m['grupos'].get('incerto',0)),('atipico',m['grupos'].get('atipico',0)),('todas',m['compras'])]
    nav=''.join(f"<a class='pill {'active' if k==g else ''}' href='{link(g=k,o=ord,cat=cat,ate=ate)}'>{H(NAMES[k])} · {fmt(v)}</a>" for k,v in groups)
    labels=('Licitação','Situação e prazo no ZIP','Evidência na base','Referência de preço','Próxima ação')
    rr=[]
    for b in batch:
        org=' · '.join(str(b[k]) for k in ('orgao','uf_orgao') if b[k])
        dest=link('/licitacao',id=b['identidade'])
        title=f"<a href='{dest}'>{H(b['objeto'] or 'Objeto não informado')}</a><span class='meta'>{H(org)}</span>"
        prazo=f"<b>{dt(b['dia_encerramento'])}</b><span class='meta'>{H(b['situacao'] or 'Situação não informada')} · {H(NAMES[b['grupo']])}</span>"
        score=visual.badge(fmt(b['escore'])+'/100','publicado')+f"<span class='meta'>{percentage(b['cobertura_preco_pct'])} com preço calculável</span>"
        ref=visual.badge(money(b['valor_pncp']),'publicado') if b['valor_pncp'] is not None else visual.badge('Indisponível','indisponivel')
        ref+="<span class='meta'>Estimativa da contratação no PNCP</span>"
        step=f"<span>{H(proxima_acao.regra(b)[0])}</span><br><a class='item-link' href='{dest}'>Abrir ficha <span aria-hidden='true'>↗</span></a>"
        rr.append(visual.row(labels,(('tbltext',title),('status-list',prazo),('num',score),('num',ref),('next-list',step))))
    tabela=visual.table(labels,''.join(rr),'Não há registros neste grupo.')
    block=f"""<p class='dashboard-note'><b>Acervo de {dt(m['referencia_civil'])}.</b> Consulta oficial não registrada. O prazo do ZIP não confirma abertura; evidência mede cobertura, não viabilidade.</p>
      {stats}<h2 class='queue-title'>Fila de licitações</h2>{vitrine_p2.filters(sys.modules[__name__],g,ord,cat,ate)}
      <nav class='pills' aria-label='Grupos'>{nav}</nav>
      <div class='queue-footer'><p><b>{fmt(n)} registros exibíveis</b> · os totais nos atalhos se referem ao acervo.</p><p>Ordenar por
      <a href='{link(g=g,o='evidencia',cat=cat,ate=ate)}'>evidência</a> ou <a href='{link(g=g,o='prazo',cat=cat,ate=ate)}'>prazo informado</a> · <a href='/fila.csv' download>Baixar CSV da fila completa</a></p></div>
      {tabela}{pager(p,totalp,g=g,o=ord,cat=cat,ate=ate)}"""
    return layout('Atender Real','Filtre as contratações do acervo e veja o que conferir antes de cotar.',block,m)
def detail(con,q,m):
    ident=q.get('id',[''])[0]
    if not ident or len(ident)>90:return None
    matches=rows(con,'select * from painel where identidade=?',[ident])
    if not matches:return None
    b=matches[0]; n=b['n_itens']; totalp=max(1,(n+PAGE-1)//PAGE);p=min(totalp,pag(q.get('p',['1'])[0]))
    pin=q.get('item',[''])[0]
    if re.fullmatch(r'[0-9]{1,12}',pin):
        prefix,exists=con.execute('select count(*) filter(where numero_item<?), count(*) filter(where numero_item=?) from ficha_item where identidade=?',[int(pin),int(pin),ident]).fetchone()
        if exists: p=prefix//PAGE+1
    batch=rows(con,'select * from ficha_item where identidade=? order by numero_item limit ? offset ?',[ident,PAGE,(p-1)*PAGE])
    selected=next((i for i in batch if str(i['numero_item'])==pin),None)
    ui=sys.modules[__name__]
    next_step=proxima_acao.contratacao(ui,b,m,selected)
    featured=selected or next((i for i in batch if i['material_ou_servico']=='M'),batch[0] if batch else None)
    financial=visual.financial(ui,featured)
    topline=f"""<p><a href='/'>← Voltar à lista</a> · <code>{H(ident)}</code> · <a href='{link('/historico',id=ident)}'>Resultados no Simulador Histórico</a></p>
    {next_step}
    {financial}
    <p class='subtle'><b>Viabilidade não confirmada</b> · Abra outro item na lista abaixo para mudar o destaque.</p>
    {vitrine_p2.checklist(ui,b)}
    <details class='account-facts'><summary>Ver números e cobertura da contratação</summary>
    <section class='cards'>{card('Estimativa PNCP',money(b['valor_pncp']),'Valor informado da contratação')}
      {card('Itens observados',fmt(n),f"{fmt(b['n_material'])} materiais · {fmt(b['n_servico'])} serviços")}
      {card('Preços por item',percentage(b['cobertura_preco_pct']),f"{fmt(b['n_itens_com_estimativa'])} de {fmt(n)} com subtotal")}
      {card('Referência CATMAT',percentage(b['cobertura_catmat_pct']),f"{fmt(b['n_catmat'])} materiais com comparável")}
    </section>
    <section class='facts'><article class='panel'><h3>Prazo e cobertura</h3>
    <p><b>Situação no ZIP:</b> {H(b['situacao'])} · {H(NAMES[b['grupo']])}</p>
    <p><b>Encerramento bruto:</b> {H(b['data_encerramento_bruta'])} · {fmt(b['dias'])} dias civis da data-base</p>
    <p><b>Contagem de itens:</b> {fmt(n)} observados / {fmt(b['n_itens_esperados'])} registrados no acervo. Isso não confirma edital ou lote completo.</p>
    <p><b>Benefício ME/EPP:</b> {fmt(b['n_me_epp'])} itens ({percentage(b['meepp_pct'])}), entre exclusividade e cota reservada. Não comprova elegibilidade.</p>
    </article><article class='panel'><h3>Financeiro de referência</h3>
    <p><b>Subtotal com preço observado:</b> {money(b['subtotal_estim_observado'])}</p>
    <p><b>Soma de todos os itens no recorte:</b> {money(b['soma_integral_itens_no_snapshot'])}. Não é total de lote adjudicável.</p>
    <p><b>Preço de oferta, custo, lucro e capital reais:</b> indisponíveis sem cotação atual e premissas do edital.</p>
    <p><b>Resultados publicados no ZIP:</b> {fmt(b['n_resultados'])} registros em {fmt(b['n_itens_com_resultados'])} itens com preço positivo observado.</p></article></section></details>
    <h2>Itens e valores pré-calculados ({fmt(n)})</h2><p class='subtle'>Cenário fixo por item de material: 10% de reserva para despesas e 15% de margem-alvo. Teto não é custo nem proposta. Resultado homologado é histórico.</p>"""
    rr=[]
    for i in batch:
        rr.append(f"""<tr id='item-{H(i['numero_item'])}'><td class='tbltext'><b>#{H(i['numero_item'])} · {H(i['descricao'])}</b><span class='meta'>{H('Material' if i['material_ou_servico']=='M' else 'Serviço' if i['material_ou_servico']=='S' else i['material_ou_servico'])}
          · CATMAT {H(i['codigo_catalogo'])} · {H(i['tipo_beneficio'])}</span><a class='item-link' href='{link('/licitacao',id=ident,item=i['numero_item'])}'>Ver valores do item no topo</a></td>
        <td class='num'>{fmt(i['qtd'],3)}<span class='meta'>{H(i['unidade'])}</span></td>
        <td class='num'>{money(i['estim_unit'])}<span class='meta'>Subtotal {money(i['subtotal_estim'])}{' · Sigiloso' if i['orcamento_sigiloso'] else ''}</span></td>
        <td class='num'>{money(i['catmat_m'])}<span class='meta'>{fmt(i['catmat_n'])} licitações · desvio {percentage(i['desvio_ref_catmat_pct'])}</span></td>
        <td class='num'>{money(i['mediana_resultados'])}<span class='meta'>Mesmo item: {fmt(i['n_preco_res'])} obs. positivas</span>
           <span class='meta'>Comparável histórico: {money(i['hom_comp_unit'])} ({fmt(i['hom_comp_n'])} pregões)</span>
           <span class='meta'>Dif. vs. PNCP: {percentage(i['desvio_homologado_pct'])}</span></td>
        <td class='num'>{money(i['alvo_unit'])}<span class='meta'>Total ref. {money(i['alvo_total'])}</span></td>
        <td class='num'><b>{money(i['teto_unit'])}</b><span class='meta'>Teto total {money(i['teto_total'])}</span>
           <span class='meta'>Reserva {money(i['reserva_despesas'])}</span><span class='meta'>Lucro-alvo {money(i['lucro_alvo'])}</span>
           <span class='meta'>Capital no cenário {money(i['capital_no_teto'])}</span></td></tr>""")
    body=topline+f"""<div class='scroller'><table><thead><tr><th>Item e descrição</th><th>Quantidade</th><th>Estimativa unitária</th><th>CATMAT (estimado)</th><th>Homologado (medianas)</th><th>Receita de referência</th><th>Teto de compra unitário</th></tr></thead>
    <tbody>{''.join(rr)}</tbody></table></div>{pager(p,totalp,'/licitacao',id=ident)}"""
    return layout(str(b['objeto'] or 'Licitação'),f"{b['orgao'] or 'Órgão não informado'} · {b['uf_orgao'] or 'UF não informada'} · ficha calculada em lote",body,m)
def methods(m):
    files=''.join(f"<li>{H(x['arquivo'])}<br><code>{H(x['sha256'])}</code></li>" for x in m['fontes'].values())
    content=f"""<section class='facts'><div class='panel'><h3>1. Dados e evidência</h3>
    <p>As {fmt(m['compras'])} contratações e {fmt(m['itens'])} linhas do acervo ampliado foram processadas. Os vínculos de resultado usam identidade PNCP + número do item. Dos {fmt(m['resultados_zip'])} resultados do ZIP, {fmt(m['resultados_sem_item'])} não tiveram correspondência no acervo de itens e ficaram fora das fichas. A base menor do mesmo ZIP não foi somada, para evitar tratar sobreposição como nova contratação.</p>
    <p><b>Fila inicial:</b> pelo menos um material, situação “Divulgada no PNCP”, encerramento informado de 1 a 30 dias após a data-base e sem data de abertura informada depois da data-base. Não afirma abertura atual.</p>
    <p><b>Escore de evidência:</b> 35 × fração de materiais + 25 × fração dos itens com subtotal calculável + 20 × fração dos materiais com comparável CATMAT + 10 se a contagem de itens bate com o recorte + 10 se há estimativa total positiva na contratação. Arredondado ao inteiro. Não mede chance de vencer.</p>
    <p><b>Comparáveis:</b> CATMAT e unidade exatamente iguais após remover espaços nas pontas e baixar caixa. Para a referência estimada, pelo menos três contratações e indicador de dispersão aceito pela fonte. Para homologada, pelo menos três licitações. Sem conversão de embalagem nem confirmação de equivalência.</p></div>
    <div class='panel'><h3>2. Fórmulas por item</h3>
    <p><b>Subtotal oficial observado</b> = quantidade × estimativa unitária positiva não sigilosa. Soma integral do recorte só quando todos os itens da contagem informada têm subtotal.</p>
    <p><b>Desvio CATMAT</b> = 100 × (estimativa unitária ÷ mediana CATMAT estimada − 1). <b>Diferença homologada</b> = 100 × (1 − mediana positiva publicada no próprio item ÷ estimativa unitária).</p>
    <p><b>Preço-alvo hipotético</b> = menor entre a estimativa oficial e a mediana homologada comparável, quando ambas existem. Sem mediana, usa a estimativa oficial. Valores sigilosos/zerados não entram.</p>
    <p><b>Capital e ROI no limite:</b> supõe compra no teto e toda a reserva de despesas paga antes de receber. Capital do cenário = 85% da receita de referência; ROI do cenário = lucro-alvo ÷ capital do cenário. O ROI é consequência das premissas (≈ 17,65%, com arredondamento), não uma previsão. Margem e lucro reais permanecem desconhecidos.</p>
    <p><b>Teto de compra</b> = preço-alvo × (1 − 0,10 − 0,15). <b>Reserva</b> = 10% da receita de referência; <b>lucro-alvo</b> = 15%. São parâmetros analíticos fixos, não alíquotas, frete, margem obtida ou cotação. Totais são calculados antes de arredondar a unidade.</p>
    <p><b>Não calculáveis:</b> custo, lucro líquido, margem realizada, ROI, capital e viabilidade reais. Não se preenche indisponível com zero.</p></div></section>
    <details open><summary>Proveniência e data-base</summary><p>Data civil: {dt(m['referencia_civil'])}. Snapshot {H(m.get('manifesto',{}).get('snapshot'))}; export do ZIP em {H(m.get('manifesto',{}).get('gerado_em'))}, sem validação da hora/fuso do edital. Metodologia {H(m['versao'])}.</p>
    <p><b>{H(m['zip'])}</b><br><code>{H(m['zip_sha256'])}</code></p><ul>{files}</ul></details>"""
    if m.get('amostra_publica'):
        content="<p class='soft'>Esta demonstração inclui apenas registros selecionados. As referências pré-calculadas vieram do recorte original; o acervo integral não está instalado.</p>"+content
    return layout('Métricas e fontes','Os resultados são gerados antes que o painel seja aberto. Esta página documenta o cálculo e suas limitações.',content,m)
def handler(db,acervo=None,evidencias=None,ml_pack=None,ml_cache=None):
    fichas=evidencias_ui.carregar(evidencias)
    acervo=Path(acervo) if acervo is not None else db.parent/"acervo_busca.sqlite"
    piloto_ml=None
    if ml_pack is not None:
        from busca_ml import Piloto
        piloto_ml=Piloto(acervo,Path(ml_pack),Path(ml_cache) if ml_cache else ROOT/'.ml-cache')
    with duckdb.connect(str(db),read_only=True) as con:
        m=json.loads(con.execute('select json from metadados').fetchone()[0])
    class View(BaseHTTPRequestHandler):
        def do_GET(self):
            u=urlsplit(self.path); path=u.path
            is_acervo=path in ('/acervo','/acervo/item','/acervo/lab')
            if is_acervo:
                if not re.fullmatch(r'(127[.]0[.]0[.]1|localhost)(:[0-9]{1,5})?',self.headers.get('Host','')):
                    return self.send_payload(403,b'A busca esta disponivel apenas localmente.','text/plain; charset=utf-8')
                try:
                    if len(u.query)>1800:
                        raise ValueError('consulta extensa')
                    q=parse_qs(u.query,max_num_fields=12,keep_blank_values=True)
                except ValueError:
                    return self.send_payload(400,layout('Consulta inválida','Volte à pesquisa.',
                        "<p><a href='/acervo'>Abrir Explorar acervo</a></p>",m,area='acervo').encode())
                if path=='/acervo/lab':
                    status,body=busca_ml_ui.render(piloto_ml,q,sys.modules[__name__],m)
                else:
                    status,body=acervo_ui.render(acervo,path,q,sys.modules[__name__],m,fichas=fichas,piloto_ml=piloto_ml is not None,
                                                 historico_db=db.parent/"historico.duckdb" if piloto_ml else None)
                return self.send_payload(status,body.encode(),allow_form=True)
            q=parse_qs(u.query,max_num_fields=20) if len(u.query)<2000 else {}
            if path=='/health':
                return self.send_payload(200,json.dumps({'status':'ok','modo':'leitura','versao':m['versao'],'compras':m['compras']}).encode(),'application/json; charset=utf-8')
            if path=='/fila.csv':
                return self.send_payload(200,(db.parent/'fila_de_triagem.csv').read_bytes(),'text/csv; charset=utf-8','fila_de_triagem.csv')
            if path in ('/historico','/historico.csv'):
                hd=db.parent/'historico.duckdb'
                if not hd.is_file():
                    return self.send_payload(503,layout('Histórico indisponível','Base ainda não preparada.','',m).encode())
                with duckdb.connect(str(hd),read_only=True) as hcon:
                    if path=='/historico.csv':
                        return self.send_payload(200,historico_ui.export_csv(hcon),'text/csv; charset=utf-8','simulador_historico.csv')
                    answer=historico_ui.render(hcon,q,m,sys.modules[__name__])
                if answer is not None:
                    return self.send_payload(200,answer.encode())
            with duckdb.connect(str(db),read_only=True) as con:
                if path in ('/','/atender-hoje'):body=home(con,q,m)
                elif path=='/licitacao':body=detail(con,q,m)
                elif path=='/metodologia':body=methods(m)
                elif path=='/vitrine':body=vitrine_p2.showcase(con,db,m,sys.modules[__name__])
                elif path=='/piloto':body=vitrine_p2.pilot(con,m,sys.modules[__name__])
                else:body=None
            if body is None:self.send_payload(404,layout('Página não encontrada','Volte à lista para escolher uma contratação.',"<p><a href='/'>Voltar à lista</a></p>",m).encode())
            else:self.send_payload(200,body.encode())
        def send_payload(self,status,body,kind='text/html; charset=utf-8',name=None,allow_form=False):
            self.send_response(status);self.send_header('Content-Type',kind)
            self.send_header('Content-Length',str(len(body)))
            self.send_header('X-Content-Type-Options','nosniff')
            self.send_header('Cache-Control','no-store')
            form_action="'self'" if allow_form else "'none'"
            self.send_header('Content-Security-Policy',"default-src 'none'; style-src 'unsafe-inline'; base-uri 'none'; frame-ancestors 'none'; form-action "+form_action)
            self.send_header('Referrer-Policy','no-referrer')
            if name:self.send_header('Content-Disposition',f'attachment; filename="{name}"')
            self.end_headers();self.wfile.write(body)
        def log_message(self,*a):pass
    return View
def main():
    p=argparse.ArgumentParser();p.add_argument('--db',type=Path,default=ROOT/'atender_real.duckdb')
    p.add_argument('--port',type=int,default=8781);p.add_argument('--abrir',action='store_true');p.add_argument('--acervo',type=Path)
    p.add_argument('--evidencias',type=Path,help='Lote local de fichas curadas em JSON')
    p.add_argument('--busca-ml',type=Path,help='Ativa o piloto em /acervo/lab com o recorte vetorial local')
    p.add_argument('--cache-ml',type=Path,help='Diretório local do modelo já baixado')
    a=p.parse_args()
    if not a.db.is_file():p.error('Base calculada não encontrada.')
    try:
        view=handler(a.db,a.acervo,a.evidencias,a.busca_ml,a.cache_ml)
    except (ImportError, OSError, ValueError) as exc:
        p.error(str(exc))
    srv=ThreadingHTTPServer(('127.0.0.1',a.port),view)
    url=f'http://127.0.0.1:{srv.server_port}/vitrine'
    print(url,flush=True)
    if a.abrir:webbrowser.open(url)
    try:srv.serve_forever()
    except KeyboardInterrupt:pass
    finally:srv.server_close()
if __name__=='__main__':main()
