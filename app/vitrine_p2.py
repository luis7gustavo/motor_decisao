"""Rotas e evidências do P2. O painel só lê dados locais."""
import re
from pathlib import Path
import sillo_visual as visual

COMPARAVEL=('17989386000109-1-000048/2026',15)
SIGILO=('18385088000172-1-000206/2026',1)
PASSADO=('16695025000197-1-001036/2026',5,1)
CATEGORIAS={'todas':'Todas as categorias','ti':'TI e periféricos','escritorio':'Papelaria e escritório'}
PRAZOS={'todos':'Qualquer prazo do grupo','7':'1 a 7 dias','15':'1 a 15 dias','30':'1 a 30 dias'}

def pncp_url(ident):
    mt=re.fullmatch(r'([0-9]{14})-1-([0-9]{1,12})/([0-9]{4})',str(ident))
    return f'https://pncp.gov.br/app/editais/{mt[1]}/{mt[3]}/{int(mt[2])}' if mt and int(mt[2]) else None

def pncp_link(id):
    u=pncp_url(id)
    return f"<a href='{u}' target='_blank' rel='noopener noreferrer'>PNCP oficial</a>" if u else 'Link direto PNCP não disponível'

def pill(ui, choices, active, change, params):
    return ''.join(f"<a class='pill {'active' if key==active else ''}'{' aria-current='+chr(39)+'true'+chr(39) if key==active else ''} href='{ui.link(**dict(params, **{change:key}))}'>{ui.H(label)}</a>" for key,label in choices.items())

def filters(ui,g,o,c,days):
    params=dict(g=g,o=o,cat=c,ate=days)
    return f"""<div class='p2filters'><p class='subtle'><b>Categoria sugerida pelo texto dos itens</b> · Uma contratação pode aparecer em mais de uma categoria.</p>
      <nav class='pills' aria-label='Categorias'>{pill(ui,CATEGORIAS,c,'cat',params)}</nav>
      <p class='subtle'><b>Prazo contado a partir da data-base do ZIP</b> · Não confirma recebimento de propostas.</p>
      <nav class='pills' aria-label='Prazos'>{pill(ui,PRAZOS,days,'ate',params)}</nav></div>"""

def checklist(ui,b):
    pn=pncp_link(b['identidade'])
    scope=[('1. Prazo e situação','Conferir no PNCP',
      ('Consta '+ui.dt(b['dia_encerramento'])+' no ZIP. Confirme data, hora e situação na publicação oficial.' if b['dia_encerramento'] else 'O ZIP não tem data utilizável. Consulte a publicação oficial antes de planejar uma proposta.'),pn),
      ('2. Item ou lote','Conferir edital','A base não confirma as regras de disputa nem a composição do lote. Confira edital, termo de referência e anexos.',pn),
      ('3. Especificação','Conferir equivalência',
       (f"{ui.fmt(b['n_catmat'])} item(ns) com referência CATMAT no ZIP. O código não substitui a ficha técnica do produto." if b['n_catmat'] else 'Não há referência CATMAT utilizável para os itens desta contratação. Compare a descrição com o termo de referência.'),pn),
      ('4. Cotação e estoque','Sem comprovação','Busque cotação documentada de produto equivalente, na quantidade exigida, com validade e disponibilidade.',"<a href='/piloto'>Ver o piloto de catálogo</a>"),
      ('5. Frete e entrega','Sem comprovação','Confira destino, prazo e condições no edital. A UF do órgão não confirma onde entregar.',pn),
      ('6. Tributos e despesas','Sem comprovação','O cenário usa uma reserva fixa de 10%; não é apuração de tributos, embalagem ou outras despesas.',"<a href='/metodologia'>Ver métricas e fontes</a>")]
    return """<section class='p2check' id='pendencias'><h2>O que falta para decidir</h2><p class='subtle'>A ficha não confirma viabilidade. Use a lista na ordem abaixo.</p><ol class='p2grid'>""" + ''.join(
        f"<li class='panel'><span class='tone'>{status}</span><h3>{title}</h3><p>{reason}</p><p>{source}</p></li>"
        for title,status,reason,source in scope) + "</ol></section>"

def showcase(con,db,m,ui):
    a,=ui.rows(con,'from ficha_item where identidade=? and numero_item=?',list(COMPARAVEL))
    b,=ui.rows(con,'from ficha_item where identidade=? and numero_item=?',list(SIGILO))
    with ui.duckdb.connect(str(db.parent/'historico.duckdb'),read_only=True) as hc:
        h,=ui.rows(hc,'from casos where identidade=? and numero_item=? and sequencial=?',list(PASSADO))
    mny=ui.money
    cases=[
      ('01 · Comparação de preços','Mouse USB com fio',COMPARAVEL[0],
       ui.link('/licitacao',id=COMPARAVEL[0],item=COMPARAVEL[1]),
       f"Estimativa PNCP de {mny(a['estim_unit'])}/un. A mediana de {ui.fmt(a['catmat_n'])} contratações com o mesmo CATMAT e unidade é {mny(a['catmat_m'])}/un. O teto de compra no cenário é {mny(a['teto_unit'])}/un.",
       'Use a comparação para priorizar a investigação; confira o termo de referência e peça cotação.',
       'Fonte: estimativas PNCP e comparáveis CATMAT do ZIP de 02/12.'),
      ('02 · Dado insuficiente','Notebook com orçamento sigiloso',SIGILO[0],
       ui.link('/licitacao',id=SIGILO[0],item=SIGILO[1]),
       'Orçamento sigiloso na base. Sem estimativa utilizável, o painel não inventa teto de compra.',
       'Abra o edital para conferir especificação, lote e o que foi publicado sobre o orçamento.',
       'Fonte: indicador de sigilo do item no ZIP de 02/12.'),
      ('03 · Resultado homologado','Mouse USB no histórico',PASSADO[0],
       ui.link('/historico',id=PASSADO[0],item=PASSADO[1],seq=PASSADO[2]),
       f"Resultado homologado: {mny(h['preco_hom'])}/un. Receita simulada de {mny(h['receita'])} e teto de compra de {mny(h['teto_total'])}.",
       'O homologado é referência de venda, não prova de custo do vencedor nem de entrega efetiva.',
       f"Fonte: preço e quantidade homologados, {ui.H(h['origem'])}.")]
    html="""<p class='soft'><b>Da evidência à próxima ação.</b> Os casos vêm de uma base congelada. O painel funciona sem internet; os links oficiais abrem em outra aba quando houver conexão.</p><div class='p2grid demo-cards'>"""
    facts=[
        (f"Estimativa {mny(a['estim_unit'])}/un. · mediana CATMAT {mny(a['catmat_m'])}/un.",'Não confirma preço de fornecedor nem equivalência.','publicado'),
        ('Orçamento sigiloso. O teto de compra não é calculado.','Não permite concluir quanto o órgão pagaria.','pendente'),
        (f"Homologado {mny(h['preco_hom'])}/un. · teto simulado {mny(h['teto_total'])}.",'Não revela o custo do vencedor nem confirma entrega.','cenario')]
    for (tag,title,id,route,fact,action,source),(short,limit,kind) in zip(cases,facts,strict=True):
        html+=f"""<article class='panel p2case'> {visual.badge(tag,kind)}<h2>{title}</h2><p><b>O que mostra:</b> {short}</p><p><b>O que não prova:</b> {limit}</p>
          <details><summary>Próxima ação e fonte</summary><p>{fact}</p><p>{action}</p><p class='subtle'>{source}</p></details><div class='p2links'><a class='pill active' data-caso href='{route}'>Abrir ficha do caso</a>{pncp_link(id)}</div></article>"""
    html+="""</div><h2>Continue a demonstração</h2><nav class='pills' aria-label='Atalhos da demonstração'>
    <a class='pill' href='/?cat=ti&amp;ate=7&amp;o=prazo'>TI em 1 a 7 dias</a>
    <a class='pill' href='/?cat=escritorio&amp;ate=15&amp;o=prazo'>Escritório em 1 a 15 dias</a>
    <a class='pill' href='/piloto'>Piloto: comparar catálogo × teto</a>
    <a class='pill' href='/historico'>Abrir o histórico completo</a></nav>"""
    return ui.layout('Vitrine do Sillo','Três casos reais para explicar de onde vêm os números e o que ainda falta verificar.',html,m)

def pilot(con,m,ui):
    if m.get('amostra_publica'):
        return ui.layout('Piloto de compra','Catálogo não incorporado à amostra pública.',
                         "<p class='panel'>O código do piloto está incluído. Para experimentar com dados de fornecedor, prepare a base completa com um catálogo autorizado.</p><a href='/vitrine'>Voltar à Vitrine</a>",m)
    entries=ui.rows(con,'select p.*, i.qtd, i.teto_unit from piloto_p2 p join ficha_item i using(identidade,numero_item) order by ordem')
    cards=[]
    for a in entries:
        id,no=a['identidade'],a['numero_item']
        dest=ui.link('/licitacao',id=id,item=no)
        relation='abaixo' if a['valor_tabela']<a['teto_unit'] else 'acima' if a['valor_tabela']>a['teto_unit'] else 'igual ao'
        if relation!='igual ao': relation+=' do' # valor acima/abaixo do teto do cenário
        cards.append(f"""<article class='panel p2case' data-piloto>
          {visual.badge('Referência de compra, não cotação','pendente')}<h2>{ui.H(a['titulo'])}</h2>
          <p><b>Exigência que consta no ZIP:</b> {ui.H(a['exigencia'])} Quantidade: {ui.fmt(a['qtd'])} unidades.</p>
          <p><b>Modelo candidato:</b> {ui.H(a['produto'])}, código Coletek <code>{ui.H(a['sku'])}</code>.</p>
          <p><b>Preço de catálogo por unidade:</b> {visual.badge(ui.money(a['valor_tabela']),'publicado')} <span class='subtle'>(valor de tabela arredondado)</span>.<br>
             <b>Teto do cenário por unidade:</b> {visual.badge(ui.money(a['teto_unit']),'cenario')}. O valor de tabela fica {relation} teto.</p>
          <p><b>Não confirmado:</b> {ui.H(a['lacuna'])} A tabela não comprova estoque, preço para essa quantidade nem validade.</p>
          <p class='subtle'>Fonte: {ui.H(a['fonte'])}, cópia de {a['data_fonte'].strftime('%d/%m/%Y')}. Não usado no Simulador Histórico.</p>
          <p class='p2links'><a class='pill' href='{dest}'>Abrir ficha</a> {pncp_link(id)}</p></article>""")
    etapas=(ui.card('Itens triados',ui.fmt(len(entries)),'Casos do piloto')+
            ui.card('Itens com preço de catálogo',ui.fmt(len(entries)),'Um modelo candidato observado')+
            ui.card('Cotações válidas','0','Sem equivalência, validade e disponibilidade comprovadas')+
            ui.card('Custos completos','0','Sem cotação e despesas documentadas'))
    body=f"<section class='cards' aria-label='Etapas do piloto'>{etapas}</section>"+"""<div class='alert'><b>Sem custo total nem margem.</b> Estas referências são observações antigas de catálogo. Comparamos só os valores unitários, sem supor estoque ou escala e sem multiplicar pelo volume como se fosse proposta.</div><div class='p2grid'>"""+''.join(cards)+"""</div>
    <p><a href='/vitrine'>← Voltar à vitrine</a> · <a href='/historico?metodo=1'>Regras para aceitar uma cotação histórica</a></p>"""
    return ui.layout('Piloto de compra · Mouses USB','Três itens em unidade, mesma família de produto, conferidos contra o acervo local.',body,m)
