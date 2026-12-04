"""Interface de leitura do Simulador Histórico."""
from decimal import Decimal
import csv
import io
from vitrine_p2 import pncp_link
import proxima_acao
import sillo_visual as visual

LEVELS={'todos':'Todos','estimado':'Custo estimado','parcial':'Custo parcial','teto':'Só teto de compra'}
GAPS={'frete':'frete','tributos':'tributos','embalagem':'embalagem','outros':'outros custos'}
def render(con,q,m,ui):
    H,fmt,money,link,card,pager,layout=(getattr(ui,k) for k in ('H','fmt','money','link','card','pager','layout'))
    route='/historico'
    def rn(s,p=None): return ui.rows(con,s,p)
    def um(v):
        if v is None: return '—'
        digits=max(2,-Decimal(v).normalize().as_tuple().exponent)
        return 'R$ '+fmt(v,digits)
    if q.get('metodo') == ['1']:
        conf=rn('from configuracao')[0]
        files=''.join(f"<li>{H(x['arquivo'])}<br><code>{H(x['sha256'])}</code></li>" for x in rn('from fontes'))
        body=f"""<p><a href='{route}'>← Voltar ao simulador</a></p>
        <section class='facts'><article class='panel'><h3>Seleção do histórico</h3>
        <p>Materiais com resultado informado e não cancelado, valor unitário e quantidade homologada positivos, unidade registrada e encerramento anterior a {conf['referencia'].strftime('%d/%m/%Y')}.
        A data do resultado deve estar entre o dia civil de encerramento e a data-base, inclusive. Resultados de serviços ou datas inválidas ficam fora.</p>
        <p>Uma linha por contratação, item e sequencial de resultado. O ZIP tem prioridade quando a chave coincide. O CSV complementar cruza as três tabelas pelo ID PNCP e número do item, com conferência do ID do item quando disponível.</p>
        <p>Soma de lotes e fornecedores não é feita: os registros podem representar alternativas, e o edital não está confirmado. Grupo do CSV, quando disponível, é apenas contexto. Em registro de preços, homologação não comprova execução.</p></article>
        <article class='panel'><h3>Regras financeiras</h3>
        <p>Receita simulada = preço homologado × quantidade homologada, não faturamento. Teto de custo total = 85% dessa receita (margem-alvo de 15%). Teto de compra do produto = 75%, se reservar 10% para despesas. Tetos são arredondados para baixo e os totais calculados antes de arredondar a unidade.</p>
        <p>O custo estimado usa cotação documentada e vinculada ao mesmo resultado, com equivalência conferida, quantidade exata, coleta nos 90 dias anteriores e validade até o encerramento. Uma cotação com data do próprio dia é rejeitada porque não comprova anterioridade.</p>
        <p>Quando várias cotações passam, prioriza a mais completa, depois a mais recente, depois o menor preço unitário. Não mistura cotações de fornecedores diferentes. Custo total e margem só saem com frete, tributos, embalagem e outros custos documentados; zero só é usado se declarado na fonte.</p>
        <p>Preço homologado fornece a referência de venda conhecida depois do pregão; não é dado disponível para prever o resultado e não é custo do vencedor.</p></article></section>
        <details open><summary>Arquivos de origem e hashes</summary><ul>{files}</ul></details>"""
        return layout('Método do Simulador Histórico','Regras, limites e arquivos usados.',body,m)
    k=q.get('nivel',['todos'])[0]
    if k not in LEVELS: k='todos'
    identity=q.get('id',[''])[0]
    if len(identity)>90: return None
    item=q.get('item',[''])[0]
    seq=q.get('seq',[''])[0]
    if item or seq:
        if not identity or not item.isascii() or not item.isdecimal() or not seq.isascii() or not seq.isdecimal() or max(len(item),len(seq))>12: return None
        got=rn('from casos where identidade=? and numero_item=? and sequencial=?',[identity,int(item),int(seq)])
        if not got: return None
        a=got[0]
        cost=(f"<p><b>Produto:</b> {money(a['custo_produto'])} ({um(a['cotacao_unit'])} por unidade)</p>"
              f"<p><b>Cotação:</b> {H(a['cotacao_data'])} · {H(a['cotacao_fonte'])}</p>" if a['cotacao_data'] else
              "<p>Não há cotação de fornecedor comprovada para este caso. O preço homologado não é custo de aquisição.</p>")
        extra=''.join(f"<p><b>{label.capitalize()}:</b> {money(a[key]) if a[key] is not None else 'não comprovado'}</p>" for key,label in GAPS.items())
        more=f"<p><b>Subtotal com evidência:</b> {money(a['custo_conhecido'])}</p>" if a['custo_conhecido'] is not None else ''
        if a['nivel']=='estimado':
            more+=f"<p><b>Custo total estimado:</b> {money(a['custo_total'])}</p><p><b>Resultado simulado:</b> {money(a['lucro'])} · margem {ui.percentage(a['margem_pct'])}</p>"
        else:
            more+=f"<p><b>Falta comprovar:</b> {H(a['faltam'])}. Custo total, resultado e margem indisponíveis.</p>"
        srp="Registro de preços: quantidade homologada não é compra efetiva." if a['srp'] else "Resultado informado não comprova entrega ou pagamento."
        group=f" · grupo informado {fmt(a['grupo'])}" if a['grupo'] else ''
        body=f"""<p><a href='{link(route,id=identity)}'>← Outros resultados da contratação</a> · {pncp_link(identity)} · <a href='{route}'>Ver histórico</a></p>
        {proxima_acao.passado(ui,m,a)}
        <div class='alert'><b>{H(LEVELS[a['nivel']])}.</b> {srp} Não confirma viabilidade, edital nem execução do lote.</div>
        <p><code>{H(identity)}</code> · {H(a['modalidade'])} · {H(a['uf'])} · {H(a['origem'])} · item {fmt(a['numero_item'])} · resultado nº {fmt(a['sequencial'])}{group}</p>
        <p>Encerramento: {a['encerramento'].strftime('%d/%m/%Y')} · resultado: {a['resultado'].strftime('%d/%m/%Y')} · quantidade homologada: {fmt(a['qtd'],max(3,-a['qtd'].normalize().as_tuple().exponent))} {H(a['unidade'])}.</p>
         {visual.historical(ui,a,um)}
        <p class='subtle'><b>Receita simulada:</b> {money(a['receita'])} · <b>Limite de custo total:</b> {money(a['teto_custo'])} para a margem-alvo de 15%.</p>
        <section class='facts'><article class='panel'><h3>Evidência de custo</h3>{cost}{extra}{more}</article>
        <article class='panel'><h3>De onde vem o teto</h3><p><b>Reserva de despesas (10%):</b> {money(a['reserva'])}.</p><p><b>Lucro-alvo (15%):</b> {money(a['lucro_alvo'])}.</p>
        <p>Depois de separar reserva e lucro-alvo, restam 75% para comprar o produto. Não é preço praticado e não depende de preencher campos.</p>
        <p><a href='{link(route,metodo=1)}'>Ver fontes e regras completas</a></p></article></section>"""
        return layout(a['descricao'] or 'Resultado histórico',a['objeto'] or 'Ficha histórica do item',body,m)
    clauses,params=[],[]
    if k!='todos': clauses.append('nivel=?');params.append(k)
    if identity: clauses.append('identidade=?');params.append(identity)
    where=' where '+' and '.join(clauses) if clauses else ''
    total=rn('select count(*) n from casos'+where,params)[0]['n']
    n=max(1,(total+ui.PAGE-1)//ui.PAGE)
    p=min(n,ui.pag(q.get('p',['1'])[0]))
    records=rn('from casos'+where+' order by encerramento desc, identidade,numero_item,sequencial limit ? offset ?',params+[ui.PAGE,(p-1)*ui.PAGE])
    s=rn('from resumo')[0]
    pills=''.join(f"<a class='pill {'active' if l==k else ''}' href='{link(route,nivel=l,**({'id':identity} if identity else {}))}'>{H(label)}</a>" for l,label in LEVELS.items())
    labels=('Item e resultado','Encerramento','Receita simulada','Teto do produto','Custo total estimado','Evidência')
    trs=[]
    for a in records:
        url=link(route,id=a['identidade'],item=a['numero_item'],seq=a['sequencial'])
        detail=f"<a href='{url}'>{H((a['descricao'] or 'Item sem descrição')[:240])}</a><span class='meta'>{H(a['identidade'])} · {H(a['modalidade'])} · {H(a['uf'])} · item {fmt(a['numero_item'])} · resultado {fmt(a['sequencial'])} · {H(a['origem'])}</span>"
        cost=visual.badge(money(a['custo_total']),'publicado') if a['custo_total'] is not None else visual.badge('Indisponível','indisponivel')
        level=visual.badge(H(LEVELS[a['nivel']]),'pendente' if a['nivel'] in ('teto','parcial') else 'publicado')
        trs.append(visual.row(labels,(('tbltext',detail),('num',a['encerramento'].strftime('%d/%m/%Y')),('num',visual.badge(money(a['receita']),'cenario')),('num',visual.badge(money(a['teto_total']),'cenario')),('num',cost),('next-list',level))))
    table=visual.table(labels,''.join(trs),'Nenhum resultado com esse nível de evidência.')
    navparams={'nivel':k,**({'id':identity} if identity else {})}
    body=f"""<div class='alert'><b>Preço homologado não é custo de fornecedor.</b> O simulador mostra o teto para a margem-alvo de 15% e só apresenta custo quando há cotação válida documentada.</div>
    <section class='cards'>{card('Resultados analisados',fmt(s['n']),f"{fmt(s['itens'])} itens em {fmt(s['compras'])} contratações")}
    {card('Com custo estimado',fmt(s['estimados']),'Cotação e despesas documentadas')}{card('Com custo parcial',fmt(s['parciais']),'Faltam despesas documentadas')}{card('Apenas teto',fmt(s['tetos']),'Sem cotação válida no recorte')}</section>
    <p>Encerramentos: {s['inicio'].strftime('%d/%m/%Y')} a {s['fim'].strftime('%d/%m/%Y')} · {fmt(s['complemento'])} resultados do CSV complementar.
    <a href='{link(route,metodo=1)}'>Método e fontes</a> · <a href='/historico.csv'>Baixar CSV de todo o histórico</a></p>
    <div class='provenance-key' aria-label='Legenda'>{visual.badge('Dado documentado','publicado')} {visual.badge('Valor de cenário','cenario')} {visual.badge('A confirmar','pendente')} {visual.badge('Indisponível','indisponivel')}</div>
    <h2>{'Resultados da contratação: '+H(identity) if identity else 'Resultados de licitações históricas'}</h2>
    <nav class='pills' aria-label='Níveis de evidência'>{pills}</nav><p class='subtle'>{fmt(total)} registros. Registros do mesmo item não são somados.</p>
    {table}
    {pager(p,n,route,**navparams)}"""
    return layout('Simulador Histórico','Custos documentados quando existem. Tetos retrospectivos quando não existem.',body,m)

def export_csv(con):
    cur=con.execute('select * from casos order by identidade,numero_item,sequencial')
    out=io.StringIO(newline='')
    w=csv.writer(out,delimiter=';')
    w.writerow([i[0] for i in cur.description])
    for vals in cur.fetchall():
        converted=[]
        for value in vals:
            if isinstance(value,Decimal): value=format(value,'f').replace('.',',')
            elif isinstance(value,str) and value.lstrip().startswith(('=','+','-','@')): value="'"+value
            converted.append(value)
        w.writerow(converted)
    return out.getvalue().encode('utf-8-sig')
