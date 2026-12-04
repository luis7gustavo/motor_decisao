"""Regras explicáveis de triagem; não confirmam prazo ou viabilidade."""
from sillo_visual import action

def regra(licitacao, item=None):
    b=licitacao
    if b.get('grupo')=='encerrada':
        return ('Consulte os resultados históricos',
                'O prazo no acervo é anterior à data-base. Se houver homologação, use-a apenas como referência de venda.',
                'historico')
    if b.get('grupo') in ('restrita','incerto','atipico') or b.get('dia_encerramento') is None:
        return ('Verifique a situação no PNCP',
                'Há restrição, data incerta ou prazo atípico no acervo. Não trate esta oportunidade como aberta.',
                'pncp')
    if b.get('grupo')=='futura':
        return ('Confirme a abertura das propostas',
                'O acervo indica recebimento futuro. Confirme a data e a hora na publicação oficial antes de planejar o envio.',
                'pncp')
    if (item and item.get('orcamento_sigiloso')) or (not item and b.get('n_itens',0)>0 and b.get('n_sigiloso',0)==b['n_itens']):
        return ('Confira o orçamento no edital',
                'O item analisado ou todos os itens observados estão com orçamento sigiloso. Não use zero como preço nem calcule um teto sem estimativa válida.',
                'pncp')
    if (item and item.get('estim_unit') is None) or (not item and not b.get('n_itens_com_estimativa')):
        return ('Procure uma estimativa verificável',
                'Não há preço público utilizável para o recorte exibido. Confira edital e anexos antes de simular.',
                'pncp')
    return ('Confira se a disputa é por item ou lote',
            'A estimativa ou o comparável ajuda a fazer a triagem, mas não confirma que o item pode ser disputado separadamente. Confirme edital e prazo antes de cotar.',
            'check')

def bloco(ui,m,ident,proxima,situacao,evidencia,recorte=None):
    titulo,motivo,dest=proxima
    links=action(ident)
    if dest=='historico': links=f"<a href='{ui.link('/historico',id=ident)}'>Ver resultados desta contratação</a> · "+links
    if dest=='check': links+=" · <a href='#pendencias'>Ver o que falta</a>"
    label=f" · item {ui.H(recorte)}" if recorte is not None else ''
    return f"""<section class='p2-next' aria-labelledby='p2-next-title'>
       <p class='subtle'><b>Próxima ação{label}</b> · Orientação de triagem</p>
       <h2 id='p2-next-title'>{ui.H(titulo)}</h2><p>{ui.H(motivo)}</p><p>{links}</p>
       <dl class='p2-next-facts'><div><dt>Situação no acervo PNCP</dt><dd>{ui.H(situacao)}</dd></div>
       <div><dt>Evidência disponível</dt><dd>{ui.H(evidencia)}</dd></div>
       <div><dt>Atualização</dt><dd>Data-base: {ui.dt(m['referencia_civil'])}. Consulta oficial não registrada nesta versão.</dd></div></dl></section>"""

def contratacao(ui,b,m,item=None):
    situacao=(b.get('situacao') or 'Sem situação na base')+' · Prazo no ZIP: '+(ui.dt(b['dia_encerramento']) if b.get('dia_encerramento') else 'não informado')
    if item:
        tags=['orçamento sigiloso' if item.get('orcamento_sigiloso') else 'estimativa disponível' if item.get('estim_unit') is not None else 'sem estimativa utilizável']
        if item.get('catmat_m') is not None: tags.append(ui.fmt(item.get('catmat_n'))+' comparáveis CATMAT')
        if item.get('hom_comp_unit') is not None: tags.append(ui.fmt(item.get('hom_comp_n'))+' comparáveis homologados')
        evid='; '.join(tags)+'. Não comprova custo ou disponibilidade.'
    else:
        evid=f"{ui.fmt(b['escore'])}/100 na base; {ui.fmt(b['n_itens_com_estimativa'])} de {ui.fmt(b['n_itens'])} itens com preço calculável. Não é nota de viabilidade."
    return bloco(ui,m,b['identidade'],regra(b,item),situacao,evid,item['numero_item'] if item else None)

def passado(ui,m,a):
    nivel=a['nivel']
    if nivel=='teto':
        action=('Compare o teto com uma cotação da época','O homologado sustenta a receita simulada, mas não há cotação válida para afirmar quanto teria custado atender.','pncp')
        e='Preço e quantidade homologados; custo não comprovado.'
    elif nivel=='parcial':
        action=('Busque os custos que faltam','O subtotal documentado não inclui todos os custos. Ainda não dá para calcular o resultado completo.','pncp')
        e='Cotação da época e parte das despesas documentadas.'
    else:
        action=('Confira as premissas do custo estimado','O resultado é uma simulação retrospectiva com cotação e despesas documentadas, não lucro apurado nem execução comprovada.','pncp')
        e='Cotação da época e despesas documentadas no recorte.'
    sit='Resultado registrado em '+a['resultado'].strftime('%d/%m/%Y')+' · '+a['origem']
    return bloco(ui,m,a['identidade'],action,sit,e,a['numero_item'])
