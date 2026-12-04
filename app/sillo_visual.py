"""Reusable rendering helpers for the offline dashboard."""
from pathlib import Path
CSS=Path(__file__).with_name('sillo_visual.css').read_text(encoding='utf-8')

def badge(label,kind):
    return f"<span class='badge tipo-{kind}'>{label}</span>"

def action(ident):
    from vitrine_p2 import pncp_url
    url=pncp_url(ident)
    if not url: return 'Link direto PNCP não disponível'
    return f"<a class='p2-cta' href='{url}' target='_blank' rel='noopener noreferrer' title='PNCP oficial'>Abrir no PNCP ↗</a>"

def tile(title,value,detail,kind):
    return f"<article class='money-tile tipo-{kind}'><h3>{title}</h3><strong>{value}</strong><p>{detail}</p></article>"

def financial(ui,item):
    if item is None:
        return "<p class='soft'>Nenhum item disponível para mostrar valores de referência.</p>"
    sale=item['alvo_unit']; ceiling=item['teto_unit']
    unit=ui.H(item['unidade']) if item['unidade'] else 'unidade do item'
    note="Preço de venda usado no cenário, não uma oferta." if sale is not None else ('Orçamento sigiloso no ZIP.' if item['orcamento_sigiloso'] else 'Sem estimativa utilizável para o item.')
    tots=f"Total no cenário: {ui.money(item['teto_total'])}." if ceiling is not None else "Sem referência válida para calcular."
    legend=f"<p class='item-selection'><b>Valores do item {ui.H(item['numero_item'])}</b> · {ui.H((item['descricao'] or 'Sem descrição')[:126])} · {unit}.</p>"
    return legend+"<section class='money-triplet' aria-label='Referência, teto e custo'>"+tile('Referência de venda',ui.money(sale) if sale is not None else 'Indisponível',note,'cenario' if sale is not None else 'indisponivel')+tile('Teto de compra',ui.money(ceiling) if ceiling is not None else 'Indisponível',tots,'cenario' if ceiling is not None else 'indisponivel')+tile('Custo documentado','Não comprovado','Sem cotação, entrega e despesas verificadas.','indisponivel')+"</section>"

def historical(ui,a,unit_money):
    nivel=a['nivel']
    if a['custo_total'] is not None:
        cost=tile('Custo documentado',ui.money(a['custo_total']),'Estimativa com cotação e despesas documentadas.','publicado')
    elif a['custo_conhecido'] is not None:
        cost=tile('Custo documentado',ui.money(a['custo_conhecido']),'Subtotal parcial; custo total não comprovado.','pendente')
    else:
        cost=tile('Custo documentado','Não comprovado','Sem cotação de produto válida na época.','indisponivel')
    return ("<section class='money-triplet' aria-label='Referência, teto e custo'>"
           +tile('Referência de venda',unit_money(a['preco_hom']),'Por unidade, homologado no PNCP.','publicado')
           +tile('Teto de compra',unit_money(a['teto_unit']),f"Por unidade · {ui.money(a['teto_total'])} no total do cenário.",'cenario')
           +cost+"</section>")

def table(labels,rows,empty):
    header=''.join(f"<th scope='col' role='columnheader'>{label}</th>" for label in labels)
    data=rows or f"<tr role='row'><td role='cell' colspan='{len(labels)}'>{empty}</td></tr>"
    return f"<div class='scroller adaptavel-box'><table class='lista-adaptavel' role='table'><thead role='rowgroup'><tr role='row'>{header}</tr></thead><tbody role='rowgroup'>{data}</tbody></table></div>"
def row(labels,cells):
    return "<tr role='row'>"+''.join(f"<td role='cell' class='{cls}' data-label='{label}'>{body}</td>" for label,(cls,body) in zip(labels,cells,strict=True))+"</tr>"
