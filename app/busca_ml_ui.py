"""Visualização do experimento, separada da busca padrão."""
from threading import BoundedSemaphore
import sqlite3

SLOTS = BoundedSemaphore(2)
CSS = """
.ml-mode{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:14px}
.ml-col{min-width:0}.ml-result{margin:10px 0;overflow-wrap:anywhere}
.ml-result h3{font-size:1rem;margin:5px 0}.ml-result p{margin-bottom:5px}
.ml-chip{display:inline-block;border-radius:5px;padding:2px 6px;font-size:.8rem;font-weight:700;background:#e8f3ea}
.ml-aviso{background:#f9e7df;color:#773926}
@media(max-width:850px){.ml-mode{grid-template-columns:1fr}}
"""
LABELS = {
    "coincide":"Valor informado coincide com o filtro",
    "diverge":"Valor informado diverge do filtro",
    "nao_confirmado":"Especificação não confirmada",
    "sem_requisito":"Sem especificação verificável na busca",
}
EXEMPLOS = ("computador portátil com 16 GB de RAM", "monitor 24 polegadas", "rato óptico USB", "keyboard ABNT2")


def resultados(ui, titulo, lista, hibrida, q):
    h = ui.H
    itens = []
    for v in lista:
        d = v["descricao"]
        desc = d[:260] + ("…" if len(d) > 260 else "")
        status = LABELS[v["regra"]]
        cor = " ml-aviso" if v["regra"] in ("diverge","nao_confirmado") else ""
        href = ui.link("/acervo/item",id=v["id"])
        explicacao = " · ".join(f"{k}: {LABELS[s].lower()}" for k,s in v.get("checagens",{}).items())
        criterios = f"<p class='subtle'>{h(explicacao)}</p>" if explicacao else ""
        itens.append(f"""<article class='panel ml-result'>
            <span class='tone'>{h(ui.acervo_ui.nome(v['fonte']))}</span>
            <span class='ml-chip{cor}'>{h(status)}</span>
            <h3><a href='{href}'>{h(desc)}</a></h3>
            <p class='subtle'>{h(v['orgao'] or 'Órgão não informado')}{' · ' + h(v['metodo']) if hibrida else ''}</p>
            {criterios}<a href='{href}'>Abrir ficha e origem do item</a>
            </article>""")
    vazio = "Nenhum candidato no recorte para esta consulta." if hibrida else "Nenhum item encontrado pela busca textual."
    corpo = "".join(itens) or f"<p class='panel'>{vazio}</p>"
    return f"<section class='ml-col'><h2>{h(titulo)}</h2>{corpo}</section>"


def render(piloto, q, ui, m):
    if piloto is None:
        return 404, ui.layout(
            "Piloto de busca não habilitado","A busca textual continua disponível.",
            "<p><a href='/acervo'>Abrir Explorar acervo</a></p>", m,area="acervo")
    raw = q.get("q", [""])
    invalida = len(raw) != 1 or len(raw[0]) > 140
    termo = "" if invalida else raw[0].strip()
    h = ui.H
    cabecalho = f"""<p><a class='pill' href='/acervo'>← Voltar ao acervo</a></p>
        <p class='soft'><b>Experimento em sandbox.</b> O painel compara a busca de texto do acervo com IA local em um recorte de {ui.fmt(len(piloto.ids))} itens de TI.
        Semelhança não comprova equivalência técnica, preço ou licitação aberta.</p>
        <form class='panel acv-form' action='/acervo/lab' method='get' role='search'>
          <div class='acv-query'><label for='ml-q'>O que você quer encontrar?</label>
          <div><input id='ml-q' name='q' type='search' maxlength='140' value='{h(termo)}' placeholder='Ex.: notebook com 16 GB de RAM' required>
          <button type='submit'>Comparar buscas</button></div></div>
          <p class='subtle'>Para testar um filtro de memória, escreva “16 GB de RAM”. Em “monitor 24 polegadas”, o tamanho é conferido quando aparece sem ambiguidade na descrição. Para mouses e teclados, também são conferidos fio e padrão ABNT1/ABNT2 quando declarados.</p>
        </form>"""
    exemplos = "<div class='pills'>"+''.join(f"<a class='pill' href='{ui.link('/acervo/lab',q=x)}'>{h(x)}</a>" for x in EXEMPLOS)+"</div>"
    status = 200
    corpo = exemplos
    if invalida:
        status = 400
        corpo += "<p class='alert'>Use um único termo de busca de até 140 caracteres.</p>"
    elif termo:
        if not SLOTS.acquire(blocking=False):
            status = 503
            corpo += "<p class='alert'>O piloto está ocupado. Tente novamente daqui a pouco.</p>"
        else:
            try:
                r = piloto.buscar(termo)
                if not r["familia"]:
                    corpo += "<p class='soft'>A comparação semântica cobre apenas notebooks, monitores, mouses e teclados.</p>"
                else:
                    ign = r["divergencias_detectadas"]
                    corpo += (f"<p class='subtle'>{ign} candidatos da família com divergência explícita ficaram fora da busca híbrida. "
                              "Os campos ausentes ou ambíguos não são confirmados.</p>")
                    if r.get("kits_ocultados"):
                        corpo += f"<p class='subtle'>{r['kits_ocultados']} kits mistos ficaram fora da busca por um item avulso.</p>"
                corpo += ("<div class='ml-mode'>"+resultados(ui,"Busca textual",r["textual"],False,termo)
                          +resultados(ui,"Busca híbrida de TI",r["hibrida"],True,termo)+"</div>")
            except ValueError as exc:
                status = 400
                corpo += f"<p class='alert'>{h(exc)}</p>"
            except sqlite3.Error:
                status = 503
                corpo += "<p class='alert'>A consulta não pôde ser concluída. Tente uma busca mais específica.</p>"
            finally:
                SLOTS.release()
    return status,ui.layout("Laboratório de busca híbrida","Compare a ordem dos resultados e confira a origem.",cabecalho+corpo,m,area="acervo")
