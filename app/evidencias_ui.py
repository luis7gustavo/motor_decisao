"""Evidência curada, local e restrita à identidade da contratação."""
from datetime import datetime
import json
from pathlib import Path
import re

CONTROLE = re.compile(r"([0-9]{14})-1-([0-9]{6})/([0-9]{4})")
CAMPOS = {
    "objeto": "Objeto e especificações",
    "disputa": "Critério ou forma da disputa",
    "sessao": "Sessão informada no documento",
    "local": "Local de entrega",
    "prazo": "Prazo de entrega",
    "restricoes": "Restrições e exigências",
}
CONFIRMADO = "confirmado_no_documento_consultado"
PENDENTE = "nao_confirmado"
LIMITE = 1024 * 1024


def texto(value, limite=700):
    return isinstance(value, str) and 0 < len(value) <= limite and bool(value.strip())


def validar(ficha):
    match = CONTROLE.fullmatch(ficha["identidade"])
    if not match or ficha["vigencia"] != "nao_verificada":
        raise ValueError
    cnpj, compra, ano = match.groups()
    doc = ficha["documento"]
    if type(doc["doc"]) is not int or doc["doc"] < 1:
        raise ValueError
    host = "https://pncp.gov.br"
    pdf = f"{host}/api/pncp/v1/orgaos/{cnpj}/compras/{ano}/{int(compra)}/arquivos/{doc['doc']}"
    portal = f"{host}/app/editais/{cnpj}/{ano}/{int(compra)}"
    if doc["url"] != pdf or ficha["portal"] != portal:
        raise ValueError
    if not re.fullmatch("[0-9a-f]{64}", doc["sha256"]):
        raise ValueError
    if type(doc["n_paginas"]) is not int or doc["n_paginas"] < 1:
        raise ValueError
    if not texto(doc["titulo"], 300) or not texto(ficha["orgao_pncp"], 300):
        raise ValueError
    consulta = datetime.fromisoformat(ficha["consultado_em_utc"])
    if consulta.utcoffset() is None or consulta.utcoffset().total_seconds() != 0:
        raise ValueError
    if set(ficha["campos"]) != set(CAMPOS):
        raise ValueError
    for campo in ficha["campos"].values():
        if campo["estado"] == PENDENTE:
            if not texto(campo["motivo"]):
                raise ValueError
            continue
        if campo["estado"] != CONFIRMADO:
            raise ValueError
        pagina = campo["pagina_pdf"]
        if type(pagina) is not int or not 1 <= pagina <= doc["n_paginas"]:
            raise ValueError
        if campo["url_pagina"] != f"{pdf}#page={pagina}":
            raise ValueError
        if not texto(campo["resumo"]) or not texto(campo["trecho"]):
            raise ValueError
    return ficha


def carregar(arquivo):
    """Valida formato e origem do lote; não sugere que a versão segue vigente."""
    if arquivo is None:
        return {}
    try:
        with Path(arquivo).open("rb") as src:
            raw = src.read(LIMITE + 1)
        if len(raw) > LIMITE:
            raise ValueError
        dados = json.loads(raw.decode("utf-8-sig"))
        if not isinstance(dados, list) or not dados:
            raise ValueError
        fichas = {}
        for entrada in dados:
            ficha = validar(entrada)
            identidade = ficha["identidade"]
            if identidade in fichas:
                raise ValueError
            fichas[identidade] = ficha
        return fichas
    except (OSError, ValueError, TypeError, KeyError, AttributeError, RecursionError):
        raise ValueError("Não foi possível carregar o lote local de evidências. Confira o arquivo e o formato.") from None


def encontrar(fichas, fonte, conjunto, controle):
    # Uma identidade de outra fonte não comprova correspondência de item/contratação.
    return fichas.get(controle) if fonte == conjunto == "pncp" else None


def bloco(ui, ficha, portal=None):
    h = ui.H
    if ficha is None:
        destino = f"<p><a href='{h(portal)}' target='_blank' rel='noopener noreferrer'>Consultar a contratação no PNCP</a></p>" if portal else ""
        return f"""<section class='panel ev-panel'><h2>Evidências do edital</h2>
        <p>Sem ficha de evidências associada a este registro. Isso não significa que o edital não exista.</p>
        <h3>Próxima ação</h3><p>Consulte a fonte oficial da contratação e confirme o edital e seus anexos antes de cotar.</p>{destino}</section>"""
    doc = ficha["documento"]
    campos = ficha["campos"]
    pendentes = [label for chave, label in CAMPOS.items() if campos[chave]["estado"] == PENDENTE]
    n = len(CAMPOS) - len(pendentes)
    cards = []
    for chave, label in CAMPOS.items():
        campo = campos[chave]
        if campo["estado"] == CONFIRMADO:
            detalhe = f"""<p class='ev-confirmado'>Confirmado no PDF consultado</p>
            <p>{h(campo['resumo'])}</p><blockquote>{h(campo['trecho'])}</blockquote>
            <a href='{h(campo['url_pagina'])}' target='_blank' rel='noopener noreferrer'>Abrir PDF na página {campo['pagina_pdf']}</a>"""
        else:
            detalhe = f"<p class='ev-pendente'>Não confirmado</p><p>{h(campo['motivo'])}</p>"
        cards.append(f"<article><h3>{h(label)}</h3>{detalhe}</article>")
    revisar = (
        f"Na versão atual e nos anexos, confira os campos não confirmados: {h(', '.join(pendentes).lower())}."
        if pendentes else "Confira se os requisitos exibidos se aplicam ao item ou lote escolhido."
    )
    return f"""<section class='panel ev-panel' id='evidencias' aria-labelledby='ev-title'>
      <h2 id='ev-title'>Evidências do edital</h2>
      <p><b>{n} de {len(CAMPOS)} campos confirmados no PDF consultado</b> · {h(ficha['identidade'])}</p>
      <p>Estas evidências são da <b>contratação</b>, não de cada item. A vigência e a existência de retificações não foram verificadas.</p>
      <div class='ev-grid'>{''.join(cards)}</div>
      <div class='p2-next'><h3>Próxima ação</h3>
      <ol><li>Abra o PNCP e confirme a situação atual, os anexos e eventuais retificações.</li>
      <li>{revisar}</li><li>Só avance para a cotação depois de conferir a especificação e as condições do item ou lote no edital vigente.</li></ol>
      <p><a class='pill' href='{h(ficha['portal'])}' target='_blank' rel='noopener noreferrer'>Conferir versão atual no PNCP</a></p></div>
      <details><summary>Documento e rastreabilidade</summary>
      <p><a href='{h(doc['url'])}' target='_blank' rel='noopener noreferrer'>{h(doc['titulo'])}</a> · {doc['n_paginas']} páginas</p>
      <p>Consulta registrada em {ui.dt(ficha['consultado_em_utc'])} (UTC). Páginas indicadas pela posição física no PDF.</p>
      <p>SHA-256: <code>{h(doc['sha256'])}</code></p></details></section>"""


CSS = """
.ev-panel{margin:16px 0;overflow-wrap:anywhere}.ev-panel>h2{margin-top:0}
.ev-grid{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:10px;margin:16px 0}
.ev-grid article{padding:13px 15px;border:1px solid var(--line);border-radius:9px}
.ev-grid article h3,.ev-panel .p2-next h3{margin:0 0 7px}
.ev-confirmado,.ev-pendente{font-weight:750}
.ev-confirmado{color:#155b50}.ev-pendente{color:#773926}
.ev-grid blockquote{margin:8px 0;padding:5px 10px;border-left:3px solid var(--line);color:var(--muted);font-size:.92rem}
.ev-amostra ul{margin:10px 0;padding-left:1.4rem}.ev-amostra li{margin:8px 0}
@media(max-width:640px){.ev-grid{grid-template-columns:minmax(0,1fr)}}
"""
