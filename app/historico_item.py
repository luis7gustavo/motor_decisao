"""Liga um item oficial ao seu próprio resultado; não estima preço."""
from pathlib import Path
import re

import duckdb


def unidade(text):
    s = " ".join((text or "").split()).casefold()
    return "unidade" if s in {"un","und","unid","unidade","unidades"} else s


def candidatos(db, row):
    if (row["fonte"] != "pncp" or row["conjunto"] != "pncp"
            or not re.fullmatch(r"[0-9]{14}-1-[0-9]{6}/[0-9]{4}",row["controle_pncp"] or "")
            or type(row["numero_item"]) is not int or row["numero_item"] <= 0
            or not unidade(row["unidade"])):
        return []
    campos = ("sequencial","resultado","preco_hom","qtd","unidade","origem")
    with duckdb.connect(str(db), read_only=True) as con:
        dados = con.execute("""
            SELECT sequencial,resultado,preco_hom,qtd,unidade,origem
            FROM casos
            WHERE identidade=? AND numero_item=? AND resultado IS NOT NULL AND preco_hom>0 AND qtd>0
            ORDER BY resultado DESC, sequencial
            """, [row["controle_pncp"],row["numero_item"]]).fetchall()
    return [dict(zip(campos,d)) for d in dados if unidade(d[4]) == unidade(row["unidade"])]


def render(db, ui, row):
    if not Path(db).is_file() or row["conjunto"] != "pncp":
        return ""
    try:
        resultados = candidatos(db,row)
    except (duckdb.Error,OSError):
        return "<p class='subtle'>Histórico temporariamente indisponível. A ficha e sua fonte continuam acessíveis.</p>"
    if not resultados:
        return ""
    partes = []
    for r in resultados[:5]:
        href = ui.link("/historico",id=row["controle_pncp"],item=row["numero_item"],seq=r["sequencial"])
        partes.append(f"<li>{ui.H(ui.money(r['preco_hom']))} por {ui.H(r['unidade'])} · "
                      f"{ui.H(ui.dt(r['resultado']))} · {ui.H(r['origem'])} · <a href='{href}'>Abrir resultado {r['sequencial']}</a></li>")
    limite = "<p>Exibindo até cinco resultados. Não somamos sequências distintas.</p>" if len(resultados)>5 else ""
    return f"""<section class='panel ev-panel'>
      <h2>Homologação deste item no acervo</h2>
      <p>Vínculo pelo controle PNCP, número do item e unidade. Valores históricos não provam custo, pagamento ou equivalência com outros itens.</p>
      <ul>{''.join(partes)}</ul>{limite}</section>"""
