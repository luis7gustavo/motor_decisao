"""Gera bancos descartáveis a partir das amostras públicas versionadas."""
from argparse import ArgumentParser
from contextlib import closing
from pathlib import Path
import csv
import json
import sqlite3

import duckdb
from acervo_ui import normal
from preparar_acervo import SCHEMA

AMOSTRA = Path(__file__).resolve().parent.parent / "demo"


def preparar(saida):
    if saida.exists():
        raise FileExistsError("Escolha uma pasta de saída nova para preservar arquivos existentes.")
    saida.mkdir(parents=True)
    for nome, banco in (("atender","atender_real"),("historico","historico")):
        with duckdb.connect(str(saida/f"{banco}.duckdb")) as con:
            con.execute((AMOSTRA/f"{nome}.sql").read_text(encoding="utf-8"))
            if nome=="atender":
                campos = con.execute(
                    "select identidade,orgao,objeto,grupo,escore from painel order by identidade")
                with (saida/"fila_de_triagem.csv").open("x",encoding="utf-8-sig",newline="") as fp:
                    gravador = csv.writer(fp)
                    gravador.writerow([f[0] for f in campos.description])
                    gravador.writerows(campos.fetchall())
    itens = json.loads((AMOSTRA/"itens-pncp.json").read_text(encoding="utf-8"))
    with closing(sqlite3.connect(saida/"acervo_busca.sqlite")) as db:
        db.executescript(SCHEMA)
        db.executemany("""
            insert into itens(id,registro_id,conjunto,fonte,controle_pncp,numero_item,
                              descricao,texto_busca,orgao,orgao_busca,publicado,unidade,quantidade,arquivo)
            values(?,?,'pncp','pncp',?,?,?,?,?,?,?,?,?,'Amostra pública do Sillo / PNCP')
            """, [(i,str(i),controle,numero,descricao,normal(descricao),orgao,normal(orgao or ""),
                   data,unidade,quantidade) for i,controle,numero,descricao,orgao,data,unidade,quantidade in itens])
        db.execute("insert into busca(busca) values('rebuild')")
        db.executemany("insert into meta values(?,?)",[(k,json.dumps(v)) for k,v in (
            ("versao",1),("fontes",[["pncp",len(itens)]]),("itens",len(itens)),)])
        db.commit()
    return len(itens)


if __name__=="__main__":
    cli = ArgumentParser(description=__doc__)
    cli.add_argument("--saida",type=Path,default=Path("dados-demo"))
    a=cli.parse_args()
    try:
        print(f"Amostra preparada: {preparar(a.saida)} itens na busca. Abra a Vitrine pelo comando do README.")
    except FileExistsError as exc:
        cli.error(str(exc))
