"""Compara o ranking e gera um lote cego para revisão humana."""
from argparse import ArgumentParser
from pathlib import Path
from random import Random
from statistics import median, quantiles
import csv
import json

from busca_ml import Piloto, ROOT, familia

# O grupo reservado não deve orientar ajustes até o modelo e critérios congelarem.
DESENVOLVIMENTO = (
    "notebook com 16 GB de RAM", "computador portátil com 8 GB de RAM",
    "laptop com SSD e webcam", "notebook corporativo tela 14 polegadas",
    "monitor 24 polegadas", "monitor 27 polegadas", "tela para computador 21,5 polegadas",
    "monitor com entrada HDMI", "mouse USB com fio", "rato óptico USB",
    "mouse sem fio bluetooth", "mouse ergonômico com rolagem",
    "teclado ABNT2 com fio", "keyboard ABNT2", "teclado sem fio com receptor",
    "teclado numérico USB", "notebook pelo menos 16 GB de RAM", "monitor IPS Full HD",
    "mouse óptico 1600 dpi", "teclado mecânico USB",
)
EXPLORATORIO = (
    "laptop com no mínimo 32 GB de RAM", "computador portátil com 4 GB de RAM",
    "notebook memória RAM 64 GB", "monitor de até 22 polegadas",
    "tela para computador 23,8 polegadas", "monitor gamer 144 Hz",
    "mouse USB-C sem fio", "rato de computador com fio",
    "keyboard USB padrão brasileiro", "teclado compacto bluetooth",
)


RESERVADO = (
    "laptop com 12 GB de RAM", "notebook memória RAM de 32 GB com HDMI",
    "computador portátil com no mínimo 8 GB de RAM", "monitor 19,5 polegadas",
    "monitor pelo menos 32 polegadas", "tela para computador com DisplayPort",
    "rato óptico sem fio", "mouse cabo USB 1200 DPI",
    "teclado layout ABNT1", "keyboard com fio ABNT2 sem teclado numérico",
)


def analisar(rows, esperado):
    return {
        "retornados": len(rows),
        "familia_reconhecida": sum(r["familia"] == esperado for r in rows),
        "especificacao_explicita_divergente": sum(r["regra"]=="diverge" and r["familia"]==esperado for r in rows),
        "especificacao_nao_confirmada": sum(r["regra"]=="nao_confirmado" and r["familia"]==esperado for r in rows),
        "especificacao_coincide_no_texto": sum(r["regra"]=="coincide" and r["familia"]==esperado for r in rows),
    }


def csv_seguro(value):
    s="" if value is None else str(value)
    return "'" + s if s.lstrip().startswith(("=", "+", "-", "@")) else s


def rodar(piloto, consultas, destino):
    destino.mkdir(parents=True, exist_ok=False)
    relatorio = []
    rotulagem = []
    gabarito = []
    for n, q in enumerate(consultas,1):
        r = piloto.buscar(q)
        bids = [x["id"] for x in r["textual"]]
        hids = [x["id"] for x in r["hibrida"]]
        tids = [x["id"] for x in r["textual_regras"]]
        relatorio.append({
            "consulta":q, "familia":familia(q), "textual":analisar(r["textual"], familia(q)),
            "textual_regras":analisar(r["textual_regras"], familia(q)),
            "hibrida":analisar(r["hibrida"], familia(q)),
            "ids_exclusivos_hibrida_vs_regras": len(set(hids)-set(tids)),
            "ids_exclusivos_hibrida": len(set(hids)-set(bids)),
            "ms_textual":round(r["ms_textual"],1), "ms_hibrida_total":round(r["ms_total"],1),
        })
        pool = {row["id"]: row for grupo in ("textual","textual_regras","hibrida") for row in r[grupo]}
        candidatos = sorted(pool.values(), key=lambda x:x["id"])
        Random(4217+n).shuffle(candidatos)
        for pos, row in enumerate(candidatos,1):
            id_blind = f"C{n:02d}-{pos:02d}"
            rotulagem.append([id_blind,q,row["descricao"],row["fonte"],row["orgao"],"",""])
            gabarito.append([id_blind,q,bids.index(row["id"])+1 if row["id"] in bids else "",
                             hids.index(row["id"])+1 if row["id"] in hids else "",
                             tids.index(row["id"])+1 if row["id"] in tids else ""])
    for nome, campos, dados in (
        ("revisao-cega.csv",["codigo","consulta","descricao_original","fonte","orgao","nota_0_1_2","observacao"],rotulagem),
        ("mapa-ranking.csv",["codigo","consulta","posicao_textual","posicao_hibrida","posicao_textual_regras"],gabarito),
    ):
        with (destino/nome).open("x", newline="", encoding="utf-8-sig") as out:
            csv.writer(out,delimiter=";").writerows([campos,*[[csv_seguro(v) for v in row] for row in dados]])
    total = {
        "consultas": len(consultas), "rotulos_humanos": 0, "linhas_revisar":len(rotulagem),
        "consultas_com_textual_vazia":sum(r["textual"]["retornados"]==0 for r in relatorio),
        "consultas_com_hibrida_nao_vazia":sum(r["hibrida"]["retornados"]>0 for r in relatorio),
        "itens_exclusivos_hibrida":sum(r["ids_exclusivos_hibrida"] for r in relatorio),
        "itens_exclusivos_hibrida_vs_regras":sum(r["ids_exclusivos_hibrida_vs_regras"] for r in relatorio),
    }
    for grupo, chave in (("textual", "ms_textual"), ("hibrida", "ms_hibrida_total")):
        total[grupo] = {k:sum(row[grupo][k] for row in relatorio) for k in relatorio[0][grupo]}
        tempos = [row[chave] for row in relatorio]
        total[grupo]["mediana_ms"] = round(median(tempos),1)
        total[grupo]["p95_ms"] = round(quantiles(tempos,n=20,method="inclusive")[18],1) if len(tempos)>1 else tempos[0]
    total["textual_regras"]={k:sum(row["textual_regras"][k] for row in relatorio) for k in relatorio[0]["textual_regras"]}
    with (destino/"auditoria.json").open("x",encoding="utf-8") as f:
        json.dump({"resumo":total,"casos":relatorio}, f, indent=2, ensure_ascii=False)
    print(json.dumps(total, ensure_ascii=False, indent=2), flush=True)


if __name__=="__main__":
    cli=ArgumentParser(description=__doc__)
    cli.add_argument("--acervo",type=Path,default=ROOT/"acervo_busca.sqlite")
    cli.add_argument("--vetores",type=Path,required=True)
    cli.add_argument("--cache",type=Path,default=ROOT/".ml-cache")
    cli.add_argument("--grupo",choices=("desenvolvimento","exploratorio","reservado","todos"),required=True)
    cli.add_argument("--saida",type=Path,required=True)
    args=cli.parse_args()
    consultas={"desenvolvimento":DESENVOLVIMENTO,"exploratorio":EXPLORATORIO,"reservado":RESERVADO,"todos":DESENVOLVIMENTO+RESERVADO}[args.grupo]
    rodar(Piloto(args.acervo,args.vetores,args.cache),consultas,args.saida)
