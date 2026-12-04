"""Mede ranking após revisão cega; nunca preenche relevância ausente."""
from argparse import ArgumentParser
from collections import defaultdict
from math import log2
from pathlib import Path
from statistics import mean
import csv
import json


def ler(path):
    with path.open(encoding="utf-8-sig",newline="") as fp:
        return list(csv.DictReader(fp,delimiter=";"))


def dcg(notas):
    return sum((2**n-1)/log2(i+2) for i,n in enumerate(notas))


def resumir(rotulos, mapa, k=10):
    notas = {}
    for linha in rotulos:
        codigo = linha["codigo"]
        if not codigo or codigo in notas:
            raise ValueError("Código de revisão ausente ou repetido.")
        nota = linha["nota_0_1_2"].strip()
        if nota and nota not in ("0","1","2"):
            raise ValueError("Cada nota deve estar vazia ou ser 0, 1 ou 2.")
        notas[codigo] = (linha["consulta"],int(nota) if nota else None)
    consultas = defaultdict(list)
    vistos = set()
    for linha in mapa:
        codigo = linha["codigo"]
        if codigo in vistos or codigo not in notas or notas[codigo][0] != linha["consulta"]:
            raise ValueError("A revisão não corresponde ao mapa original.")
        vistos.add(codigo)
        consultas[linha["consulta"]].append(linha)
    if vistos != notas.keys():
        raise ValueError("Há códigos fora do mapa original.")
    completos = {q:rs for q,rs in consultas.items() if all(notas[r["codigo"]][1] is not None for r in rs)}
    resultado = {"k":k,"consultas_com_revisao_completa":len(completos),"consultas_no_mapa":len(consultas),
                 "linhas_com_nota":sum(n is not None for _,n in notas.values())}
    if not completos:
        return resultado
    grupos=("textual","textual_regras","hibrida") if mapa and "posicao_textual_regras" in mapa[0] else ("textual","hibrida")
    for grupo in grupos:
        por_q = []
        for rs in completos.values():
            ranking = {}
            for row in rs:
                raw = row[f"posicao_{grupo}"].strip()
                if not raw:
                    continue
                pos = int(raw)
                if not 1 <= pos <= 10 or pos in ranking:
                    raise ValueError("O mapa tem posição inválida ou duplicada.")
                ranking[pos] = notas[row["codigo"]][1]
            valores = [ranking.get(i,0) for i in range(1,k+1)]
            ideal = dcg(sorted((notas[r["codigo"]][1] for r in rs),reverse=True)[:k])
            relevantes = sum(notas[r["codigo"]][1]==2 for r in rs)
            n = valores.count(2)
            por_q.append((n/k,dcg(valores)/ideal if ideal else None,n/relevantes if relevantes else None))
        def media(i):
            xs=[r[i] for r in por_q if r[i] is not None]
            return round(mean(xs),4) if xs else None
        resultado[grupo] = {"precisao":media(0),"ndcg":media(1),"recall_no_pool":media(2)}
    return resultado


if __name__=="__main__":
    cli=ArgumentParser(description=__doc__)
    cli.add_argument("--revisao",type=Path,required=True)
    cli.add_argument("--mapa",type=Path,required=True)
    cli.add_argument("--k",type=int,choices=range(1,11),default=10,metavar="1–10")
    a=cli.parse_args()
    print(json.dumps(resumir(ler(a.revisao),ler(a.mapa),a.k),ensure_ascii=False,indent=2))
