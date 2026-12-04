"""Piloto local: busca textual + vetores multilíngues em um recorte de TI."""
from contextlib import closing
from decimal import Decimal
from itertools import islice
from pathlib import Path
from threading import Lock
import argparse
import hashlib
from importlib.metadata import version
import json
import os
import re
import sqlite3
import time

import acervo_ui as acervo

ROOT = Path(__file__).resolve().parent
MODEL = "sentence-transformers/paraphrase-multilingual-MiniLM-L12-v2"
DIM = 384
SCHEMA = 2
ALIASES = {
    "notebook": r"\b(?:notebooks?|laptops?|(?:micro)?computador(?:es)? portate(?:l|is)|(?:micro)?computador(?:es)? portati(?:l|s|is))\b",
    "monitor": r"\b(?:monitor(?:es)?|telas? para computador(?:es)?)\b",
    "mouse": r"\b(?:mouses?|ratos? (?:opticos?|de computador))\b",
    "teclado": r"\b(?:teclados?|keyboard(?:s)?)\b",
}
TERMOS = {
    "notebook": ('notebook*', 'laptop*', '"computador portatil"', '"computador portateis"'),
    "monitor": ('monitor*', '"tela para computador"'),
    "mouse": ('mouse*', '"rato optico"'),
    "teclado": ('teclado*', 'keyboard*'),
}
ACCESSORY = re.compile(r"\b(?:mouse\s*pad|mousepad|apoio (?:de )?punho|suporte(?: de| para)? (?:monitor|notebook)|capa para|bolsa para|carregador para|pelicula para|base para)\b")
RAM = r"(?:memoria(?: ram)?|ram)"
VAL = r"(?P<valor>[0-9]{1,3}(?:[.,][0-9]{1,2})?)"
QUALIFICADOR = r"minim[oa] de|minim[oa]|min\\.|no minimo|pelo menos|ate|superior a"
RAM_VALUE = re.compile(rf"\b{RAM}\b\s*(?:da maquina|instalada|total)?\s*[:=-]?\s*(?:de\s+)?(?P<modo>{QUALIFICADOR})?[\s,:]*{VAL}\s*gb\b")
VALUE_RAM = re.compile(rf"\b(?P<modo>{QUALIFICADOR})?[\s,:]*{VAL}\s*gb\s+(?:de\s+)?(?:memoria\s+)?ram\b")
MONITOR_VALUE = re.compile(rf"\b(?P<modo>{QUALIFICADOR})?[\s,:]*{VAL}\s*(?:pol(?:egadas?)?\b|[\"″])")
UNSURE = re.compile(r"\b(?:[0-9]+(?:[.,][0-9]+)?\s*(?:a|ou|/|-)\s*|entre\s+)$")


EXCLUSOES_TI = re.compile(
    r"^\s*(?:[0-9]+[\s.:-]+)?(?:capa(?: case)? (?:para )?notebook|case (?:para )?notebook|"
    r"(?:conjunto|kit) (?:de )?(?:atualizacao|upgrade)\b|monitor\s+(?:(?:de|para)\s+)?"
    r"(?:multiparametr\w*|cardiac\w*|sinais vitais|pacient\w*|fetal\w*|pressao\b))"
)


def familia(text):
    t = acervo.normal(text)[:145]
    if ACCESSORY.search(t) or EXCLUSOES_TI.search(t):
        return None
    candidatos = [(m.start(), key) for key, pat in ALIASES.items() if (m := re.search(pat, t))]
    return min(candidatos)[1] if candidatos else None


def requisito(text, fam):
    """Extrai um requisito explícito e inequívoco, não um número qualquer."""
    t = acervo.normal(text)
    if fam == "notebook":
        mencoes = [(m, m.group('modo')) for pat in (RAM_VALUE, VALUE_RAM) for m in pat.finditer(t)]
        if not mencoes:
            # Em consultas curtas, 'notebook 16 GB' não prova que o número é RAM.
            return None
    elif fam == "monitor":
        mencoes = [(m, m.group('modo')) for m in MONITOR_VALUE.finditer(t)]
    else:
        return None
    valores = set()
    for m, modo in mencoes:
        prefix = t[max(0, m.start()-20):m.start()]
        if UNSURE.search(prefix):
            return None
        v = Decimal(m.group("valor").replace(",", "."))
        if not Decimal(1) <= v <= Decimal(512):
            return None
        classe = (
            "min" if modo in ("minimo de", "minima de", "minimo", "minima", "min.", "no minimo", "pelo menos") else
            "max" if modo == "ate" else "gt" if modo == "superior a" else "eq"
        )
        valores.add((classe, v))
    return next(iter(valores)) if len(valores) == 1 else None


def _estado_medida(query, description, fam):
    alvo = requisito(query, fam)
    if alvo is None:
        return "sem_requisito"
    achado = requisito(description, fam)
    if not achado:
        return "nao_confirmado"
    modo, num = alvo
    quantificador, x = achado
    if quantificador != "eq":
        if modo == "eq" and (
                quantificador == "min" and x > num or
                quantificador == "max" and x < num or
                quantificador == "gt" and x >= num):
            return "diverge"
        return "nao_confirmado"
    coincide = {"eq": x == num, "min": x >= num, "max": x <= num, "gt": x > num}[modo]
    return "coincide" if coincide else "diverge"


CONECTIVIDADE = {
    "com_fio": r"\b(?:com fios?|cabead[oa]s?|wired)\b",
    "sem_fio": r"\b(?:sem fios?|wireless|bluetooth)\b",
}
LAYOUT = {
    "abnt1": r"\babnt\s*[- ]?\s*(?:1|i)\b",
    "abnt2": r"\babnt\s*[- ]?\s*(?:2|ii)\b",
}
KIT = re.compile(r"^\s*(?:(?:item\s+)?[0-9]+[\s.:-]+)?(?:kit|conjunto|combo)\b")


def unico(text, patterns):
    presentes = [chave for chave, padrao in patterns.items() if re.search(padrao,text)]
    return presentes[0] if len(presentes)==1 else None


def kit_misto(text):
    t = acervo.normal(text)[:115]
    return bool(KIT.search(t) and sum(bool(re.search(p, t)) for p in ALIASES.values()) >= 2)


def checagens(query, description, fam):
    medidas = _estado_medida(query, description, fam)
    testes = {"memória RAM" if fam=="notebook" else "tamanho da tela":medidas} if medidas!="sem_requisito" else {}
    if fam in ("mouse","teclado"):
        pedido, dado = acervo.normal(query), acervo.normal(description)
        regras = [("conectividade",CONECTIVIDADE)]
        if fam=="teclado":
            regras.append(("layout",LAYOUT))
        for campo, patterns in regras:
            alvo = unico(pedido,patterns)
            if alvo:
                atual = None if kit_misto(description) and not kit_misto(query) else unico(dado,patterns)
                testes[campo] = "nao_confirmado" if not atual else ("coincide" if atual==alvo else "diverge")
    return testes


def consolidar(testes):
    presentes = set(testes.values())
    return next((s for s in ("diverge","nao_confirmado","coincide") if s in presentes),"sem_requisito")


def estado(query, description, fam):
    return consolidar(checagens(query,description,fam))


def fingerprint(index):
    s = index.stat()
    return {"bytes": s.st_size, "mtime_ns": s.st_mtime_ns}


def encoder(cache, offline):
    os.environ.setdefault("HF_HUB_DISABLE_TELEMETRY", "1")
    os.environ.setdefault("HF_HUB_DISABLE_XET", "1")
    from fastembed import TextEmbedding
    return TextEmbedding(MODEL, cache_dir=str(cache), threads=4, local_files_only=offline)


def assinatura_modelo(model):
    # FastEmbed fixado em requirements-ml.txt. Validamos o artefato efetivamente carregado.
    raiz = Path(model.model._model_dir)
    nomes = ("model_optimized.onnx","tokenizer.json","config.json","tokenizer_config.json","special_tokens_map.json")
    digest = hashlib.sha256()
    for nome in nomes:
        with (raiz/nome).open("rb") as fluxo:
            digest.update(nome.encode("utf-8"))
            digest.update(hashlib.file_digest(fluxo,"sha256").digest())
    return {"fastembed":version("fastembed"),"sha256":digest.hexdigest()}


def coletar(index, por_familia):
    grupos = {}
    with closing(acervo.connect(index)) as db:
        for fam, termos in TERMOS.items():
            grupos[fam] = {}
            # Amostre as fontes separadamente para não usar apenas a maior.
            for fonte, _ in acervo.meta(db)["fontes"]:
                candidatos = db.execute("""
                    SELECT i.id, i.descricao FROM busca CROSS JOIN itens i ON i.id=busca.rowid
                    WHERE busca MATCH ? AND i.fonte=? ORDER BY rank LIMIT ?
                    """, (" OR ".join(termos), fonte, por_familia*2))
                grupos[fam][fonte] = [(int(r["id"]), r["descricao"]) for r in candidatos
                                      if familia(r["descricao"]) == fam]
    resultado = []
    for fam, fontes in grupos.items():
        # Rodízio para limitar a dominância de uma fonte; não altera a base.
        sequencias = [iter(v) for v in fontes.values()]
        vistos = set()
        total = 0
        while sequencias and total < por_familia:
            prox = []
            for it in sequencias:
                for rowid, txt in it:
                    chave = acervo.normal(txt).strip()
                    if chave in vistos:
                        continue
                    vistos.add(chave)
                    resultado.append((rowid, fam, txt))
                    total += 1
                    prox.append(it)
                    break
                if total >= por_familia:
                    break
            sequencias = prox
    return resultado


def preparar(index, target, cache, por_familia, offline=False):
    import numpy as np
    if target.exists():
        raise FileExistsError(f"Use uma saída nova: {target.name}")
    assinatura = fingerprint(index)
    amostra = coletar(index, por_familia)
    if len({f for _, f, _ in amostra}) != len(ALIASES):
        raise ValueError("O recorte não cobriu as quatro famílias.")
    model = encoder(cache, offline)
    modelo_artefato = assinatura_modelo(model)
    docs = [texto[:950] for _, _, texto in amostra]
    vetores = np.asarray(list(model.embed(docs, batch_size=16)), dtype=np.float32)
    normas = np.linalg.norm(vetores, axis=1, keepdims=True)
    if vetores.shape != (len(amostra), DIM) or not np.isfinite(vetores).all() or (normas <= 0).any():
        raise ValueError("Vetores inválidos.")
    if assinatura != fingerprint(index):
        raise ValueError("O índice mudou durante o preparo; rode de novo com uma base estável.")
    with target.open("xb") as out:
        np.savez_compressed(
            out, vetores=vetores/normas, ids=np.array([i for i, _, _ in amostra], dtype=np.int64),
            familias=np.array([f for _, f, _ in amostra]),
            meta=json.dumps({"schema": SCHEMA, "indice": assinatura, "modelo": MODEL, "artefato": modelo_artefato}),
        )
    return {f: sum(k == f for _, k, _ in amostra) for f in ALIASES}


class Piloto:
    def __init__(self, index, target, cache):
        import numpy as np
        self.np = np
        self.index = index
        self.lock = Lock()
        self.consultas = {}
        with np.load(target, allow_pickle=False) as pack:
            meta = json.loads(pack["meta"].item())
            self.vetores, self.ids, self.familias = pack["vetores"], pack["ids"], pack["familias"]
        if {k:meta.get(k) for k in ("schema","indice","modelo")} != {"schema":SCHEMA,"indice":fingerprint(index),"modelo":MODEL}:
            raise ValueError("Recorte semântico de outro índice. Prepare um novo recorte.")
        if (self.vetores.shape != (len(self.ids), DIM) or len(self.familias) != len(self.ids)
                or len(self.ids) == 0 or len(set(self.ids)) != len(self.ids)
                or not np.isfinite(self.vetores).all() or (self.ids < 1).any()
                or not set(self.familias).issubset(ALIASES)):
            raise ValueError("Recorte semântico inválido.")
        self.modelo = encoder(cache, offline=True)
        if meta.get("artefato") != assinatura_modelo(self.modelo):
            raise ValueError("O modelo carregado não é o mesmo usado para preparar os vetores.")

    def vetor(self, q):
        with self.lock:
            if q not in self.consultas:
                vetor = self.np.asarray(next(iter(self.modelo.embed([q], batch_size=1))), dtype=self.np.float32)
                norma = self.np.linalg.norm(vetor)
                if vetor.shape != (DIM,) or not self.np.isfinite(vetor).all() or not norma:
                    raise ValueError("O modelo não retornou um vetor válido.")
                if len(self.consultas) >= 128:
                    self.consultas.pop(next(iter(self.consultas)))
                self.consultas[q] = vetor/norma
            return self.consultas[q]

    def semantica(self, q, fam, k=55):
        sub = self.np.flatnonzero(self.familias == fam)
        scores = self.vetores[sub] @ self.vetor(q)
        top = self.np.argsort(-scores, kind="stable")[:k]
        return [int(self.ids[sub[i]]) for i in top]

    def buscar(self, q):
        q = q.strip()
        fam = familia(q)
        filtros = {"q":q, "fonte":"", "orgao":"", "de":"", "ate":""}
        start = time.perf_counter()
        with closing(acervo.connect(self.index)) as db:
            rows, _ = acervo.buscar(db, filtros)
            lex = [int(r["id"]) for r in rows]
            ms_texto = (time.perf_counter() - start)*1000
            vec = self.semantica(q, fam) if fam else []
            lr = {x:i for i,x in enumerate(lex,1)}
            vr = {x:i for i,x in enumerate(vec,1)}
            candidatos = sorted(lr.keys() | vr.keys())
            registros = {
                row["id"]:dict(row) for row in db.execute(
                    "select id,descricao,orgao,fonte,publicado,numero_item,controle_pncp,compra_origem "
                    f"from itens where id in ({','.join('?' for _ in candidatos)})", candidatos)
            } if candidatos else {}
        def montar(i):
            row = registros[i].copy()
            origem = familia(row["descricao"])
            row["familia"] = origem
            row["checagens"] = checagens(q, row["descricao"], fam)
            row["regra"] = consolidar(row["checagens"])
            row["kit_misto"] = kit_misto(row["descricao"])
            row["metodo"] = "Texto e semântica" if i in lr and i in vr else ("Texto" if i in lr else "Semântica")
            row["escopo"] = origem == fam
            return row
        base = [montar(i) for i in lex if i in registros][:10]
        procura_kit = bool(KIT.search(acervo.normal(q)))
        melhores = sorted(
            (montar(i) for i in registros),
            key=lambda x: (
                -(int(x["regra"] == "coincide")),
                -(1/(25+lr[x["id"]]) if x["id"] in lr else 0)
                -(1/(25+vr[x["id"]]) if x["id"] in vr else 0),
                x["id"],
            ),
        )
        rejeitados = sum(x["regra"] == "diverge" and x["escopo"] for x in melhores)
        kits = sum(x["kit_misto"] and x["escopo"] for x in melhores) if not procura_kit else 0
        def selecionar(rows):
            retorno = []
            vistos = set()
            for x in rows:
                if not fam or not x["escopo"] or x["regra"] == "diverge" or (x["kit_misto"] and not procura_kit):
                    continue
                chave = acervo.normal(x["descricao"]).strip()
                if chave in vistos:
                    continue
                vistos.add(chave)
                retorno.append(x)
                if len(retorno) == 10:
                    break
            return retorno
        controle = sorted((montar(i) for i in lex if i in registros),
                          key=lambda x:(x["regra"]!="coincide",lr[x["id"]]))
        return {"textual":base,"textual_regras":selecionar(controle),"hibrida":selecionar(melhores),"familia":fam,
                "divergencias_detectadas":rejeitados,"kits_ocultados":kits,
                "ms_textual":ms_texto,"ms_total":(time.perf_counter()-start)*1000}


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--acervo", type=Path, default=ROOT/"acervo_busca.sqlite")
    cli.add_argument("--saida", type=Path, default=ROOT/"busca_ml.local.npz")
    cli.add_argument("--cache", type=Path, default=ROOT/".ml-cache")
    cli.add_argument("--por-familia", type=int, choices=range(25, 1501), metavar="25–1500", default=250)
    cli.add_argument("--offline", action="store_true")
    args = cli.parse_args()
    print(preparar(args.acervo, args.saida, args.cache, args.por_familia, args.offline), flush=True)
