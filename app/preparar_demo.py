"""Reconstrói a demonstração local a partir das fontes fornecidas pela equipe."""
import argparse
from datetime import date
from pathlib import Path

import historico
import precalcular
from preparar_p2 import preparar


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('zip', type=Path)
    p.add_argument('--catalogo', type=Path, required=True)
    p.add_argument('--extra', type=Path)
    p.add_argument('--cotacoes', type=Path)
    p.add_argument('--saida', type=Path, required=True)
    a = p.parse_args()
    for path in (a.zip, a.catalogo, a.cotacoes):
        if path is not None and not path.is_file():
            p.error(f'Arquivo não encontrado: {path}')
    if a.extra is not None and not a.extra.is_dir():
        p.error(f'Diretório não encontrado: {a.extra}')
    a.saida.mkdir(parents=True, exist_ok=False)
    db = a.saida / 'atender_real.duckdb'
    day = date(2026, 12, 3)
    precalcular.make(a.zip, day, db, a.saida / 'fila_de_triagem.csv')
    historico.build(a.saida / 'fontes_processadas', a.saida / 'historico.duckdb',
                    day, extra=a.extra, quotes=a.cotacoes)
    preparar(db, a.catalogo)


if __name__ == '__main__':
    main()
