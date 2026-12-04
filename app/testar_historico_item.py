from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase

import duckdb
import historico_item as h
import painel


class HistoricoItemTest(TestCase):
    def test_vinculo_exige_controle_item_unidade_e_fonte(self):
        with TemporaryDirectory() as d:
            base = Path(d)/"historico.duckdb"
            row = dict(fonte="pncp",conjunto="pncp",controle_pncp="00509968000148-1-004207/2026",
                       numero_item=1,unidade=" UN ")
            with duckdb.connect(str(base)) as con:
                con.execute("""create table casos (identidade varchar, numero_item bigint, sequencial bigint,
                            resultado date, preco_hom decimal(15,2), qtd bigint, unidade varchar, origem varchar)""")
                con.executemany("insert into casos values (?,?,?,?,?,?,?,?)",[
                    (row["controle_pncp"],1,1,"2026-01-02",95,10,"Unidade","PNCP Teste"),
                    (row["controle_pncp"],1,2,"2026-01-02",25,10,"Pacote","PNCP Teste"),
                    (row["controle_pncp"],1,3,"2026-01-02",0,10,"Unidade","PNCP Teste"),
                    (row["controle_pncp"],2,4,"2026-01-02",120,10,"Unidade","PNCP Teste"),
                    ("01234567890123-1-000044/2026",1,5,"2026-01-02",100,10,"Unidade","PNCP Teste"),
                ])
            self.assertEqual([x["sequencial"] for x in h.candidatos(base,row)], [1])
            self.assertEqual(h.candidatos(base,dict(row,fonte="ms")),[])
            self.assertEqual(h.candidatos(base,dict(row,unidade=None)),[])
            self.assertEqual(h.candidatos(base,dict(row,numero_item="1")),[])
            html = h.render(base,painel,row)
            self.assertIn("não provam custo",html)
            self.assertIn("R$ 95,00",html)
            self.assertNotIn("R$ 25,00",html)
