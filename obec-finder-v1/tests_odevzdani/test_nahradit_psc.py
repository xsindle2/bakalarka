"""Nahrazení zdroje PSČ ve vlastním schématu v samostatné DB test_*."""

from pathlib import Path
import sys

from testovaci_db import ImportTest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'pomocne-scripty'))
from nahradit_psc import nahradit_psc


class NahrazeniPscTest(ImportTest):
    def setUp(self) -> None:
        self.pripravit_schema("psc.csv", """
            INSERT INTO {uzly} VALUES
                (1,'OBEC','A'),(2,'OBEC','B'),(3,'CAST_OBCE','Část'),
                (4,'MESTSKA_CAST','D'),(5,'KRAJ','K');
            INSERT INTO {ids}(location_pk,type,value) VALUES
                (1,'KOD_OBCE','500001'),(2,'KOD_OBCE','500002'),(3,'KOD_COBCE','000003'),
                (1,'ICO','00000001'),(2,'ICO','00000002'),(3,'ICO','00000003'),
                (4,'KOD_OBCE','500001'),(4,'ICO','00000004'),(4,'MOMC','500054'),
                (5,'ICO','00000005'),(1,'PSC','99991'),
                (2,'PSC','99992'),(3,'PSC','99993'),
                (4,'PSC','99994'),(5,'PSC','99995');
        """)

    def csv(self, radky: list) -> None:
        self.zapsat_csv(("psc", "kodobce", "kodmomc", "kodcobce"), radky, kodovani="windows-1250")

    def nahrazeni(self) -> dict:
        with self.conn:
            return nahradit_psc(self.c,self.soubor,self.schema)

    def test_vice_psc_a_uzlu_s_deduplikaci(self) -> None:
        self.csv([
            ['110 00', '500001', '500054', '3'],
            ['11000', '0500001', '0500054', '000003'],
            ['11000', '500002', '', ''], ['12000', '500001', '', '3'],
        ])
        pred = self.snapshot()
        report = self.nahrazeni()
        self.assertEqual(report, dict(
            schema=self.schema, stav='uplny', odstraneno=4,
            vlozeno={'OBEC': 3, 'MESTSKA_CAST': 1, 'CAST_OBCE': 2},
            nesparovano=0, nesparovane=[], chybnych_hodnot=0, chyby=[],
        ))
        po = self.snapshot()
        self.assertEqual(po[0], pred[0])
        ostatni = [r for r in pred[1] if not (r[1] in (1, 2, 3, 4) and r[2] == 'PSC')]
        self.assertEqual(po[1][:-6], ostatni)
        self.assertEqual({r[1:] for r in po[1][-6:]}, {
            (1, 'PSC', '11000'), (2, 'PSC', '11000'),
            (1, 'PSC', '12000'), (3, 'PSC', '11000'),
            (3, 'PSC', '12000'), (4, 'PSC', '11000'),
        })

    def test_nulove_parovani_neodstrani_vazby(self) -> None:
        pred = self.snapshot()
        self.csv([["11000", "999999", "", ""]])
        with self.assertRaises(ValueError):
            self.nahrazeni()
        self.assertEqual(self.snapshot(), pred)
