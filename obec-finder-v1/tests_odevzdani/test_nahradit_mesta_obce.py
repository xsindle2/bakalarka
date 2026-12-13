"""Nahrazení zdroje mesta.obce.cz ve vlastním schématu v samostatné DB test_*."""

from pathlib import Path
import sys

from psycopg2 import sql

from testovaci_db import ImportTest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'pomocne-scripty'))
from nahradit_mesta_obce import nahradit_mesta_obce


class NahrazeniMestaObceTest(ImportTest):
    def setUp(self) -> None:
        self.pripravit_schema("mesta_obce.csv", """
            INSERT INTO {uzly} VALUES
                (1,'OBEC','A'),(2,'OBEC','B'),(3,'OBEC','C'),
                (4,'MESTSKA_CAST','D'),(5,'KRAJ','K');
            INSERT INTO {ids}(location_pk,type,value) VALUES
                (1,'KOD_OBCE','500001'),(2,'KOD_OBCE','500002'),(3,'KOD_OBCE','500003'),
                (1,'ICO','00000001'),(2,'ICO','00000002'),(3,'ICO','00000003'),
                (4,'KOD_OBCE','500001'),(4,'ICO','00000004'),(4,'MOMC','500054'),
                (5,'ICO','00000005'),(1,'PSC','11000'),
                (1,'MESTA_OBCE','101'),(2,'MESTA_OBCE','102'),
                (3,'MESTA_OBCE','103'),(4,'MESTA_OBCE','104'),
                (5,'MESTA_OBCE','105');
        """)

    def csv(self, radky: list) -> None:
        self.zapsat_csv(("zuj", "id_mesta_obce"), radky)

    def nahrazeni(self) -> dict:
        with self.conn:
            return nahradit_mesta_obce(self.c,self.soubor,self.schema)

    def test_parovani_obce_a_mestske_casti(self) -> None:
        self.csv([['500001', '00011'], ['500054', '00044'], ['0500001', '11'], ['500002', '00011']])
        pred = self.snapshot()
        report = self.nahrazeni()
        self.assertEqual(report, dict(
            schema=self.schema, stav='uplny', odstraneno=4,
            vlozeno={'OBEC': 2, 'MESTSKA_CAST': 1}, nesparovano=0,
            nesparovane=[], chybnych_hodnot=0, chyby=[],
        ))
        po = self.snapshot()
        self.assertEqual(po[0], pred[0])
        ostatni = [r for r in pred[1] if not (r[1] in (1, 2, 3, 4) and r[2] == 'MESTA_OBCE')]
        self.assertEqual(po[1][:-3], ostatni)
        self.assertEqual({r[1:] for r in po[1][-3:]}, {
            (1, 'MESTA_OBCE', '11'), (2, 'MESTA_OBCE', '11'),
            (4, 'MESTA_OBCE', '44'),
        })

    def test_nejednoznacne_zuj_i_mezi_obci_a_casti(self) -> None:
        self.csv([['500001', '11']])
        with self.conn:
            self.c.execute(sql.SQL("""
                UPDATE {ids} SET value='0500001' WHERE type='MOMC' AND location_pk=4
            """).format(ids=self.ids))
        pred = self.snapshot()
        with self.assertRaisesRegex(ValueError, "Nejednoznačný kód ZÚJ"):
            self.nahrazeni()
        self.assertEqual(self.snapshot(), pred)
