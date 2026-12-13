"""Nahrazení zdroje IČO ve vlastním schématu v samostatné DB test_*."""

from pathlib import Path
import sys

from psycopg2 import sql

from testovaci_db import ImportTest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'pomocne-scripty'))
from nahradit_ico_obci import nahradit_ico_obci


class NahrazeniIcoObciTest(ImportTest):
    def setUp(self) -> None:
        self.pripravit_schema("ico.csv", """
            INSERT INTO {uzly} VALUES
                (1,'OBEC','A'),(2,'OBEC','B'),(3,'OBEC','C'),
                (4,'MESTSKA_CAST','D'),(5,'KRAJ','K');
            INSERT INTO {ids}(location_pk,type,value) VALUES
                (1,'KOD_OBCE','500001'),(2,'KOD_OBCE','500002'),(3,'KOD_OBCE','500003'),
                (1,'ICO','00000001'),(2,'ICO','00000002'),(3,'ICO','00000003'),
                (4,'KOD_OBCE','500001'),(4,'ICO','00000004'),(4,'MOMC','500054'),
                (5,'ICO','00000005'),(1,'PSC','11000');
        """)

    def csv(self, radky: list) -> None:
        self.zapsat_csv(("ico", "kod_obce"), radky)

    def nahrazeni(self) -> dict:
        with self.conn:
            return nahradit_ico_obci(self.c,self.soubor,self.schema)

    def test_normalizace_kod_obce_a_zachovani_nul_ico(self) -> None:
        self.csv([[' 00000011 ', ' 000500001 '], ['11', '500002'], ['00000012', '000001']])
        report = self.nahrazeni()
        self.assertEqual((report['vlozeno'], report['chybnych_hodnot']), (1, 2))
        self.assertIn((1, 'ICO', '00000011'), [r[1:] for r in self.snapshot()[1]])

    def test_nejednoznacne_kod_obce_se_neodhaduje(self) -> None:
        self.c.execute(sql.SQL("INSERT INTO {ids}(location_pk,type,value) VALUES (2,'KOD_OBCE','500001')").format(ids=self.ids))
        self.conn.commit()
        pred = self.snapshot()
        self.csv([['00000011','500001']])
        with self.assertRaisesRegex(ValueError,'Nejednoznačné'):
            self.nahrazeni()
        self.assertEqual(self.snapshot(),pred)
