"""Nahrazení zdroje Wikidat ve vlastním schématu v samostatné DB test_*."""

from pathlib import Path
import sys

from psycopg2 import sql

from testovaci_db import ImportTest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'pomocne-scripty'))
from nahradit_wikidata_obci import nahradit_wikidata_obci


class NahrazeniWikidataObciTest(ImportTest):
    def setUp(self) -> None:
        self.pripravit_schema("wikidata.csv", """
            INSERT INTO {uzly} VALUES
                (1,'OBEC','A'),(2,'OBEC','B'),(3,'OBEC','C'),
                (4,'MESTSKA_CAST','D'),(5,'KRAJ','K');
            INSERT INTO {ids}(location_pk,type,value) VALUES
                (1,'KOD_OBCE','500001'),(2,'KOD_OBCE','500002'),(3,'KOD_OBCE','500003'),
                (1,'ICO','00000001'),(2,'ICO','00000002'),(3,'ICO','00000003'),
                (4,'KOD_OBCE','500001'),(4,'ICO','00000004'),(4,'MOMC','500054'),
                (5,'ICO','00000005'),(1,'PSC','11000'),
                (1,'QCODE','Q1'),(1,'GEONAMES','001'),
                (2,'QCODE','Q2'),(2,'GEONAMES','002'),(3,'QCODE','Q3'),
                (4,'QCODE','Q4'),(4,'GEONAMES','004'),
                (5,'QCODE','Q5'),(5,'GEONAMES','005');
        """)

    def csv(self, radky: list) -> None:
        self.zapsat_csv(("qcode", "kod_obce", "geonames"), radky, oddelovac=",")

    def nahrazeni(self) -> dict:
        with self.conn:
            return nahradit_wikidata_obci(self.c,self.soubor,self.schema)

    def test_parovani_s_nepovinnym_geonames(self) -> None:
        self.csv([[" q11 ", " 00500001 ", " 00011 "], ["Q21", "500002", ""]])
        report = self.nahrazeni()
        self.assertEqual(report["vlozeno"], {"QCODE": 2, "GEONAMES": 1})
        ids = self.snapshot()[1]
        self.assertCountEqual(
            [r[1:] for r in ids if r[1] in (1, 2, 3) and r[2] in ("QCODE", "GEONAMES")],
            [(1, "QCODE", "Q11"), (1, "GEONAMES", "11"), (2, "QCODE", "Q21")],
        )

    def test_nejednoznacne_kod_obce(self) -> None:
        self.csv([['Q11', '500001', '']])
        self.c.execute(sql.SQL("INSERT INTO {ids}(location_pk,type,value) VALUES (2,'KOD_OBCE','500001')").format(ids=self.ids))
        self.conn.commit()
        pred = self.snapshot()
        with self.assertRaisesRegex(ValueError, 'Nejednoznačný kód obce'):
            self.nahrazeni()
        self.assertEqual(self.snapshot(), pred)
