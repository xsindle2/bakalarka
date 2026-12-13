"""Nahrazení IČO pražských částí v oddělené databázi test_*."""

from pathlib import Path
import sys

from psycopg2 import sql

from testovaci_db import ImportTest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "pomocne-scripty"))
from nahradit_ico_mestskych_casti import nahradit_ico_mestskych_casti


class NahrazeniIcoCastiTest(ImportTest):
    def setUp(self) -> None:
        self.pripravit_schema("ico.csv", """
            INSERT INTO {uzly} VALUES
                (1,'OBEC','Praha',NULL),(2,'OBEC','Jiné město',NULL),
                (3,'MESTSKA_CAST','Praha 1',1),(4,'MESTSKA_CAST','Praha 2',1),
                (5,'MESTSKA_CAST','Praha 3',1),(6,'MESTSKA_CAST','Jiná část',2),
                (7,'CAST_OBCE','Praha 1',1),(8,'MESTSKA_CAST','Pouze jinde',2);
            INSERT INTO {ids}(location_pk,type,value) VALUES
                (1,'KOD_OBCE','554782'),(2,'KOD_OBCE','000002'),
                (1,'ICO','00000001'),(2,'ICO','00000002'),
                (3,'ICO','00000003'),(4,'ICO','00000004'),(5,'ICO','00000005'),
                (6,'ICO','00000006'),(7,'ICO','00000007'),(8,'ICO','00000008'),
                (3,'MOMC','500054'),(3,'PSC','11000');
        """, s_rodici=True)

    def csv(self, radky: list) -> None:
        self.zapsat_csv(("ico", "nazev"), radky)

    def nahrazeni(self) -> dict:
        with self.conn:
            return nahradit_ico_mestskych_casti(self.c, self.soubor, self.schema)

    def test_parovani_mestskych_casti_podle_nazvu(self) -> None:
        self.csv([[" 00000011 ", " Praha 1 "], ["00000012", "Praha 2"]])
        pred = self.snapshot()
        report = self.nahrazeni()
        self.assertEqual(report, dict(schema=self.schema, stav="uplny", odstraneno=5, vlozeno=2, nesparovano=0, nesparovane=[], chybnych_hodnot=0, chyby=[]))
        po = self.snapshot()
        self.assertEqual(po[0], pred[0])
        ostatni = [r for r in pred[1] if not (r[2] == "ICO" and r[1] in (3, 4, 5, 6, 8))]
        self.assertEqual(po[1][:-2], ostatni)
        self.assertEqual([r[1:] for r in po[1][-2:]], [(3, "ICO", "00000011"), (4, "ICO", "00000012")])

    def test_nejednoznacny_nazev_i_pod_jinym_rodicem(self) -> None:
        self.csv([["00000011", "Praha 1"]])
        with self.conn:
            self.c.execute(sql.SQL("UPDATE {uzly} SET nazev='Praha 1' WHERE pk_id=6").format(uzly=self.uzly))
        pred = self.snapshot()
        with self.assertRaisesRegex(ValueError, "Nejednoznačný název"):
            self.nahrazeni()
        self.assertEqual(self.snapshot(), pred)
