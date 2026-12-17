"""Nezávislé doplňky a transakční nová verze v odděleném PostgreSQL test_*."""

from contextlib import ExitStack, redirect_stdout
import csv
import io
from pathlib import Path
import shutil
import sys
import tempfile
import unittest
from unittest.mock import patch
from uuid import uuid4
from typing import Optional

from fastapi.testclient import TestClient
from psycopg2 import sql

from testovaci_db import pripojit_testovaci_db, snapshot

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from sprava_dat import aktualizovat_data
import main
from aktivni_data import nacist_aktivni_schema, nastavit_aktivni_schema, vytvorit_tabulku_aktivnich_dat
from sprava_dat.porovnat_tabulky import SOUBORY


class AktualizaceDoplnkuTest(unittest.TestCase):
    def setUp(self) -> None:
        self.conn = pripojit_testovaci_db()
        self.c = self.conn.cursor()
        self.schemata = []
        self.nove_schema = "test_nova_verze_" + uuid4().hex
        self.vlastni_ukazatel = False
        self.addCleanup(self.uklid)
        self.c.execute("SELECT to_regclass('public.aktivni_data');")
        if self.c.fetchone()[0] is not None:
            self.fail("Testovací DB už obsahuje public.aktivni_data; test ji nesmí přepsat.")
        self.vlastni_ukazatel = True
        with self.conn:
            self.c.execute("CREATE EXTENSION IF NOT EXISTS ltree WITH SCHEMA public")
            vytvorit_tabulku_aktivnich_dat(self.c)
            for _ in range(2):
                schema = "test_doplnky_" + uuid4().hex
                self.schemata.append(schema)
                self.c.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
                self.c.execute(sql.SQL("""
                    CREATE TABLE {uzly} (
                        pk_id INTEGER PRIMARY KEY, typ TEXT, nazev TEXT, ltree_path public.ltree
                    );
                    CREATE TABLE {ids} (
                        pk SERIAL PRIMARY KEY, location_pk INTEGER REFERENCES {uzly}(pk_id),
                        type TEXT, value VARCHAR(50), priority INTEGER
                    );
                    INSERT INTO {uzly}(pk_id,typ,nazev) VALUES
                        (1,'OBEC','A'), (2,'OBEC','B'), (3,'MESTSKA_CAST','Praha 1'),
                        (4,'CAST_OBCE','Část'), (5,'KRAJ','Kraj'),
                        (6,'KATASTRALNI_UZEMI','Katastr');
                    UPDATE {uzly} SET ltree_path = pk_id::text::public.ltree;
                    INSERT INTO {ids}(location_pk,type,value,priority) VALUES
                        (1,'KOD_OBCE','500001',100), (2,'KOD_OBCE','500002',100),
                        (3,'MOMC','500054',90), (4,'KOD_COBCE','19',85),
                        (5,'NUTS3','CZ010',80), (6,'KOD_KU','600016',85),
                        (1,'ICO','00000001',80), (2,'ICO','00000003',80), (3,'ICO','00000002',80),
                        (1,'QCODE','Q1',90), (1,'GEONAMES','11',70),
                        (1,'PSC','11000',50), (3,'PSC','11000',60), (4,'PSC','11000',60),
                        (1,'MESTA_OBCE','1',40), (3,'MESTA_OBCE','1',40);
                """).format(uzly=sql.Identifier(schema, "geo_locations"), ids=sql.Identifier(schema, "ids")))
            self.aktivni, self.jine = self.schemata
            nastavit_aktivni_schema(self.c, self.aktivni)
        adresar = tempfile.TemporaryDirectory()
        self.addCleanup(adresar.cleanup)
        self.puvodni = Path(adresar.name) / "tabulky"
        self.nove = Path(adresar.name) / "tabulky_nove"
        self.puvodni.mkdir()
        self.nove.mkdir()
        self.data = {
            "ico_obce.csv": [dict(ico="00000001", kod_obce="500001")],
            "ico_mestske_casti.csv": [dict(ico="00000002", nazev="Praha 1")],
            "wikidata_obce.csv": [dict(qcode="Q1", kod_obce="500001", geonames="11")],
            "psc_ruian.csv": [dict(psc="11000", kodobce="500001", kodmomc="500054", kodcobce="19")],
            "mesta_obce_id.csv": [dict(zuj="500001", id_mesta_obce="1")],
        }
        for nazev, (sloupce, _, _) in SOUBORY.items():
            radky = ([dict(KOD="600016", NAZEV="Katastr", OBEC_KOD="500001")]
                     if nazev == "UI_KATASTRALNI_UZEMI.csv"
                     else self.data.get(nazev, [{pole: "1" for pole in sloupce}]))
            self.csv(nazev, radky)
            shutil.copyfile(self.nove / nazev, self.puvodni / nazev)

    def uklid(self) -> None:
        try:
            self.conn.rollback()
            with self.conn:
                if self.vlastni_ukazatel:
                    self.c.execute("DROP TABLE IF EXISTS public.aktivni_data;")
                for schema in self.schemata + [self.nove_schema]:
                    self.c.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(schema)))
        finally:
            self.conn.close()

    def csv(self, nazev: str, radky: list) -> None:
        sloupce, oddelovac, kodovani = SOUBORY[nazev]
        with (self.nove / nazev).open("w", encoding=kodovani, newline="") as f:
            writer = csv.DictWriter(f, fieldnames=sloupce, delimiter=oddelovac)
            writer.writeheader()
            writer.writerows(radky)

    def zmenit_vsechny_doplnky(self) -> None:
        self.csv("ico_obce.csv", [dict(ico="00000011", kod_obce="500001")])
        self.csv("ico_mestske_casti.csv", [dict(ico="00000012", nazev="Praha 1")])
        self.csv("wikidata_obce.csv", [dict(qcode="Q2", kod_obce="500001", geonames="12")])
        self.csv("psc_ruian.csv", [dict(psc="12000", kodobce="500001", kodmomc="500054", kodcobce="19")])
        self.csv("mesta_obce_id.csv", [dict(zuj="500001", id_mesta_obce="2")])

    def pripravit_zmenu_csu(self) -> None:
        """Platná malá sada stromu; změní se jen název druhé obce."""
        uzemi = {
            "CIS0100_CS.csv": [dict(chodnota="3018", text="Hlavní město Praha", cznuts="CZ010", kod_ruian="19")],
            "CIS0101_CS.csv": [dict(chodnota="40924", text="Hlavní město Praha", cznuts="CZ0100",
                                   okres_lau="CZ0100", kod_ruian="")],
            "VAZ0043_0101_CS.csv": [dict(chodnota1="500001", text1="Obec A", chodnota2="40924"),
                                     dict(chodnota1="500002", text1="Obec B", chodnota2="40924")],
            "VAZ0044_0043_CS.csv": [dict(chodnota1="500054", text1="Praha 1", chodnota2="500001")],
            "VAZ0042_0043_CS.csv": [dict(chodnota1="000019", text1="Část", chodnota2="500001")],
        }
        for nazev, radky in uzemi.items():
            self.csv(nazev, radky)
            shutil.copyfile(self.nove / nazev, self.puvodni / nazev)
        uzemi["VAZ0043_0101_CS.csv"][1]["text1"] = "Obec Nová B"
        self.csv("VAZ0043_0101_CS.csv", uzemi["VAZ0043_0101_CS.csv"])

    def aktualizovat(self, chyby_stahovani: Optional[dict] = None) -> dict:
        with ExitStack() as stack:
            stack.enter_context(patch.object(aktualizovat_data, "SLOZKA_PUVODNI", self.puvodni))
            stack.enter_context(patch.object(aktualizovat_data, "SLOZKA_NOVE", self.nove))
            hodiny = stack.enter_context(patch.object(aktualizovat_data, "datetime"))
            hodiny.now.return_value.strftime.return_value = self.nove_schema
            for funkce in ("stahni_csu", "stahni_katastralni_uzemi", "stahni_ico_obci", "stahni_ico_mestske_casti",
                           "stahni_wikidata", "stahni_psc", "stahni_mesta_obce"):
                chyba = (chyby_stahovani or {}).get(funkce)
                stack.enter_context(patch.object(aktualizovat_data, funkce, side_effect=chyba))
            stack.enter_context(redirect_stdout(io.StringIO()))
            return aktualizovat_data.aktualizovat_data()

    def snapshot(self, schema: str) -> tuple:
        return snapshot(self.c, schema)

    def aktivni_schema(self) -> str:
        return nacist_aktivni_schema(self.c)

    def soubory(self) -> dict:
        return {p: p.read_bytes() for slozka in (self.puvodni, self.nove) for p in slozka.iterdir()}

    def pripravit_shodny_strom(self) -> None:
        self.pripravit_zmenu_csu()
        for nazev in aktualizovat_data.SOUBORY_STROMU:
            shutil.copyfile(self.nove / nazev, self.puvodni / nazev)

    def test_zmena_samotneho_ku_sestavi_novou_verzi(self) -> None:
        self.pripravit_shodny_strom()
        self.csv(aktualizovat_data.SOUBOR_KU,
                 [dict(KOD='00600019', NAZEV='Nové KÚ', OBEC_KOD='500002')])
        pred = self.snapshot(self.aktivni)
        report = self.aktualizovat()
        self.assertEqual(report['zmenene'], [aktualizovat_data.SOUBOR_KU])
        self.assertEqual(report['cilove_schema'], self.nove_schema)
        self.c.execute(sql.SQL("""
            SELECT u.nazev,i.value,p.nazev,pi.value FROM {uzly} u
            JOIN {ids} i ON i.location_pk=u.pk_id AND i.type='KOD_KU'
            JOIN {uzly} p ON p.pk_id=u.parent_id
            JOIN {ids} pi ON pi.location_pk=p.pk_id AND pi.type='KOD_OBCE';
        """).format(uzly=sql.Identifier(self.nove_schema,'geo_locations'),
                     ids=sql.Identifier(self.nove_schema,'ids')))
        self.assertEqual(self.c.fetchall(), [('Nové KÚ','600019','Nová B','500002')])
        self.assertEqual(self.snapshot(self.aktivni), pred)
        self.assertEqual(self.aktualizovat()['stav'], 'beze_zmen')

    def test_vsechny_doplnky_pouze_v_aktivnim_schematu(self) -> None:
        with self.conn:
            self.c.execute(sql.SQL("""
                INSERT INTO {uzly} VALUES (7,'OBEC','C','7');
                INSERT INTO {ids}(location_pk,type,value,priority) VALUES (7,'KOD_OBCE','500003',100);
            """).format(uzly=sql.Identifier(self.aktivni, "geo_locations"),
                        ids=sql.Identifier(self.aktivni, "ids")))
        self.zmenit_vsechny_doplnky()
        self.csv("ico_obce.csv", [
            dict(ico="00000011", kod_obce="500001"),  # změna u A
            dict(ico="00000013", kod_obce="500003"),  # přidání u C, obec B v novém CSV chybí
        ])
        uzly_pred, ids_pred = self.snapshot(self.aktivni)
        self.assertCountEqual(
            [(pk, hodnota) for _, pk, typ, hodnota in ids_pred if typ == "ICO"],
            [(1, "00000001"), (2, "00000003"), (3, "00000002")],
        )
        jine_pred = self.snapshot(self.jine)
        soubory_pred = self.soubory()
        report = self.aktualizovat()
        self.assertEqual((report["stav"], report["cilove_schema"]), ("aktualizovano", self.aktivni))
        self.assertEqual(set(report["importy"]), set(self.data))
        uzly, ids = self.snapshot(self.aktivni)
        self.assertEqual(uzly, uzly_pred)
        self.assertEqual(self.snapshot(self.jine), jine_pred)
        for p, obsah in soubory_pred.items():
            self.assertEqual(p.read_bytes(), (self.nove / p.name).read_bytes()
                             if p.parent == self.puvodni and p.name in self.data else obsah)
        self.assertCountEqual(
            [(typ, hodnota) for _, pk, typ, hodnota in ids if pk == 1],
            [("KOD_OBCE", "500001"), ("ICO", "00000011"), ("QCODE", "Q2"),
             ("GEONAMES", "12"), ("PSC", "12000"), ("MESTA_OBCE", "2")],
        )
        self.assertTrue({(3, "ICO", "00000012"), (3, "PSC", "12000"), (4, "PSC", "12000")}
                        <= {r[1:] for r in ids})
        self.assertEqual(self.aktivni_schema(), self.aktivni)

        self.assertCountEqual(
            [(pk, hodnota) for _, pk, typ, hodnota in ids if typ == "ICO"],
            [(1, "00000011"), (3, "00000012"), (7, "00000013")],
        )

    def test_chyba_prostredniho_importu_vrati_jen_jeho_zmeny_a_pokracuje(self) -> None:
        self.zmenit_vsechny_doplnky()
        self.csv("wikidata_obce.csv", [dict(qcode="Q2", kod_obce="500001", geonames="12"),
                                       dict(qcode="Q3", kod_obce="500002", geonames="13")])
        self.c.execute(sql.SQL("ALTER TABLE {} ADD CONSTRAINT zakaz_q3 CHECK (type <> 'QCODE' OR value <> 'Q3')").format(
            sql.Identifier(self.aktivni, "ids")))
        self.conn.commit()
        pred = {schema: self.snapshot(schema) for schema in self.schemata}
        puvodni_wiki = (self.puvodni / "wikidata_obce.csv").read_bytes()
        report = self.aktualizovat()
        self.assertEqual(report["stav"], "castecny")
        self.assertEqual(report["chyby_zdroju"]["wikidata_obce.csv"]["faze"], "import")
        self.assertEqual(set(report["importy"]), set(self.data) - {"wikidata_obce.csv"})
        ids = self.snapshot(self.aktivni)[1]
        self.assertEqual([r for r in ids if r[2] in ("QCODE", "GEONAMES")],
                         [r for r in pred[self.aktivni][1] if r[2] in ("QCODE", "GEONAMES")])
        self.assertTrue({(1, "ICO", "00000011"), (1, "PSC", "12000"),
                         (1, "MESTA_OBCE", "2")}.issubset({r[1:] for r in ids}))
        self.assertEqual(self.snapshot(self.jine), pred[self.jine])
        self.assertEqual((self.puvodni / "wikidata_obce.csv").read_bytes(), puvodni_wiki)
        for nazev in report["importy"]:
            self.assertEqual((self.puvodni / nazev).read_bytes(), (self.nove / nazev).read_bytes())

    def test_uspesna_aktualizace_zmeni_odpoved_search_bez_restartu(self) -> None:
        self.pripravit_zmenu_csu()
        pred = {schema: self.snapshot(schema) for schema in self.schemata}
        nove_csv = {p.name: p.read_bytes() for p in self.nove.iterdir()}
        # Klient bez kontextu nespouští startup, čte připravenou aktivní verzi.
        client = TestClient(main.app)
        self.addCleanup(client.close)
        params = dict(search_type="lau", fuzzy=False, include_parents=False)
        pred_aktualizaci = client.get("/search/500002", params=params)
        self.assertEqual(pred_aktualizaci.status_code, 200, pred_aktualizaci.text)
        self.assertEqual([r["nazev"] for r in pred_aktualizaci.json()["results"]], ["B"])

        report = self.aktualizovat()

        po_aktualizaci = client.get("/search/500002", params=params)
        self.assertEqual(po_aktualizaci.status_code, 200, po_aktualizaci.text)
        self.assertEqual([(r["nazev"], r["kod"]) for r in po_aktualizaci.json()["results"]],
                         [("Nová B", "500002")])
        self.assertEqual(report["zmenene"], ["VAZ0043_0101_CS.csv"])
        self.assertEqual(report["cilove_schema"], self.nove_schema)
        self.assertEqual(report["stav"], "aktualizovano")
        self.assertEqual(set(report["importy"]), set(self.data))
        self.assertEqual(self.aktivni_schema(), self.nove_schema)
        self.assertEqual({schema: self.snapshot(schema) for schema in self.schemata}, pred)
        ids = self.snapshot(self.nove_schema)[1]
        self.assertTrue({"ICO", "QCODE", "GEONAMES", "PSC", "MESTA_OBCE"}.issubset({r[2] for r in ids}))
        self.assertEqual({p.name: p.read_bytes() for p in self.puvodni.iterdir()}, nove_csv)

    def test_chyba_noveho_i_puvodniho_csv_vrati_cely_novy_strom(self) -> None:
        self.pripravit_zmenu_csu()
        self.csv("mesta_obce_id.csv", [dict(zuj="500001", id_mesta_obce="")])
        (self.puvodni / "mesta_obce_id.csv").write_bytes((self.nove / "mesta_obce_id.csv").read_bytes())
        pred = {schema: self.snapshot(schema) for schema in self.schemata}
        soubory_pred = self.soubory()
        with self.assertRaisesRegex(ValueError, "ani původní CSV mesta_obce_id.csv"):
            self.aktualizovat()
        self.overit_neuspesne_sestaveni(pred, soubory_pred)
        # Klient bez kontextu nespouští import při startu.
        client = TestClient(main.app)
        self.addCleanup(client.close)
        odpoved = client.get("/search/500001", params={"search_type": "lau", "fuzzy": False})
        self.assertEqual(odpoved.status_code, 200, odpoved.text)
        self.assertEqual([(r["nazev"], r["kod"]) for r in odpoved.json()["results"]], [("A", "500001")])

    def test_nedostupny_zdroj_pouzije_puvodni_csv(self) -> None:
        self.pripravit_zmenu_csu()
        soubor = "ico_obce.csv"
        puvodni = (self.puvodni / soubor).read_bytes()
        # Použitelná, ale zastaralá data z dřívějšího pokusu zůstala v nové složce.
        self.csv(soubor, [dict(ico="00000011", kod_obce="500001")])

        report = self.aktualizovat({"stahni_ico_obci": OSError("Zdroj je nedostupný")})

        self.assertEqual(report["stav"], "castecny")
        self.assertEqual(report["pouzite_puvodni_csv"], [soubor])
        self.assertEqual(report["chyby_zdroju"][soubor]["faze"], "stahovani")
        self.assertEqual((self.puvodni / soubor).read_bytes(), puvodni)
        self.assertEqual(self.aktivni_schema(), self.nove_schema)
        self.c.execute(sql.SQL("""
            SELECT kod.value, ico.value FROM {ids} kod
            JOIN {ids} ico ON ico.location_pk=kod.location_pk AND ico.type='ICO'
            WHERE kod.type='KOD_OBCE';
        """).format(ids=sql.Identifier(self.nove_schema, "ids")))
        self.assertEqual(self.c.fetchall(), [("500001", "00000001")])

    def test_sql_chyba_po_casti_importu_se_vrati_pred_puvodnim_csv(self) -> None:
        self.pripravit_zmenu_csu()
        self.csv("ico_obce.csv", [dict(ico="00000011", kod_obce="500001")])
        self.csv("mesta_obce_id.csv", [dict(zuj="500001", id_mesta_obce="2"),
                                      dict(zuj="500002", id_mesta_obce="x" * 51)])
        puvodni = (self.puvodni / "mesta_obce_id.csv").read_bytes()
        report = self.aktualizovat()
        self.assertEqual(report["pouzite_puvodni_csv"], ["mesta_obce_id.csv"])
        self.assertEqual(report["chyby_zdroju"]["mesta_obce_id.csv"]["faze"], "import")
        self.assertEqual(self.aktivni_schema(), self.nove_schema)
        ids = self.snapshot(self.nove_schema)[1]
        self.assertEqual([r[3] for r in ids if r[2] == "MESTA_OBCE"], ["1"])
        self.assertIn("00000011", [r[3] for r in ids if r[2] == "ICO"])
        self.assertEqual((self.puvodni / "mesta_obce_id.csv").read_bytes(), puvodni)
        self.assertEqual((self.puvodni / "ico_obce.csv").read_bytes(), (self.nove / "ico_obce.csv").read_bytes())

    def test_chyba_po_zapisu_ukazatele_vrati_i_prepnuti(self) -> None:
        self.pripravit_zmenu_csu()
        pred = {schema: self.snapshot(schema) for schema in self.schemata}
        soubory_pred = self.soubory()

        def nastavit_a_selhat(cursor: object, schema: str) -> None:
            nastavit_aktivni_schema(cursor, schema)
            raise RuntimeError("Chyba po přepnutí")

        with patch.object(aktualizovat_data, "nastavit_aktivni_schema", side_effect=nastavit_a_selhat):
            with self.assertRaisesRegex(RuntimeError, "Chyba po přepnutí"):
                self.aktualizovat({"stahni_wikidata": OSError("Zdroj je nedostupný")})
        self.overit_neuspesne_sestaveni(pred, soubory_pred)

    def overit_neuspesne_sestaveni(self, pred: dict, soubory_pred: dict) -> None:
        self.assertEqual({schema: self.snapshot(schema) for schema in self.schemata}, pred)
        self.assertEqual(self.soubory(), soubory_pred)
        self.assertEqual(self.aktivni_schema(), self.aktivni)
        self.c.execute("SELECT 1 FROM pg_namespace WHERE nspname=%s;", (self.nove_schema,))
        self.assertIsNone(self.c.fetchone())

    def test_chyba_kopirovani_po_aktivaci_nevraci_db(self) -> None:
        self.pripravit_zmenu_csu()
        soubory_pred = self.soubory()
        with patch.object(aktualizovat_data.shutil, "copyfile", side_effect=OSError("Chyba kopie")):
            with self.assertRaisesRegex(RuntimeError, "DB je aktualizovaná.*CIS0100_CS.csv"):
                self.aktualizovat()
        self.assertEqual(self.soubory(), soubory_pred)
        self.assertEqual(self.aktivni_schema(), self.nove_schema)
        self.assertTrue(self.snapshot(self.nove_schema)[0])
        self.assertTrue(self.snapshot(self.aktivni)[0])
