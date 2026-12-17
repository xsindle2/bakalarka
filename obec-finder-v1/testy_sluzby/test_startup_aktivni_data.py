"""První nastavení a zachování ukazatele při startupu v oddělené test_ DB."""

from contextlib import ExitStack
import csv
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch
from uuid import uuid4

from fastapi.testclient import TestClient
import psycopg2
from psycopg2 import sql

from testovaci_db import pripojit_testovaci_db

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import main
from aktivni_data import nacist_aktivni_schema, nastavit_aktivni_schema

IMPORTY = (
    "sestavit_uzemni_zaklad", "nahradit_ico_obci",
    "nahradit_ico_mestskych_casti", "nahradit_wikidata_obci",
    "nahradit_psc", "nahradit_mesta_obce",
)


class StartupAktivniDataTest(unittest.TestCase):
    def setUp(self) -> None:
        self.conn = pripojit_testovaci_db()
        self.c = self.conn.cursor()
        self.vlastni_public = False
        self.schema = "test_startup_" + uuid4().hex
        self.spojeni = []
        self.addCleanup(self.uklid)
        self.c.execute("""
            SELECT to_regclass('public.aktivni_data'),
                   to_regclass('public.geo_locations'), to_regclass('public.ids');
        """)
        if any(self.c.fetchone()):
            self.fail("Testovací DB už obsahuje aplikační tabulky v public; test je nesmí přepsat.")
        self.vlastni_public = True
        self.patch_pripojeni = patch.object(main, "pripojit_databazi", side_effect=self.spojeni_pro_aplikaci)
        self.patch_pripojeni.start()
        self.addCleanup(self.patch_pripojeni.stop)
        cas = patch.object(main, "datetime")
        self.cas = cas.start()
        self.cas.now.return_value.strftime.return_value = self.schema
        self.addCleanup(cas.stop)

    def spojeni_pro_aplikaci(self) -> psycopg2.extensions.connection:
        conn = pripojit_testovaci_db()
        self.spojeni.append(conn)
        return conn

    def test_nedostupna_databaze_ukonci_start(self) -> None:
        chyba = psycopg2.OperationalError("databáze je nedostupná")
        with patch.object(main, "pripojit_databazi", side_effect=chyba) as pripojit, \
                patch.object(main.time, "sleep") as cekat:
            with self.assertRaisesRegex(RuntimeError, "ani po 10 pokusech") as vyjimka:
                main.startup_db()

        self.assertIs(vyjimka.exception.__cause__, chyba)
        self.assertEqual(pripojit.call_count, 10)
        self.assertEqual(cekat.call_count, 9)

    def uklid(self) -> None:
        try:
            self.conn.rollback()
            if self.vlastni_public:
                self.c.execute("""
                    DROP TABLE IF EXISTS public.ids;
                    DROP TABLE IF EXISTS public.geo_locations;
                    DROP TABLE IF EXISTS public.aktivni_data;
                """)
                self.c.execute(sql.SQL("DROP SCHEMA IF EXISTS {schema} CASCADE").format(schema=sql.Identifier(self.schema)))
            self.conn.commit()
        finally:
            self.conn.close()
            for conn in self.spojeni:
                conn.close()

    def snapshot(self, schema: str) -> tuple:
        self.c.execute(sql.SQL("SELECT * FROM {uzly} ORDER BY pk_id").format(uzly=sql.Identifier(schema, "geo_locations")))
        uzly = self.c.fetchall()
        self.c.execute(sql.SQL("SELECT * FROM {ids} ORDER BY pk").format(ids=sql.Identifier(schema, "ids")))
        return uzly, self.c.fetchall()

    def test_prvni_naplneni_a_opakovany_start(self) -> None:
        # Kontext TestClient spustí startup a načte skutečné místní CSV.
        with TestClient(main.app) as client:
            self.assertEqual(nacist_aktivni_schema(self.c), self.schema)
            for kod, typ, nazev in (("505927", "lau", "Opava"), ("600016", "kod_ku", "Abertamy")):
                with self.subTest(kod=kod):
                    odpoved = client.get(f"/search/{kod}", params={
                        "search_type": typ, "fuzzy": False, "include_parents": False,
                    })
                    self.assertEqual(odpoved.status_code, 200, odpoved.text)
                    self.assertEqual([(r["nazev"], r["kod"]) for r in odpoved.json()["results"]],
                                     [(nazev, kod)])
        uzly, ids = self.snapshot(self.schema)
        self.assertTrue({"ICO", "QCODE", "GEONAMES", "PSC", "MESTA_OBCE"} <= {r[3] for r in ids})
        with (main.SLOZKA_TABULEK / "VAZ0043_0101_CS.csv").open(encoding="utf-8", newline="") as soubor:
            pocet_obci = sum(1 for _ in csv.DictReader(soubor))
        self.assertEqual(sum(r[2] == "OBEC" for r in uzly), pocet_obci)

        with ExitStack() as stack:
            for jmeno in IMPORTY:
                stack.enter_context(patch.object(main, jmeno, side_effect=AssertionError("Import se nesmí opakovat.")))
            with TestClient(main.app):
                self.assertEqual(nacist_aktivni_schema(self.c), self.schema)
        self.assertEqual(self.snapshot(self.schema), (uzly, ids))
        self.assertTrue(all(conn.closed for conn in self.spojeni))

    def overit_rollback(self) -> None:
        self.c.execute("SELECT 1 FROM pg_namespace WHERE nspname=%s", (self.schema,))
        self.assertIsNone(self.c.fetchone())
        self.c.execute("SELECT to_regclass('public.aktivni_data');")
        self.assertIsNone(self.c.fetchone()[0])
        self.assertTrue(all(conn.closed for conn in self.spojeni))

    def test_chyba_po_zapisu_ukazatele_vrati_i_ukazatel(self) -> None:
        def selhat_po_zapisu(cursor, schema):
            nastavit_aktivni_schema(cursor, schema)
            raise RuntimeError("Test chyby ukazatele")

        with patch.object(main, "nastavit_aktivni_schema", side_effect=selhat_po_zapisu):
            with self.assertRaisesRegex(RuntimeError, "Test chyby ukazatele"):
                main.startup_db()
        self.overit_rollback()

    def test_chybejici_csv_vrati_ukazatel(self) -> None:
        with tempfile.TemporaryDirectory() as slozka:
            tabulky = Path(slozka)
            for soubor in main.SLOZKA_TABULEK.glob("*.csv"):
                if soubor.name != "CIS0100_CS.csv":
                    (tabulky / soubor.name).symlink_to(soubor)
            with patch.object(main, "SLOZKA_TABULEK", tabulky):
                with self.assertRaisesRegex(FileNotFoundError, "CIS0100_CS.csv"):
                    main.startup_db()
        self.overit_rollback()
