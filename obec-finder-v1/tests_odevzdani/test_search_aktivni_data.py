"""HTTP vyhledávání a převod nad dvěma verzemi v oddělené databázi test_*."""

from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import sys
import threading
import unittest
from unittest.mock import patch
from uuid import uuid4

from fastapi.testclient import TestClient
from httpx import Response
import psycopg2
from psycopg2 import sql

from testovaci_db import pripojit_testovaci_db

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import main
from aktivni_data import (
    nacist_aktivni_schema, nastavit_aktivni_schema, vytvorit_tabulku_aktivnich_dat,
)


class SearchAktivniDataTest(unittest.TestCase):
    def setUp(self) -> None:
        self.conn = pripojit_testovaci_db()
        self.c = self.conn.cursor()
        self.schemata = []
        self.spojeni_api = []
        self.vlastni_ukazatel = False
        self.addCleanup(self.uklid)
        self.c.execute("SELECT to_regclass('public.aktivni_data');")
        if self.c.fetchone()[0] is not None:
            self.fail("Testovací DB už obsahuje public.aktivni_data; test ji nesmí přepsat.")
        self.vlastni_ukazatel = True
        with self.conn:
            self.c.execute("CREATE EXTENSION IF NOT EXISTS ltree WITH SCHEMA public;")
            vytvorit_tabulku_aktivnich_dat(self.c)
            for verze in ("A", "B"):
                schema = 'test_search_' + uuid4().hex + ' "citace'
                self.schemata.append(schema)
                self.c.execute(sql.SQL("CREATE SCHEMA {schema}").format(schema=sql.Identifier(schema)))
                self.c.execute(sql.SQL("""
                    CREATE TABLE {uzly} (
                        pk_id INTEGER PRIMARY KEY, parent_id INTEGER, typ TEXT, nazev TEXT,
                        ltree_path public.ltree
                    );
                    CREATE TABLE {ids} (
                        location_pk INTEGER REFERENCES {uzly}(pk_id),
                        value TEXT, type TEXT, priority INTEGER
                    );
                    INSERT INTO {uzly} VALUES
                        (1,NULL,'KRAJ',%s,'1'), (2,1,'OKRES',%s,'1.2'), (3,2,'OBEC',%s,'1.2.3');
                    INSERT INTO {ids} VALUES
                        (3,'00523456','ICO',80), (3,'523456','KOD_OBCE',100),
                        (3,'523456','ZUJ',90),
                        (3,'Q123','QCODE',90), (3,'Javorov','NAZEV',100),
                        (1,'CZ010','NUTS3',80), (2,'CZ0100','LAU1',80),
                        (1,'3140','CSU_KRAJ',80), (2,'40908','CSU_OKRES',80);
                """).format(uzly=sql.Identifier(schema, "geo_locations"), ids=sql.Identifier(schema, "ids")),
                    ("Kraj " + verze, "Okres " + verze, "Obec " + verze))
            nastavit_aktivni_schema(self.c, self.schemata[0])
        self.patch_pripojeni = patch.object(main, "pripojit_databazi", side_effect=self.spojeni_pro_api)
        self.patch_pripojeni.start()
        self.addCleanup(self.patch_pripojeni.stop)
        # Testy připravují vlastní verze dat, proto startup nespouštějí.
        self.client = TestClient(main.app)
        self.addCleanup(self.client.close)

    def spojeni_pro_api(self) -> psycopg2.extensions.connection:
        conn = pripojit_testovaci_db()
        self.spojeni_api.append(conn)
        return conn

    def uklid(self) -> None:
        try:
            self.conn.rollback()
            if self.vlastni_ukazatel:
                self.c.execute("DROP TABLE IF EXISTS public.aktivni_data;")
            for schema in self.schemata:
                self.c.execute(sql.SQL("DROP SCHEMA IF EXISTS {schema} CASCADE").format(schema=sql.Identifier(schema)))
            self.conn.commit()
        finally:
            self.conn.close()
            for conn in self.spojeni_api:
                conn.close()

    def hledat(
        self, query: str = "523456", typ: str = "ico", location_type: str = "", **filtry: object,
    ) -> Response:
        if typ:
            filtry.setdefault("search_type", typ)
        if location_type:
            filtry["location_type"] = location_type
        return self.client.get("/search/" + query, params=filtry)

    def doplnit_data(self, dotaz: str) -> None:
        schema = self.schemata[0]
        with self.conn:
            self.c.execute(sql.SQL(dotaz).format(
                uzly=sql.Identifier(schema, "geo_locations"),
                ids=sql.Identifier(schema, "ids"),
            ))

    def test_presne_hledani_uzemnich_kodu(self) -> None:
        for vstup, typ, kod, jednotka in (
            ("003140", "csu_kraj", "3140", "KRAJ"),
            ("40908", "csu_okres", "40908", "OKRES"),
            ("523456", "lau", "523456", "OBEC"),
        ):
            with self.subTest(vstup=vstup):
                data = self.json_200(self.hledat(vstup, typ, fuzzy=False, include_parents=False))
                self.assertEqual(data["status"], "exact_match")
                self.assertEqual([(r["kod"], r["typ"], r["typ_uzlu"]) for r in data["results"]],
                                 [(kod, typ.upper(), jednotka)])

    def test_prevod_normalizuje_ico_a_cte_aktivni_verzi(self) -> None:
        params = dict(value="523456", source_type="ico", target_type="nuts3", target_unit_type="kraj")
        for schema, verze in zip(self.schemata, ("A", "B")):
            with self.conn:
                nastavit_aktivni_schema(self.c, schema)
            response = self.client.get("/convert", params=params)
            self.assertEqual(response.status_code, 200, response.text)
            self.assertEqual(response.json(), {
                "status": "converted", "source_type": "ico", "target_type": "nuts3",
                "results": [{
                    "source_name": "Obec " + verze, "source_unit_type": "OBEC",
                    "target_name": "Kraj " + verze, "target_unit_type": "KRAJ",
                    "target_code": "CZ010",
                }],
            })

    def test_prevod_rozlisuje_jednotky_a_odstranuje_duplicitni_shody(self) -> None:
        self.doplnit_data("""
            INSERT INTO {uzly} VALUES (4,2,'OBEC','Druhá obec','1.2.4');
            INSERT INTO {ids} VALUES
                (4,'523456','ZUJ',90), (2,'CZ0100','LAU1',80),
                (3,'12345','PSC',80), (3,'12346','PSC',80);
        """)
        for target_type, ocekavane in (
            ("lau1", [("Obec A", "CZ0100"), ("Druhá obec", "CZ0100")]),
            ("psc", [("Obec A", "12345"), ("Obec A", "12346")]),
        ):
            with self.subTest(target_type=target_type):
                response = self.client.get("/convert",
                                        params=dict(value="523456", target_type=target_type))
                self.assertEqual(response.status_code, 200, response.text)
                self.assertEqual(response.json()["status"], "converted")
                self.assertEqual([(r["source_name"], r["target_code"]) for r in response.json()["results"]],
                                 ocekavane)

    def test_prevod_rozlisuje_neplatny_vstup_chybejici_shodu_a_chybejici_cil(self) -> None:
        for params, status in (
            (dict(value="523456"), 422),
            (dict(target_type="ico"), 422),
            (dict(value="523456", target_type="neznámý"), 422),
            (dict(value="523456", target_type="ico", source_type="neznámý"), 422),
            (dict(value="523456", target_type="ico", target_unit_type="neznámý"), 422),
            (dict(value="523456x", target_type="ico"), 422),
            (dict(value="523457", source_type="lau", target_type="ico"), 404),
            (dict(value="CZ010", source_type="nuts3", target_type="ico"), 200),
            (dict(value="523456", source_type="lau", target_type="lau1", target_unit_type="obec"), 200),
        ):
            with self.subTest(params=params):
                response = self.client.get("/convert", params=params)
                self.assertEqual(response.status_code, status, response.text)
                if status == 200:
                    self.assertEqual(response.json(), {
                        "status": "target_not_found", "source_type": params["source_type"],
                        "target_type": params["target_type"], "results": [],
                    })

    def test_prevod_zachova_zadane_typy_kodu_obce(self) -> None:
        response = self.client.get("/convert",
                                params=dict(value="523456", source_type="ruian_obec", target_type="lau"))
        data = self.json_200(response)
        self.assertEqual((data["status"], data["source_type"], data["target_type"]),
                         ("converted", "ruian_obec", "lau"))
        self.assertEqual([r["target_code"] for r in data["results"]], ["523456"])

    def test_fuzzy_pocet_oprav_a_vypnuti(self) -> None:
        jedna_oprava = self.json_200(self.hledat("523465", "lau", include_parents=False))
        self.assertEqual(jedna_oprava["status"], "fuzzy_match")
        self.assertEqual([(r["kod"], r["shoda"]) for r in jedna_oprava["results"]],
                         [("523456", "1 oprava")])

        self.assertEqual(self.hledat("523465X", "lau").status_code, 404)
        dve_opravy = self.json_200(self.hledat("523465X", "lau", max_edits=2, include_parents=False))
        self.assertEqual([(r["kod"], r["shoda"]) for r in dve_opravy["results"]],
                         [("523456", "2 opravy")])

        odpoved = self.hledat("523465", "lau", fuzzy=False)
        self.assertEqual(odpoved.status_code, 404)
        self.assertEqual(odpoved.json()["detail"], "Přesná shoda nenalezena.")

    def test_neplatne_parametry_a_prazdny_dotaz_nepouziji_db(self) -> None:
        with patch.object(main, "pripojit_databazi", side_effect=AssertionError("Neplatný vstup nesmí používat DB.")):
            for filtry in ({"fuzzy_limit": 0}, {"max_edits": 3},
                           {"location_type": "neplatny"}, {"search_type": "lau2"}):
                with self.subTest(filtry=filtry):
                    self.assertEqual(self.hledat(**filtry).status_code, 422)
            self.assertEqual(self.hledat("   ").status_code, 422)

    def test_filtr_typu_pred_fuzzy_limitem(self) -> None:
        self.doplnit_data("""
            INSERT INTO {uzly} VALUES (4,3,'CAST_OBCE','Část','1.2.3.4');
            INSERT INTO {ids} VALUES (1,'123440','PSC',100), (4,'123450','PSC',50);
        """)
        bez_filtru = self.json_200(self.hledat("1234x0", "psc", fuzzy_limit=1, include_parents=False))
        self.assertEqual([r["kod"] for r in bez_filtru["results"]], ["123440"])
        data = self.json_200(self.hledat("1234x0", "psc", "cast_obce", fuzzy_limit=1))
        self.assertEqual(data["status"], "fuzzy_match")
        self.assertEqual([(r["kod"], r["typ_uzlu"]) for r in data["results"]], [("123450", "CAST_OBCE")])

    def json_200(self, odpoved: Response) -> dict:
        self.assertEqual(odpoved.status_code, 200, odpoved.text)
        return odpoved.json()

    def test_psc_vraci_vsechny_nalezene_typy_a_spolecne_predky_jednou(self) -> None:
        self.doplnit_data("""
            INSERT INTO {uzly} VALUES
                (4,3,'MESTSKA_CAST','Městská část','1.2.3.4'),
                (5,3,'CAST_OBCE','Jaktař','1.2.3.5'),
                (6,3,'KATASTRALNI_UZEMI','Sousední katastr','1.2.3.6');
            INSERT INTO {ids} VALUES
                (3,'74601','PSC',50), (4,'74601','PSC',60),
                (5,'74601','PSC',60), (6,'600019','KOD_KU',85);
        """)
        for dotaz, status in (("74601", "exact_match"), ("746 01", "exact_match"),
                              ("7460x", "fuzzy_match")):
            with self.subTest(dotaz=dotaz):
                response = self.hledat(dotaz, "psc")
                data = self.json_200(response)
                self.assertEqual((data["status"], data["count"]), (status, 5))
                uzly = {r["typ_uzlu"]: r for r in data["results"]}
                self.assertEqual(set(uzly), {"KRAJ", "OKRES", "OBEC", "MESTSKA_CAST", "CAST_OBCE"})
                self.assertEqual(len(data["results"]), len(uzly))
                self.assertEqual(uzly["CAST_OBCE"]["nazev"], "Jaktař")
                for typ in ("OBEC","MESTSKA_CAST","CAST_OBCE"):
                    self.assertEqual(uzly[typ]["typ"], "PSC")
                    self.assertEqual(uzly[typ]["kod"], "74601")
                    self.assertIsNotNone(uzly[typ]["shoda"])
                for typ in ("KRAJ","OKRES"):
                    self.assertEqual(uzly[typ]["kod"], "74601")
                    self.assertEqual(uzly[typ]["typ"], "PSC")
                    self.assertEqual(uzly[typ]["shoda"], uzly["CAST_OBCE"]["shoda"])
                self.assertIn("Obec A (OBEC)", uzly["CAST_OBCE"]["cesta"])

    def test_stejna_jmena_jsou_odlisne_uzly(self) -> None:
        self.doplnit_data("""
            INSERT INTO {uzly} VALUES
                (4,3,'CAST_OBCE','Stejný název','1.2.3.4'),
                (5,2,'OBEC','Druhá obec','1.2.5'),
                (6,5,'CAST_OBCE','Stejný název','1.2.5.6');
            INSERT INTO {ids} VALUES (4,'74601','PSC',60), (6,'74601','PSC',60);
        """)
        response = self.hledat("74601", "psc")
        data = self.json_200(response)
        self.assertEqual(data["count"], 6)
        casti = [r for r in data["results"] if r["typ_uzlu"] == "CAST_OBCE"]
        self.assertEqual([r["nazev"] for r in casti], ["Stejný název"] * 2)
        self.assertEqual({r["cesta"] for r in casti},
                         {"Kraj A (KRAJ) > Okres A (OKRES) > Obec A (OBEC)",
                          "Kraj A (KRAJ) > Okres A (OKRES) > Druhá obec (OBEC)"})
        self.assertEqual(len([r for r in data["results"] if r["typ_uzlu"] == "OBEC"]), 2)

    def test_presna_shoda_dava_prednost_presnemu_zapisu_a_vaze_upravu_na_typ(self) -> None:
        self.doplnit_data("""
            UPDATE {ids} SET location_pk = 2 WHERE type = 'ZUJ';
            INSERT INTO {ids} VALUES (1,'00523456','GEONAMES',200);
        """)
        response = self.hledat("00523456", "", fuzzy="false", include_parents="false")
        data = self.json_200(response)
        self.assertEqual(data["status"], "exact_match")
        self.assertEqual([(r["typ"], r["kod"], r["shoda"]) for r in data["results"]],
                         [("ICO", "00523456", "100 %"), ("KOD_OBCE", "523456", "100 %"),
                          ("ZUJ", "523456", "100 %")])

    def test_fuzzy_priorita_rozhodne_pred_razenim_kodu_a_limitem(self) -> None:
        # Oba kódy jsou jednu opravu od 52345x. ZÚJ je lexikograficky první
        # a má vyšší prioritu v tabulce, ale KOD_OBCE má vyšší prioritu typu.
        self.doplnit_data("UPDATE {ids} SET value='523455', priority=200 WHERE type='ZUJ'")
        for limit, ocekavane in (
            (2, [("KOD_OBCE", "523456", "1 oprava"), ("ZUJ", "523455", "1 oprava")]),
            (1, [("KOD_OBCE", "523456", "1 oprava")]),
        ):
            with self.subTest(limit=limit):
                data = self.json_200(self.hledat("52345x", "", fuzzy_limit=limit, include_parents=False))
                self.assertEqual(data["status"], "fuzzy_match")
                self.assertEqual([(r["typ"], r["kod"], r["shoda"]) for r in data["results"]], ocekavane)

    def test_fuzzy_predci_prebiraji_spravny_kod_a_pocet_oprav_kazdeho_nalezu(self) -> None:
        self.doplnit_data("""
            INSERT INTO {uzly} VALUES
                (4,3,'KATASTRALNI_UZEMI','Katastr 1','1.2.3.4'),
                (5,3,'KATASTRALNI_UZEMI','Katastr 2','1.2.3.5');
            INSERT INTO {ids} VALUES (4,'600016','KOD_KU',85), (5,'600019','KOD_KU',85);
        """)
        data = self.json_200(self.hledat("600016x", "kod_ku", max_edits=2))
        self.assertEqual((data["status"], data["count"]), ("fuzzy_match", 8))
        shody = [("600016", "1 oprava"), ("600019", "2 opravy")]
        self.assertEqual(
            [(r["typ_uzlu"], r["kod"], r["shoda"], r["je_predek"]) for r in data["results"]],
            [(typ, kod, shoda, typ != "KATASTRALNI_UZEMI")
             for typ in ("KATASTRALNI_UZEMI", "OBEC", "OKRES", "KRAJ") for kod, shoda in shody],
        )

        bez_predku = self.json_200(self.hledat("600016", "kod_ku", include_parents=False))
        self.assertEqual([(r["nazev"], r["je_predek"], r["cesta"]) for r in bez_predku["results"]],
                         [("Katastr 1", False, "Kraj A (KRAJ) > Okres A (OKRES) > Obec A (OBEC)")])
        okres = self.json_200(self.hledat("600016", "kod_ku", "okres"))
        self.assertEqual([(r["nazev"], r["je_predek"]) for r in okres["results"]], [("Okres A", True)])

    def test_rozpracovany_pozadavek_dokonci_puvodni_verzi(self) -> None:
        nacteno = threading.Event()
        pokracovat = threading.Event()
        volani = []

        def nacist_s_pauzou(cursor: psycopg2.extensions.cursor) -> str:
            schema = nacist_aktivni_schema(cursor)
            volani.append(schema)
            nacteno.set()
            if not pokracovat.wait(timeout=5):
                raise RuntimeError("Test neuvolnil rozpracovaný požadavek.")
            return schema

        with patch.object(main, "nacist_aktivni_schema", side_effect=nacist_s_pauzou):
            with ThreadPoolExecutor(max_workers=1) as executor:
                future = executor.submit(self.hledat)
                try:
                    self.assertTrue(nacteno.wait(timeout=5))
                    with self.conn:
                        nastavit_aktivni_schema(self.c, self.schemata[1])
                        # Rozpracovaný dotaz musí vidět i původní řádky v původním schématu.
                        self.c.execute(sql.SQL("""
                            UPDATE {uzly} SET nazev='Změněný rodič' WHERE pk_id=1;
                            UPDATE {ids} SET value='00876543' WHERE type='ICO';
                        """).format(uzly=sql.Identifier(self.schemata[0], "geo_locations"),
                                    ids=sql.Identifier(self.schemata[0], "ids")))
                finally:
                    pokracovat.set()
                puvodni = self.json_200(future.result(timeout=5))

        self.assertEqual(volani, [self.schemata[0]])
        self.assertEqual([(r["nazev"], r["kod"]) for r in puvodni["results"]],
                         [("Obec A", "00523456"), ("Okres A", "00523456"), ("Kraj A", "00523456")])
        nova = self.json_200(self.hledat())
        self.assertEqual([r["nazev"] for r in nova["results"]], ["Obec B", "Okres B", "Kraj B"])
