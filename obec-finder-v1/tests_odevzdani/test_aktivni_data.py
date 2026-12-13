"""Ukazatel aktivního schématu pouze v oddělené databázi test_*."""

from pathlib import Path
import sys
import unittest
from uuid import uuid4

import psycopg2
from psycopg2 import sql

from testovaci_db import pripojit_testovaci_db

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from aktivni_data import (
    nacist_aktivni_schema, nastavit_aktivni_schema, vytvorit_tabulku_aktivnich_dat,
)


class AktivniDataTest(unittest.TestCase):
    def setUp(self) -> None:
        self.conn = pripojit_testovaci_db()
        self.c = self.conn.cursor()
        self.vlastni_ukazatel = False
        self.schemata = []
        self.addCleanup(self.uklid)
        self.c.execute("SELECT to_regclass('public.aktivni_data');")
        if self.c.fetchone()[0] is not None:
            self.fail("Testovací DB už obsahuje public.aktivni_data; test ji nesmí přepsat.")
        self.vlastni_ukazatel = True
        with self.conn:
            vytvorit_tabulku_aktivnich_dat(self.c)
            for _ in range(2):
                schema = 'test_verze_' + uuid4().hex + ' "citace'
                self.schemata.append(schema)
                self.c.execute(sql.SQL("CREATE SCHEMA {schema}").format(schema=sql.Identifier(schema)))
                self.c.execute(sql.SQL("""
                    CREATE TABLE {uzly} (pk_id INTEGER PRIMARY KEY, nazev TEXT);
                    CREATE TABLE {ids} (location_pk INTEGER, value TEXT);
                    INSERT INTO {uzly} VALUES (1, 'Kontrolní uzel');
                    INSERT INTO {ids} VALUES (1, '000001');
                """).format(uzly=sql.Identifier(schema, "geo_locations"), ids=sql.Identifier(schema, "ids")))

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

    def test_jediny_radek_a_neprazdny_zaznam(self) -> None:
        with self.conn:
            nastavit_aktivni_schema(self.c, self.schemata[0])
        for dotaz in (
            "INSERT INTO public.aktivni_data(id,schema_name) VALUES (2,'jine');",
            "INSERT INTO public.aktivni_data(schema_name) VALUES ('druhy');",
            "UPDATE public.aktivni_data SET schema_name = NULL;",
        ):
            with self.subTest(dotaz=dotaz):
                with self.assertRaises(psycopg2.IntegrityError):
                    with self.conn:
                        self.c.execute(dotaz)
                self.assertEqual(nacist_aktivni_schema(self.c), self.schemata[0])

    def test_druhe_pripojeni_vidi_zmenu_az_po_commitu(self) -> None:
        with self.conn:
            nastavit_aktivni_schema(self.c, self.schemata[0])
        druha_conn = pripojit_testovaci_db()
        try:
            with druha_conn.cursor() as druha_c:
                self.assertEqual(nacist_aktivni_schema(druha_c), self.schemata[0])
                nastavit_aktivni_schema(self.c, self.schemata[1])
                self.assertEqual(nacist_aktivni_schema(self.c), self.schemata[1])
                self.assertEqual(nacist_aktivni_schema(druha_c), self.schemata[0])
                self.conn.commit()
                self.assertEqual(nacist_aktivni_schema(druha_c), self.schemata[1])
        finally:
            druha_conn.close()
