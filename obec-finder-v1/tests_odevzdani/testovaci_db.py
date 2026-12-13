"""Připojení k izolované databázi a společná příprava testů importu."""

import csv
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from uuid import uuid4

import psycopg2
from psycopg2 import sql
from psycopg2.extensions import connection, cursor


def pripojit_testovaci_db() -> connection:
    databaze = os.getenv("DB_NAME", "")
    if not databaze.startswith("test_"):
        raise ValueError("Použijte samostatnou testovací databázi s prefixem test_.")
    return psycopg2.connect(
        host=os.getenv("DB_HOST"), database=databaze,
        user=os.getenv("DB_USER"), password=os.getenv("DB_PASS"),
    )


def snapshot(c: cursor, schema: str) -> tuple:
    c.execute(sql.SQL("SELECT * FROM {} ORDER BY pk_id").format(sql.Identifier(schema, "geo_locations")))
    uzly = c.fetchall()
    c.execute(sql.SQL("SELECT pk, location_pk, type, value FROM {} ORDER BY pk")
              .format(sql.Identifier(schema, "ids")))
    return uzly, c.fetchall()


class ImportTest(unittest.TestCase):
    def pripravit_schema(self, soubor: str, data: str, *, s_rodici: bool = False) -> None:
        self.conn = pripojit_testovaci_db()
        self.addCleanup(self.conn.close)
        self.c = self.conn.cursor()
        self.schema = "test_import_" + uuid4().hex + ' "citace'
        self.addCleanup(self.uklid_schema)
        with self.conn:
            self.c.execute(sql.SQL("""
                CREATE SCHEMA {schema};
                CREATE TABLE {uzly} (pk_id INTEGER PRIMARY KEY, typ TEXT, nazev TEXT);
                CREATE TABLE {ids} (
                    pk SERIAL PRIMARY KEY, location_pk INTEGER REFERENCES {uzly}(pk_id),
                    type TEXT, value VARCHAR(50)
                );
                CREATE TEMP TABLE geo_locations (pk_id INTEGER, nazev TEXT);
                CREATE TEMP TABLE ids (pk INTEGER, value TEXT);
                INSERT INTO geo_locations VALUES (1, 'Aktivní data');
                INSERT INTO ids VALUES (1, '00000001');
            """).format(schema=sql.Identifier(self.schema), uzly=self.uzly, ids=self.ids))
            if s_rodici:
                self.c.execute(sql.SQL("ALTER TABLE {u} ADD parent_id INTEGER REFERENCES {u}(pk_id)")
                               .format(u=self.uzly))
            self.c.execute(sql.SQL(data).format(uzly=self.uzly, ids=self.ids))
        adresar = TemporaryDirectory()
        self.addCleanup(adresar.cleanup)
        self.soubor = Path(adresar.name) / soubor

    @property
    def uzly(self) -> sql.Identifier:
        return sql.Identifier(self.schema, "geo_locations")

    @property
    def ids(self) -> sql.Identifier:
        return sql.Identifier(self.schema, "ids")

    def uklid_schema(self) -> None:
        self.conn.rollback()
        with self.conn, self.conn.cursor() as c:
            c.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(self.schema)))

    def snapshot(self) -> tuple:
        return snapshot(self.c, self.schema)

    def zapsat_csv(self, hlavicka: tuple, radky: list, *,
                   oddelovac: str = ";", kodovani: str = "utf-8") -> None:
        with self.soubor.open("w", encoding=kodovani, newline="") as soubor:
            writer = csv.writer(soubor, delimiter=oddelovac)
            writer.writerow(hlavicka)
            writer.writerows(radky)
