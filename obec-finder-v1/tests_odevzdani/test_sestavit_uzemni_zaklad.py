"""Sestavení schématu v samostatném PostgreSQL test_*; používá skutečné ltree."""

import csv
from pathlib import Path
import sys
import tempfile
import unittest
from uuid import uuid4

import psycopg2
from psycopg2 import sql

from testovaci_db import pripojit_testovaci_db

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "pomocne-scripty"))
from sestavit_uzemni_zaklad import sestavit_uzemni_zaklad


class SestaveniUzemiTest(unittest.TestCase):
    def setUp(self) -> None:
        self.conn = pripojit_testovaci_db()
        self.c = self.conn.cursor()
        self.schema = "test_sestaveni_" + uuid4().hex
        self.addCleanup(self.uklid)
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.slozka = Path(directory.name)
        self.data = {
            "UI_KATASTRALNI_UZEMI.csv": [
                dict(KOD="600019", NAZEV="Katastr A", OBEC_KOD="500001"),
                dict(KOD="600041", NAZEV="Katastr B", OBEC_KOD="500001"),
                dict(KOD="600016", NAZEV="Katastr C", OBEC_KOD="500002"),
            ],
            "CIS0100_CS.csv": [
                dict(chodnota="3000", text="Extra-Regio", cznuts="CZZZZ", kod_ruian=""),
                dict(chodnota="3018", text="Hlavní město Praha", cznuts="CZ010", kod_ruian="19"),
                dict(chodnota="3026", text="Středočeský kraj", cznuts="CZ020", kod_ruian="27"),
            ],
            "CIS0101_CS.csv": [
                dict(chodnota="40002", text="Extra-Regio", cznuts="CZZZZZ", okres_lau="CZZZZZ", kod_ruian=""),
                dict(chodnota="40916", text="Hlavní město Praha", cznuts="CZ0100", okres_lau="CZ0100", kod_ruian="3100"),
                dict(chodnota="40169", text="Benešov", cznuts="CZ0201", okres_lau="CZ0201", kod_ruian="3201"),
            ],
            "VAZ0043_0101_CS.csv": [
                dict(chodnota1="500001", text1="Obec Stejný název", chodnota2="40916"),
                dict(chodnota1="500002", text1="Město Stejný název", chodnota2="40169"),
            ],
            "VAZ0044_0043_CS.csv": [dict(chodnota1="500054", text1="Praha 1", chodnota2="500001")],
            "VAZ0042_0043_CS.csv": [
                dict(chodnota1="000019", text1="Část A", chodnota2="500001"),
                dict(chodnota1="000020", text1="Část B", chodnota2="500002"),
            ],
        }
        self.zapsat()

    def uklid(self) -> None:
        try:
            self.conn.rollback()
            with self.conn.cursor() as c:
                c.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(self.schema)))
            self.conn.commit()
        finally:
            self.conn.close()

    def zapsat(self) -> None:
        for soubor, radky in self.data.items():
            with (self.slozka / soubor).open("w", encoding="utf-8", newline="") as f:
                writer = csv.DictWriter(f, fieldnames=list(radky[0]))
                writer.writeheader()
                writer.writerows(radky)

    def sestavit(self) -> dict:
        with self.conn:
            return sestavit_uzemni_zaklad(self.c, self.slozka, self.schema)

    def schema_neexistuje(self) -> None:
        self.c.execute("SELECT 1 FROM pg_namespace WHERE nspname=%s", (self.schema,))
        self.assertIsNone(self.c.fetchone())

    def test_strom_kody_a_konkretni_rodice_katastru(self) -> None:
        report = self.sestavit()
        self.assertEqual(report, {"schema": self.schema, "pocty": dict(KRAJ=2, OKRES=2, OBEC=2, MESTSKA_CAST=1, CAST_OBCE=2, KATASTRALNI_UZEMI=3), "okresy_bez_ruian": []})
        self.c.execute(sql.SQL("""
            SELECT u.typ,u.nazev,i.type,i.value,p.typ,p.pk_id,u.pk_id,u.ltree_path,p.ltree_path
            FROM {uzly} u JOIN {ids} i ON i.location_pk=u.pk_id
            LEFT JOIN {uzly} p ON p.pk_id=u.parent_id
        """).format(uzly=sql.Identifier(self.schema,"geo_locations"), ids=sql.Identifier(self.schema,"ids")))
        radky = self.c.fetchall()
        mapa = {(typ,typ_id,kod): (nazev,parent_typ,parent_pk,pk,cesta,parent_cesta)
                for typ,nazev,typ_id,kod,parent_typ,parent_pk,pk,cesta,parent_cesta in radky}
        for typ,typ_id,kod,parent_typ in (
            ('KRAJ','NUTS3','CZ010',None), ('KRAJ','RUIAN_KRAJ','19',None),
            ('OKRES','LAU1','CZ0100','KRAJ'), ('OKRES','RUIAN_OKRES','3100','KRAJ'),
            ('KRAJ','CSU_KRAJ','3018',None), ('OKRES','CSU_OKRES','40916','KRAJ'),
            ('OBEC','KOD_OBCE','500001','OKRES'), ('MESTSKA_CAST','MOMC','500054','OBEC'),
            ('CAST_OBCE','KOD_COBCE','19','OBEC'),
            ('KATASTRALNI_UZEMI','KOD_KU','600019','OBEC'),
        ):
            _,skut_typ,parent_pk,pk,cesta,parent_cesta = mapa[(typ,typ_id,kod)]
            self.assertEqual(skut_typ,parent_typ)
            self.assertEqual(cesta, f'{parent_cesta}.{pk}' if parent_pk else str(pk))
        self.assertEqual(mapa[('OBEC','KOD_OBCE','500001')][0], 'Stejný název')
        self.assertNotEqual(mapa[('OBEC','KOD_OBCE','500001')][2], mapa[('OBEC','KOD_OBCE','500002')][2])
        self.c.execute(sql.SQL("""
            SELECT ku.value, obec.value FROM {uzly} u
            JOIN {ids} ku ON ku.location_pk = u.pk_id AND ku.type = 'KOD_KU'
            JOIN {ids} obec ON obec.location_pk = u.parent_id AND obec.type = 'KOD_OBCE'
            ORDER BY ku.value;
        """).format(uzly=sql.Identifier(self.schema, "geo_locations"),
                     ids=sql.Identifier(self.schema, "ids")))
        self.assertEqual(self.c.fetchall(),
                         [("600016", "500002"), ("600019", "500001"), ("600041", "500001")])

    def test_ids_vyzaduje_jednotku_a_jedinecne_prirazeni(self) -> None:
        self.sestavit()
        self.c.execute(sql.SQL("SELECT pk_id FROM {} WHERE typ = 'OBEC' ORDER BY pk_id").format(
            sql.Identifier(self.schema, "geo_locations")))
        (prvni,), (druha,) = self.c.fetchall()
        vlozit = sql.SQL("INSERT INTO {} (location_pk, type, value) VALUES (%s, %s, %s)").format(
            sql.Identifier(self.schema, "ids"))

        with self.assertRaises(psycopg2.errors.NotNullViolation), self.conn:
            self.c.execute(vlozit, (None, "PSC", "12345"))

        with self.conn:
            self.c.execute(vlozit, (prvni, "PSC", "12345"))
            self.c.execute(vlozit, (druha, "PSC", "12345"))
            self.c.execute(vlozit, (prvni, "PSC", "12346"))
            self.c.execute(vlozit, (prvni, "GEONAMES", "12345"))

        with self.assertRaises(psycopg2.errors.UniqueViolation), self.conn:
            self.c.execute(vlozit, (prvni, "PSC", "12345"))

    def test_chybejici_rodic_ku_vrati_cele_schema(self) -> None:
        self.data['UI_KATASTRALNI_UZEMI.csv'][-1]['OBEC_KOD'] = '999999'
        self.zapsat()
        with self.assertRaisesRegex(ValueError, 'KÚ.*chybí obec'):
            self.sestavit()
        self.schema_neexistuje()

    def test_duplicitni_kody_po_odstraneni_nul(self) -> None:
        obce = self.data["VAZ0043_0101_CS.csv"]
        obce.append(dict(obce[0], chodnota1="00500001"))
        self.zapsat()
        with self.assertRaisesRegex(ValueError, "duplicitní"):
            self.sestavit()
        self.schema_neexistuje()

    def test_sql_chyba_vrati_cele_schema(self) -> None:
        self.data['VAZ0042_0043_CS.csv'][-1]['text1'] = 'X'*256
        self.zapsat()
        with self.assertRaises(psycopg2.DataError):
            self.sestavit()
        self.schema_neexistuje()
