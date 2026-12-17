"""Izolace importů při chybě cílového schématu."""

from pathlib import Path
import sys

from psycopg2 import sql

from testovaci_db import ImportTest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from sprava_dat.importy.nahradit_ico_mestskych_casti import nahradit_ico_mestskych_casti
from sprava_dat.importy.nahradit_ico_obci import nahradit_ico_obci
from sprava_dat.importy.nahradit_mesta_obce import nahradit_mesta_obce
from sprava_dat.importy.nahradit_psc import nahradit_psc
from sprava_dat.importy.nahradit_wikidata_obci import nahradit_wikidata_obci


class SchemaImportuTest(ImportTest):
    def test_import_nepouzije_docasne_tabulky_pri_chybe_schematu(self) -> None:
        self.pripravit_schema("zdroj.csv", "INSERT INTO {uzly} VALUES (1, 'OBEC', 'Kontrolní obec')")
        self.c.execute("SHOW search_path")
        cesta = self.c.fetchone()[0]
        with self.conn:
            self.c.execute(sql.SQL("DROP TABLE {}").format(self.ids))
        for importovat, obsah in (
            (nahradit_ico_obci, "ico;kod_obce\n00000011;500001\n"),
            (nahradit_ico_mestskych_casti, "ico;nazev\n00000011;Praha 1\n"),
            (nahradit_mesta_obce, "zuj;id_mesta_obce\n500001;11\n"),
            (nahradit_psc, "psc;kodobce;kodmomc;kodcobce\n11000;500001;;\n"),
            (nahradit_wikidata_obci, "qcode,kod_obce,geonames\nQ11,500001,11\n"),
        ):
            self.soubor.write_text(obsah, encoding="ascii")
            for schema in (self.schema + "_chybi", self.schema, "pg_temp"):
                with self.subTest(importovat=importovat.__name__, schema=schema):
                    with self.assertRaisesRegex(ValueError, "Cílové schéma"), self.conn:
                        importovat(self.c, self.soubor, schema)
                    self.c.execute("SHOW search_path")
                    self.assertEqual(self.c.fetchone()[0], cesta)
                    self.c.execute("SELECT * FROM pg_temp.ids")
                    self.assertEqual(self.c.fetchall(), [(1, "00000001")])
