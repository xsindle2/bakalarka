"""Chování aktualizace před připojením k databázi."""

from contextlib import ExitStack, redirect_stdout
import csv
import io
from pathlib import Path
import shutil
import sys
import tempfile
import unittest
from unittest.mock import patch

KOREN_APLIKACE = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(KOREN_APLIKACE))
from sprava_dat import aktualizovat_data
from sprava_dat.porovnat_tabulky import SOUBORY

DOWNLOADERY = (
    "stahni_csu", "stahni_katastralni_uzemi", "stahni_ico_obci", "stahni_ico_mestske_casti",
    "stahni_wikidata", "stahni_psc", "stahni_mesta_obce",
)


class AktualizaceDatTest(unittest.TestCase):
    def setUp(self) -> None:
        adresar = tempfile.TemporaryDirectory()
        self.addCleanup(adresar.cleanup)
        self.root = Path(adresar.name)
        self.puvodni, self.nove = self.root / "tabulky", self.root / "tabulky_nove"
        self.puvodni.mkdir()
        self.nove.mkdir()
        for nazev, (sloupce, oddelovac, kodovani) in SOUBORY.items():
            with (self.puvodni / nazev).open("w", encoding=kodovani, newline="") as soubor:
                csv.writer(soubor, delimiter=oddelovac).writerows([sloupce, ["1"] * len(sloupce)])
            shutil.copyfile(self.puvodni / nazev, self.nove / nazev)

        stack = ExitStack()
        self.addCleanup(stack.close)
        stack.enter_context(patch.multiple(aktualizovat_data, SLOZKA_PUVODNI=self.puvodni, SLOZKA_NOVE=self.nove))
        for funkce in DOWNLOADERY:
            stack.enter_context(patch.object(aktualizovat_data, funkce))
        self.pripojit = stack.enter_context(patch.object(
            aktualizovat_data, "pripojit_databazi",
            side_effect=AssertionError("Aktualizace se nemá dostat k databázi."),
        ))

    def test_shodna_csv_nepotrebuji_databazi(self) -> None:
        with redirect_stdout(io.StringIO()):
            report = aktualizovat_data.aktualizovat_data()
        self.assertEqual((report["stav"], report["zmenene"]), ("beze_zmen", []))
        self.assertEqual(report["nezmenene"], list(SOUBORY))
        self.pripojit.assert_not_called()

    def test_neuplna_uzemni_sada_zastavi_beh(self) -> None:
        (self.nove / "CIS0100_CS.csv").unlink()
        with redirect_stdout(io.StringIO()), self.assertRaisesRegex(ValueError, "Chybějící.*CIS0100"):
            aktualizovat_data.aktualizovat_data()
        aktualizovat_data.stahni_ico_obci.assert_not_called()
        self.pripojit.assert_not_called()
