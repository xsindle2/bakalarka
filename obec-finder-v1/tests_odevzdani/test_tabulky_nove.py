"""Oddělené CSV a porovnání bez sítě a bez databáze."""

from contextlib import redirect_stdout
import importlib.util
import io
from pathlib import Path
import shutil
import sys
import tempfile
import unittest
from unittest.mock import MagicMock, patch

KOREN_APLIKACE = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(KOREN_APLIKACE))
STAHOVANI = KOREN_APLIKACE / "sprava_dat" / "stahovani"
from sprava_dat import porovnat_tabulky

DOWNLOADERY = (
    "stahni_csu.py", "stahni_ico_obci.py",
)


class TabulkyNoveTest(unittest.TestCase):
    def setUp(self) -> None:
        adresar = tempfile.TemporaryDirectory()
        self.addCleanup(adresar.cleanup)
        self.root = Path(adresar.name)
        self.puvodni = self.root / "tabulky"
        self.nove = self.root / "tabulky_nove"
        self.skripty = self.root / "sprava_dat" / "stahovani"
        for slozka in (self.puvodni, self.nove, self.skripty):
            slozka.mkdir(parents=True)
        for nazev in DOWNLOADERY:
            shutil.copyfile(STAHOVANI / nazev, self.skripty / nazev)
        for nazev in porovnat_tabulky.SOUBORY:
            (self.puvodni / nazev).write_bytes(b"puvodni\n")

    def nacist_downloader(self, nazev: str) -> object:
        self.addCleanup(self.overit_puvodni_beze_zmeny)
        spec = importlib.util.spec_from_file_location("test_downloader", self.skripty / nazev)
        modul = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(modul)
        return modul

    def odpoved(self, obsah: bytes = b"", data: object = None) -> MagicMock:
        odpoved = MagicMock()
        odpoved.__enter__.return_value = odpoved
        odpoved.content = obsah
        odpoved.json.return_value = data
        return odpoved

    def overit_puvodni_beze_zmeny(self) -> None:
        self.assertEqual(sorted(p.name for p in self.puvodni.iterdir()), sorted(porovnat_tabulky.SOUBORY))
        for nazev in porovnat_tabulky.SOUBORY:
            self.assertEqual((self.puvodni / nazev).read_bytes(), b"puvodni\n")

    def test_poradi_radku_sloupcu_a_nepouzivane_hodnoty(self) -> None:
        nazev = "ico_obce.csv"
        (self.puvodni / nazev).write_text(
            "ico;kod_obce;popis\n00000011;500001;A\n00000012;500002;B\n", encoding="utf-8"
        )
        (self.nove / nazev).write_text(
            "popis;kod_obce;ico\nJiný B;0500002;00000012\nJiný A;500001;00000011\n", encoding="utf-8"
        )
        report = porovnat_tabulky.porovnat_tabulky(self.puvodni, self.nove, (nazev,))
        self.assertEqual(report["nezmenene"], [nazev])
        self.assertEqual(report["zmenene"], [])

    def test_zmena_rodice_nazvu_a_zapisu_ico_se_neztrati(self) -> None:
        for nazev, hlavicka, pred, po in (
            ("UI_KATASTRALNI_UZEMI.csv", "KOD,NAZEV,OBEC_KOD", "600016,Katastr,500001", "600016,Katastr,500002"),
            ("VAZ0043_0101_CS.csv", "chodnota1,text1,chodnota2", "500001,Obec A,40924", "500001,Obec B,40924"),
            ("ico_obce.csv", "ico;kod_obce", "00000011;500001", "11;500001"),
        ):
            with self.subTest(soubor=nazev):
                (self.puvodni / nazev).write_text(f"{hlavicka}\n{pred}\n", encoding="utf-8")
                (self.nove / nazev).write_text(f"{hlavicka}\n{po}\n", encoding="utf-8")
                report = porovnat_tabulky.porovnat_tabulky(self.puvodni, self.nove, (nazev,))
                self.assertEqual(report["zmenene"], [nazev])

    def test_csu_uklada_vsech_pet_csv_mimo_puvodni(self) -> None:
        modul = self.nacist_downloader("stahni_csu.py")

        def get(url: str, params: dict, **kwargs: object) -> MagicMock:
            if params["typdat"] == "1":
                hlavicka = modul.HLAVICKA_VAZBY
            elif params["kodcis"] == "100":
                hlavicka = modul.HLAVICKA_KRAJU
            else:
                hlavicka = modul.HLAVICKA_OKRESU
            text = ",".join(hlavicka) + "\n" + ",".join(["hodnota"] * len(hlavicka)) + "\n"
            return self.odpoved(text.encode("utf-8"))

        with patch("requests.get", side_effect=get), redirect_stdout(io.StringIO()):
            modul.stahni_csu()
        self.assertCountEqual(
            [p.name for p in self.nove.iterdir()],
            ["CIS0100_CS.csv", "CIS0101_CS.csv", "VAZ0043_0101_CS.csv", "VAZ0044_0043_CS.csv", "VAZ0042_0043_CS.csv"],
        )

    def test_chyba_stazeni_zachova_i_predchozi_novy_soubor(self) -> None:
        modul = self.nacist_downloader("stahni_ico_obci.py")
        cil = self.nove / "ico_obce.csv"
        cil.write_bytes(b"predchozi_pokus\n")
        with patch("requests.get", return_value=self.odpoved(data={"data": [], "page": {"totalElements": 1}})):
            with self.assertRaises(ValueError):
                modul.stahni_ico_obci()
        self.assertEqual(cil.read_bytes(), b"predchozi_pokus\n")
        self.assertEqual([p.name for p in self.nove.iterdir()], ["ico_obce.csv"])
