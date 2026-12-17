"""Stažení a zpracování PSČ z měsíčního exportu RÚIAN."""
from contextlib import ExitStack
from io import BytesIO
from pathlib import Path
import tempfile
import unittest
from unittest.mock import MagicMock, patch
from zipfile import BadZipFile, ZipFile

import requests

from sprava_dat.porovnat_tabulky import porovnat_tabulky
from sprava_dat.stahovani import stahni_psc


DATUM = "20261130"
URL_ZIP = f"https://vdp.cuzk.gov.cz/vymenny_format/csv/{DATUM}_OB_ADR_csv.zip"
URL_FEEDU = "https://atom.cuzk.gov.cz/adr.xml"
HLAVICKA = "Kód části obce;Kód obce;Kód MOMC;PSČ;Název obce\n"


def atom(odkaz: str) -> bytes:
    return (
        '<feed xmlns="http://www.w3.org/2005/Atom"><entry>'
        f'<link rel="alternate" href="{odkaz}"/></entry></feed>'
    ).encode()


def zip_csv(soubory: dict[str, str]) -> bytes:
    obsah = BytesIO()
    with ZipFile(obsah, "w") as archiv:
        for kod, csv_data in soubory.items():
            archiv.writestr(f"CSV/{DATUM}_OB_{kod}_ADR.csv", csv_data.encode("windows-1250"))
    return obsah.getvalue()


class StahniPscTest(unittest.TestCase):
    def setUp(self) -> None:
        stack = ExitStack()
        self.addCleanup(stack.close)
        koren = Path(stack.enter_context(tempfile.TemporaryDirectory()))
        self.puvodni = koren / "tabulky"
        self.puvodni.mkdir()
        self.nove = koren / "tabulky_nove"
        self.nove.mkdir()
        self.cil = self.nove / "psc_ruian.csv"
        self.stare = self.puvodni / self.cil.name
        self.stare.write_bytes(b"psc;kodobce;kodmomc;kodcobce\n11000;500011;;19\n")
        (self.puvodni / "VAZ0043_0101_CS.csv").write_text(
            "chodnota1,text1,chodnota2\n500011,Obec,40001\n500020,Jiná obec,40001\n",
            encoding="utf-8",
        )
        stack.enter_context(patch.multiple(stahni_psc, SLOZKA_PUVODNI=self.puvodni, CILOVY_SOUBOR=self.cil))
        self.get = stack.enter_context(patch.object(stahni_psc.requests, "get", side_effect=self.odpoved))
        self.zip = zip_csv({
            "500020": HLAVICKA + "42;500020;500054;12000;Jiná obec\n",
            "500011": HLAVICKA + "000019;500011;; 110 00 ;Žďár\n19;500011;;11000;Žďár\n",
        })

    def odpoved(self, url: str, **kwargs: object) -> MagicMock:
        odpoved = MagicMock(url=url)
        odpoved.__enter__.return_value = odpoved
        if url == stahni_psc.URL_ATOM:
            odpoved.content = atom(URL_FEEDU)
        elif url == URL_FEEDU:
            odpoved.content = atom(URL_ZIP)
        elif url == URL_ZIP:
            self.assertTrue(kwargs["stream"])
            if isinstance(self.zip, Exception):
                odpoved.iter_content.side_effect = self.zip
            else:
                odpoved.iter_content.return_value = [self.zip[:100], self.zip[100:]]
        else:
            self.fail(f"Neočekávaný odkaz {url}")
        return odpoved

    def test_cte_vice_csv_deduplikuje_a_zachova_prazdny_momc(self) -> None:
        self.assertEqual(stahni_psc.stahni_psc(), 2)
        self.assertEqual(self.cil.read_bytes(),
                         b"psc;kodobce;kodmomc;kodcobce\r\n11000;500011;;19\r\n12000;500020;500054;42\r\n")

    def test_platny_kandidat_stejne_verze_se_znovu_nestahuje(self) -> None:
        self.assertEqual(stahni_psc.stahni_psc(), 2)
        self.get.reset_mock()
        self.assertEqual(stahni_psc.stahni_psc(), 2)
        self.assertEqual([volani.args[0] for volani in self.get.call_args_list], [stahni_psc.URL_ATOM, URL_FEEDU])
        # Pokud místní kandidát nesouhlasí s uloženou verzí, musí se opravit.
        self.cil.write_bytes(b"poskozeny kandidat")
        self.get.reset_mock()
        self.assertEqual(stahni_psc.stahni_psc(), 2)
        self.assertEqual(self.get.call_args.args[0], URL_ZIP)

    def test_chyby_nenahradi_kandidata_ani_prijata_data(self) -> None:
        self.cil.write_bytes(b"predchozi kandidat")
        zaloha = self.stare.read_bytes()
        for data, chyba, zprava in (
            (requests.ConnectionError("spojení"), requests.ConnectionError, "spojení"),
            (b"neplatny archiv", BadZipFile, "zip file"),
            (zip_csv({"500011": HLAVICKA + "19;500011;;11000;Obec\n"}), ValueError, "chybí CSV"),
            (zip_csv({"500011": "PSČ\n", "500020": HLAVICKA}), ValueError, "hlavička"),
            (zip_csv({"500011": HLAVICKA + "19;500011;XX;11000;Obec\n", "500020": HLAVICKA}),
             ValueError, "neplatné PSČ nebo územní kód"),
            (zip_csv({"500011": HLAVICKA + "19;500020;;11000;Obec\n", "500020": HLAVICKA}),
             ValueError, "kód obce neodpovídá názvu souboru"),
        ):
            with self.subTest(zprava=zprava):
                self.zip = data
                with self.assertRaisesRegex(chyba, zprava):
                    stahni_psc.stahni_psc()
                self.assertEqual(self.cil.read_bytes(), b"predchozi kandidat")
                self.assertEqual(self.stare.read_bytes(), zaloha)
                self.assertFalse(self.cil.with_suffix(".csv.verze").exists())

    def test_podezrely_pokles_se_neulozi(self) -> None:
        self.stare.write_bytes(
            b"psc;kodobce;kodmomc;kodcobce\n11000;500011;500054;19\n12000;500020;500054;42\n",
        )
        with self.assertRaisesRegex(ValueError, "pokles.*kodmomc"):
            stahni_psc.stahni_psc()
        self.assertFalse(self.cil.exists())

    def test_porovnani_detekuje_zmenu_vazby_a_ignoruje_jine_kombinace_radku(self) -> None:
        self.stare.write_bytes(
            b"psc;kodobce;kodmomc;kodcobce\n11000;500011;500054;19\n11000;500011;;42\n",
        )
        self.cil.write_bytes(
            b"psc;kodobce;kodmomc;kodcobce\n11000;500011;500054;42\n11000;500011;;19\n11000;500011;;19\n",
        )
        soubory = (self.cil.name,)
        self.assertEqual(porovnat_tabulky(self.puvodni, self.nove, soubory)["nezmenene"], list(soubory))
        self.cil.write_bytes(self.cil.read_bytes().replace(b"500054", b"500089"))
        self.assertEqual(porovnat_tabulky(self.puvodni, self.nove, soubory)["zmenene"], list(soubory))
