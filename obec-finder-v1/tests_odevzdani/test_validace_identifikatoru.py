"""Pravidla zápisu, normalizace a kontrolní číslice bez databáze."""

from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from validace_identifikatoru import overit_identifikator, pripravit_presne_kandidaty


class ValidaceIdentifikatoruTest(unittest.TestCase):
    def test_validace_a_presni_kandidati_pouzivaji_stejna_pravidla(self) -> None:
        for typ, vstup, ocekavane in (
            ("ico", " 00177041\t", [("ICO", "00177041", True)]),
            ("ico", "177041", [("ICO", "00177041", False)]),
            ("psc", " 110 00\n", [("PSC", "11000", True)]),
            ("nuts3", " cz010 ", [("NUTS3", "CZ010", True)]),
            ("ruian_kraj", "0019", [("RUIAN_KRAJ", "19", False)]),
            ("ruian_okres", "003806", [("RUIAN_OKRES", "3806", False)]),
            ("csu_kraj", "003140", [("CSU_KRAJ", "3140", False)]),
            ("csu_okres", "0040908", [("CSU_OKRES", "40908", False)]),
            ("geonames", "03067696", [("GEONAMES", "3067696", False)]),
            ("momc", "0500054", [("MOMC", "500054", False)]),
            ("ico", "00300535", [("ICO", "00300535", True)]),
            ("ico", " 300535\t", [("ICO", "00300535", False)]),
            ("ico", "000300535", [("ICO", "00300535", False)]),
            ("ico", "003 00535", []),
            ("psc", "110 00", [("PSC", "11000", True)]),
            ("psc", "110\u00a000", [("PSC", "11000", True)]),
            ("psc", "110 00", [("PSC", "11000", True)]),
            ("psc", "11000", [("PSC", "11000", True)]),
            ("psc", "11 000", []),
            ("psc", "011000", []),
            ("kod_cobce", "000019", [("KOD_COBCE", "19", True)]),
            ("kod_cobce", "019", [("KOD_COBCE", "19", False)]),
            ("kod_cobce", "0019", [("KOD_COBCE", "19", False)]),
            ("kod_cobce", "19", [("KOD_COBCE", "19", True)]),
            ("kod_cobce", "1", [("KOD_COBCE", "1", True)]),
            ("kod_cobce", "123456", [("KOD_COBCE", "123456", True)]),
            ("kod_cobce", "0000019", [("KOD_COBCE", "19", False)]),
            ("kod_cobce", "1234567", []),
            ("kod_cobce", "000000", []),
            ("kod_cobce", "0000000", []),
            ("nuts3", "cZ010", [("NUTS3", "CZ010", True)]),
            ("lau1", "cz020a", [("LAU1", "CZ020A", True)]),
            ("qcode", "q123", [("QCODE", "Q123", True)]),
            ("qcode", "Q00123", []),
            ("lau", "0505927", [("KOD_OBCE", "505927", False)]),
            ("csu_obec", "505928", [("KOD_OBCE", "505928", True)]),
            ("lau", "0123456", []),
            ("csu_obec", "123456", []),
            ("ruian_obec", "0123456", []),
            ("zuj", "50592", []),
            ("zuj", "0123456", []),
            ("momc", "0123456", []),
            ("kod_ku", "0711560", [("KOD_KU", "711560", False)]),
            ("kod_ku", "0900016", [("KOD_KU", "900016", False)]),
            ("kod_ku", "0800016", []),
            ("kod_cobce", "00123456", [("KOD_COBCE", "123456", False)]),
            ("kod_cobce", "234567", []),
            ("kod_cobce", "0234567", []),
            ("mesta_obce", "00019", [("MESTA_OBCE", "19", False)]),
        ):
            with self.subTest(typ=typ, vstup=vstup):
                self.assertEqual(pripravit_presne_kandidaty(vstup, typ), ocekavane)
                validace = overit_identifikator(typ, vstup)
                self.assertEqual(validace.accepted, bool(ocekavane))
                self.assertEqual(validace.format_valid, bool(ocekavane and ocekavane[0][2]))

    def test_chybne_zapisy_se_neopravuji(self) -> None:
        for typ, hodnoty in (
            ("ico", ("", "0017704X", "100177041", "001-77-041", "001 77 041")),
            ("csu_obec", ("3806", "0123456")), ("ruian_obec", ("3806", "0 505 927")),
            ("csu_kraj", ("0140", "004140")), ("csu_okres", ("0908", "0030908")),
            ("lau", ("12345", "1234567", "１２３４５６", "554 782", "CZ0805505927")),
            ("kod_ku", ("", "60001", "6000167", "1600016", "６０００１６", "600\t016", "600 016", "60001A")),
            ("nuts3", ("010", "10", "CZ01", "CZ1010", "CZ0010", "cz00 10", "SK010", "CZ-010")),
            ("lau1", ("CZ020AA", "CZ201", "CZ0020A", "cz00 20a", "201", "0201", "020a", "CZ-0201")),
            ("ruian_kraj", ("0", "000", "-19", "1.9", "3806", "0003806")),
            ("ruian_okres", ("0", "000", "38060", "00038060", "38 06")),
            ("qcode", ("1085", "Q0", "Q000", "Q001085", "q00 1085", "https://www.wikidata.org/wiki/Q1085")),
            ("geonames", ("0", "306-7696")),
            ("momc", ("50005", "5000547")),
            ("kod_cobce", ("1000019", "000-019")),
            ("psc", ("111000", "110\t00", "110-00", "1100", "110  00")),
            ("mesta_obce", ("0", "000", "abc", "81-404")),
        ):
            for hodnota in hodnoty:
                with self.subTest(typ=typ, hodnota=hodnota):
                    vysledek = overit_identifikator(typ, hodnota)
                    self.assertFalse(vysledek.format_valid)
                    self.assertFalse(vysledek.valid)
                    self.assertFalse(vysledek.accepted)
                    self.assertEqual(vysledek.errors[0]["code"], "invalid_format")

    def test_ico_kontrolni_cislice_vcetne_zbytku_nula_a_jedna(self) -> None:
        # První dva příklady mají zbytek součtu 0 a 1; existence se zde netvrdí.
        for ico in ("00000141", "00000060", "00177041"):
            with self.subTest(ico=ico):
                vysledek = overit_identifikator("ico", ico)
                self.assertTrue(vysledek.checksum_valid)
                self.assertTrue(vysledek.valid)
        for hodnota, presny_format in (("00177042", True), ("177042", False)):
            with self.subTest(hodnota=hodnota):
                vysledek = overit_identifikator("ico", hodnota)
                self.assertIs(vysledek.format_valid, presny_format)
                self.assertTrue(vysledek.accepted)
                self.assertIs(vysledek.checksum_valid, False)
                self.assertFalse(vysledek.valid)
                self.assertEqual(vysledek.errors[0]["code"], "invalid_checksum")

    def test_kontrolni_cislice_uzemnich_kodu(self) -> None:
        for typ, platny, chybny in (
            ("csu_obec", "505927", "505928"), ("ruian_obec", "505927", "505928"),
            ("lau", "0505927", "0505928"), ("zuj", "500011", "500012"),
            ("momc", "500054", "500055"), ("kod_ku", "600041", "600042"),
            ("csu_kraj", "3140", "3141"), ("csu_okres", "40908", "40909"),
            ("kod_cobce", "19", "10"), ("kod_cobce", "000019", "000010"),
            ("kod_cobce", "0019", "0010"),
        ):
            with self.subTest(typ=typ, platny=platny):
                spravne = overit_identifikator(typ, platny)
                self.assertIs(spravne.checksum_valid, True)
                chybne = overit_identifikator(typ, chybny)
                self.assertEqual(chybne.format_valid, spravne.format_valid)
                self.assertTrue(chybne.accepted)
                self.assertIs(chybne.checksum_valid, False)
                self.assertFalse(chybne.valid)
                self.assertEqual(chybne.errors[0]["code"], "invalid_checksum")
