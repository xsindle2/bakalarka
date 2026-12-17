"""Číselník KÚ: platnost, validace a atomický zápis bez síťového přístupu."""

from contextlib import nullcontext, redirect_stdout
import csv
from datetime import datetime
import io
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import ANY, Mock, patch
from zipfile import BadZipFile, ZipFile

import requests

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from sprava_dat.stahovani import stahni_katastralni_uzemi as ku


class StahniKatastralniUzemiTest(unittest.TestCase):
    def setUp(self) -> None:
        adresar = tempfile.TemporaryDirectory()
        self.addCleanup(adresar.cleanup)
        self.slozka = Path(adresar.name)
        self.soubor = self.slozka / "UI_KATASTRALNI_UZEMI.csv"
        self.soubor.write_bytes(b"Predchozi prijata data")
        nastaveni = patch.object(ku, "CILOVY_SOUBOR", self.soubor)
        nastaveni.start()
        self.addCleanup(nastaveni.stop)
        cas = patch.object(ku, "datetime", wraps=datetime)
        hodiny = cas.start()
        self.addCleanup(cas.stop)
        hodiny.now.return_value = datetime(2026, 11, 7, 12)
        self.row = dict(KOD="000019", NAZEV="Žďár nad řekou", OBEC_KOD="500001",
                        PLATI_OD="01.07.2011 00:00:00", PLATI_DO="", DATUM_VZNIKU="")

    def archiv(self, radky: list) -> bytes:
        obsah = io.StringIO(newline="")
        writer = csv.DictWriter(obsah, fieldnames=list(self.row), delimiter=";")
        writer.writeheader()
        writer.writerows(radky)
        return self.zip(obsah.getvalue())

    def zip(self, csv_text: str) -> bytes:
        data = io.BytesIO()
        with ZipFile(data, "w") as archiv:
            archiv.writestr(ku.SOUBOR_V_ZIP, csv_text.encode("windows-1250"))
        return data.getvalue()

    def stahnout(self, obsah: bytes) -> int:
        response = Mock(content=obsah)
        with patch.object(ku.requests, "get", return_value=nullcontext(response)) as get:
            with redirect_stdout(io.StringIO()):
                pocet = ku.stahni_katastralni_uzemi()
        get.assert_called_once_with(ku.URL_CISELNIKU, timeout=ANY)
        response.raise_for_status.assert_called_once_with()
        return pocet

    def overit_zachovani(self) -> None:
        self.assertEqual(self.soubor.read_bytes(), b"Predchozi prijata data")
        self.assertEqual(list(self.slozka.iterdir()), [self.soubor])

    def test_platnost_cestina_a_nuly(self) -> None:
        radky = [self.row,
                 dict(self.row, KOD="600041", PLATI_DO="08.11.2026 00:00:00"),
                 dict(self.row, KOD="600042", PLATI_OD="07.11.2026 12:00:00"),
                 dict(self.row, KOD="600043", PLATI_DO="07.11.2026 12:00:00"),
                 dict(self.row, KOD="600044", PLATI_OD="08.11.2026 00:00:00")]
        self.assertEqual(self.stahnout(self.archiv(radky)), 3)
        with self.soubor.open(encoding="utf-8", newline="") as f:
            reader = csv.DictReader(f)
            self.assertEqual(reader.fieldnames, ku.HLAVICKA_KU)
            rows = list(reader)
        self.assertEqual([r["KOD"] for r in rows], ["000019", "600041", "600042"])
        self.assertEqual(rows[0]["NAZEV"], "Žďár nad řekou")

    def test_poskozeny_nebo_jiny_zip(self) -> None:
        data = io.BytesIO()
        with ZipFile(data, "w") as archiv:
            archiv.writestr("jiny.csv", "KOD")
        for obsah, chyba in ((b"<html>Chyba</html>", BadZipFile), (data.getvalue(), KeyError)):
            with self.subTest(chyba=chyba):
                with self.assertRaises(chyba):
                    self.stahnout(obsah)
                self.overit_zachovani()

    def test_http_chyba_a_timeout(self) -> None:
        with patch.object(ku.requests, "get", side_effect=requests.Timeout("timeout")):
            with self.assertRaises(requests.Timeout):
                ku.stahni_katastralni_uzemi()
        response = Mock()
        response.raise_for_status.side_effect = requests.HTTPError("503")
        with patch.object(ku.requests, "get", return_value=nullcontext(response)):
            with self.assertRaises(requests.HTTPError):
                ku.stahni_katastralni_uzemi()
        self.overit_zachovani()
