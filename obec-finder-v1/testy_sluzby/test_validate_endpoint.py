"""HTTP kontrola vstupu bez databáze a bez startup importu."""

from pathlib import Path
import sys
import unittest
from unittest.mock import patch

from fastapi.testclient import TestClient

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import main


class ValidateEndpointTest(unittest.TestCase):
    def setUp(self) -> None:
        # TestClient bez kontextového manažeru nespouští startup aplikace.
        self.client = TestClient(main.app)
        self.addCleanup(self.client.close)
        blokace = patch.object(main, "pripojit_databazi",
                               side_effect=AssertionError("Validace nesmí používat databázi."))
        self.addCleanup(blokace.stop)
        pripojeni = blokace.start()
        self.addCleanup(pripojeni.assert_not_called)

    def overit(self, typ: str, hodnota: str) -> dict:
        odpoved = self.client.get("/validate", params={"type": typ, "value": hodnota})
        self.assertEqual(odpoved.status_code, 200, odpoved.text)
        return odpoved.json()

    def test_platny_a_tolerovany_zapis_ico(self) -> None:
        for hodnota, presny_format in (("00177041", True), ("177041", False)):
            with self.subTest(hodnota=hodnota):
                self.assertEqual(self.overit("ico", hodnota), {
                    "type": "ico", "input_value": hodnota, "format_valid": presny_format,
                    "accepted": True, "checksum_valid": True, "valid": True, "errors": [],
                })

    def test_rozlisuje_chybny_format_a_chybnou_kontrolni_cislici(self) -> None:
        for hodnota, presny_format, kontrolni_cislice, chyba in (
            ("001 77 041", False, None, "invalid_format"),
            ("00177042", True, False, "invalid_checksum"),
        ):
            with self.subTest(hodnota=hodnota):
                data = self.overit("ico", hodnota)
                self.assertIs(data["format_valid"], presny_format)
                self.assertIs(data["accepted"], presny_format)
                self.assertIs(data["checksum_valid"], kontrolni_cislice)
                self.assertFalse(data["valid"])
                self.assertEqual(data["errors"][0]["code"], chyba)

    def test_chybny_pozadavek_http_422(self) -> None:
        for params in ({"type": "lau2", "value": "554782"}, {"type": "psc"}, {"value": "11000"}):
            with self.subTest(params=params):
                odpoved = self.client.get("/validate", params=params)
                self.assertEqual(odpoved.status_code, 422, odpoved.text)
