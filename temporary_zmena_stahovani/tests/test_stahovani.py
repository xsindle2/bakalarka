"""Spuštění: python -m unittest discover -s obec-finder-v1/tests -v"""
import csv
import io
import sys
import tempfile
import unittest
import zipfile
from datetime import datetime, timedelta, timezone
from email.utils import format_datetime
from pathlib import Path
from unittest.mock import Mock, patch

import requests

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "pomocne-scripty"))
import aktualizuj_tabulky
import stahni_csu
import stahni_psc
import stahni_wikidata
from stahovani import Download, DownloadError, Table, get, retry_delay, run, save_downloads, validate_csv


class CsvTests(unittest.TestCase):
    def setUp(self) -> None:
        self.table = Table("obce.csv", ("kod", "nazev"))
        self.content = 'kod,nazev\r\n000019,Žďár\r\n'.encode("utf-8")

    def test_valid_and_preserves_values(self) -> None:
        self.assertEqual(validate_csv(self.table, self.content), 1)
        with tempfile.TemporaryDirectory() as directory:
            save_downloads([Download("test", self.table, self.content)], Path(directory))
            content = (Path(directory) / self.table.filename).read_bytes()
            self.assertEqual(content, self.content)
            self.assertEqual(list(csv.reader(io.StringIO(content.decode())))[1], ["000019", "Žďár"])

    def test_invalid_inputs(self) -> None:
        for content in (b"", b"kod,nazev\n", b"other,nazev\n1,x\n",
                        b"kod,nazev\n1\n", b"kod,nazev\n1,x,extra\n",
                        b"<html>error</html>", b'kod,nazev\n1,"unterminated',
                        b"kod,nazev\n,\n", b"kod,nazev\n1,\xff\n"):
            with self.subTest(content=content), self.assertRaises(DownloadError):
                validate_csv(self.table, content)

    def test_group_failure_preserves_every_original(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory)
            (output / "obce.csv").write_bytes(b"original")
            (output / "second.csv").write_bytes(b"second original")
            downloads = [Download("test", self.table, self.content),
                         Download("test", Table("second.csv", ("kod",)), b"bad\n1\n")]
            with self.assertRaises(DownloadError):
                save_downloads(downloads, output)
            self.assertEqual((output / "obce.csv").read_bytes(), b"original")
            self.assertEqual((output / "second.csv").read_bytes(), b"second original")
            self.assertEqual(len(list(output.iterdir())), 2)

    def test_download_failure_preserves_original(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            target = Path(directory) / "obce.csv"
            target.write_bytes(b"original")
            loader = Mock(side_effect=DownloadError("timeout"))
            with self.assertLogs(level="ERROR"):
                self.assertEqual(run(loader, Path(directory)), 1)
            self.assertEqual(target.read_bytes(), b"original")

    def test_staging_failure_preserves_original(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            target = Path(directory) / "obce.csv"
            target.write_bytes(b"original")
            with patch.object(Path, "write_bytes", side_effect=OSError("disk full")):
                with self.assertRaises(OSError):
                    save_downloads([Download("test", self.table, self.content)], Path(directory))
            self.assertEqual(target.read_bytes(), b"original")
            self.assertEqual(list(Path(directory).iterdir()), [target])


class HttpTests(unittest.TestCase):
    @staticmethod
    def response(status: int, retry_after: str = "") -> requests.Response:
        response = requests.Response()
        response.status_code = status
        response._content = b"data"
        response._content_consumed = True
        response.headers["Retry-After"] = retry_after
        response.url = "https://example.org"
        return response

    @patch("stahovani.time.sleep")
    def test_retry_transient_status_and_timeout(self, sleep: Mock) -> None:
        session = Mock()
        success = self.response(200)
        session.get.side_effect = [requests.Timeout("slow"), self.response(503, "7"), success]
        self.assertIs(get(session, "https://example.org"), success)
        self.assertEqual(session.get.call_count, 3)
        self.assertEqual([call.args[0] for call in sleep.call_args_list], [1.0, 7.0])
        self.assertEqual(session.get.call_args.kwargs["timeout"], (15, 120))

    @patch("stahovani.time.sleep")
    def test_429_and_retry_after_date(self, sleep: Mock) -> None:
        session = Mock()
        session.get.side_effect = [self.response(429, "0"), self.response(200)]
        get(session, "https://example.org")
        sleep.assert_called_once_with(0)
        future = format_datetime(datetime.now(timezone.utc) + timedelta(seconds=60))
        self.assertGreater(retry_delay(future, 0), 55)
        self.assertEqual(retry_delay("invalid", 1), 2)

    @patch("stahovani.time.sleep")
    def test_at_most_three_attempts(self, sleep: Mock) -> None:
        for failure in (requests.ConnectionError("offline"), requests.Timeout("slow"), self.response(500)):
            with self.subTest(failure=failure):
                session = Mock()
                session.get.side_effect = [failure, failure, failure]
                with self.assertRaises(DownloadError):
                    get(session, "https://example.org")
                self.assertEqual(session.get.call_count, 3)

    @patch("stahovani.time.sleep")
    def test_404_is_not_retried(self, sleep: Mock) -> None:
        session = Mock()
        session.get.return_value = self.response(404)
        with self.assertRaises(DownloadError):
            get(session, "https://example.org")
        session.get.assert_called_once()
        sleep.assert_not_called()


class SourceTests(unittest.TestCase):
    def test_find_postal_link_by_title(self) -> None:
        html = ('<p>Jiná sestava</p><a href="/wrong.zip">CSV soubor</a>'
                '<p>Seznam <strong>částí obcí</strong> a obcí s adresním PSČ</p>'
                '<a href="/export.zip?download=true&amp;x=1">CSV soubor</a>'
                '<p>Další sestava</p><a href="/other.zip">CSV soubor</a>')
        self.assertEqual(stahni_psc.find_export_url(html),
                         "https://www.ceskaposta.cz/export.zip?download=true&x=1")

    def test_postal_missing_or_invalid_link(self) -> None:
        for html in ("<html>Request rejected</html>",
                     f'<p>{stahni_psc.EXPORT_TITLE}</p><a href="https://example.org/a.zip">CSV</a>'):
            with self.assertRaises(DownloadError):
                stahni_psc.find_export_url(html)

    def test_zip_and_cp1250(self) -> None:
        table = stahni_psc.PSC_TABLE
        output = io.StringIO(newline="")
        writer = csv.writer(output, delimiter=";")
        writer.writerow(table.header)
        writer.writerow(["000019", "Žďár", "12345", *[""] * (len(table.header) - 3)])
        content = output.getvalue().encode("windows-1250")
        archive = io.BytesIO()
        with zipfile.ZipFile(archive, "w") as zip_file:
            zip_file.writestr("nested/export.csv", content)
        extracted = stahni_psc.extract_csv(archive.getvalue())
        self.assertEqual(extracted, content)
        self.assertEqual(validate_csv(table, extracted), 1)

    def test_invalid_or_ambiguous_zip(self) -> None:
        for names in ([], ["one.csv", "two.csv"]):
            archive = io.BytesIO()
            with zipfile.ZipFile(archive, "w") as zip_file:
                for name in names:
                    zip_file.writestr(name, b"data")
            with self.assertRaises(DownloadError):
                stahni_psc.extract_csv(archive.getvalue())
        with self.assertRaises(DownloadError):
            stahni_psc.extract_csv(b"not a zip")

    def test_wikidata_optional_geonames_and_string_codes(self) -> None:
        row = {"item": {"value": "http://www.wikidata.org/entity/Q123"},
               "lau2": {"value": "000019"}}
        content = stahni_wikidata.to_csv({"results": {"bindings": [row, row]}})
        self.assertEqual(validate_csv(stahni_wikidata.TABLE, content), 1)
        self.assertEqual(list(csv.reader(io.StringIO(content.decode())))[1], ["Q123", "000019", ""])

    def test_wikidata_malformed_or_empty(self) -> None:
        for data in ({}, {"results": {"bindings": None}}, {"results": {"bindings": [{}]}}):
            with self.assertRaises(DownloadError):
                stahni_wikidata.to_csv(data)
        empty = stahni_wikidata.to_csv({"results": {"bindings": []}})
        with self.assertRaises(DownloadError):
            validate_csv(stahni_wikidata.TABLE, empty)

    def test_existing_tables_match_declared_import_contracts(self) -> None:
        tables = [export[0] for export in stahni_csu.EXPORTS]
        tables += [stahni_psc.PSC_TABLE, stahni_wikidata.TABLE]
        directory = Path(__file__).resolve().parents[1] / "tabulky"
        for table in tables:
            with self.subTest(table=table.filename):
                self.assertGreater(validate_csv(table, (directory / table.filename).read_bytes()), 0)

    def test_selection_does_not_call_other_sources(self) -> None:
        loaders = {key: Mock(return_value=[]) for key in aktualizuj_tabulky.LOADERS}
        with patch.dict(aktualizuj_tabulky.LOADERS, loaders):
            aktualizuj_tabulky.download(Mock(), "psc")
        loaders["psc"].assert_called_once()
        loaders["csu"].assert_not_called()
        loaders["wikidata"].assert_not_called()


if __name__ == "__main__":
    unittest.main()
