"""Vyhledání aktuálního ZIP exportu PSČ na webu České pošty."""
import io
import zipfile
from html.parser import HTMLParser
from pathlib import PurePosixPath
from typing import List, Optional
from urllib.parse import urljoin, urlparse

import requests

from stahovani import Download, DownloadError, Table, get, run_cli

PAGE_URL = "https://www.ceskaposta.cz/ke-stazeni/zakaznicke-vystupy"
EXPORT_TITLE = "Seznam částí obcí a obcí s adresním PSČ"
PSC_TABLE = Table(
    "zv_cobce_psc-2.csv",
    ("kodcobce", "nazcobce", "psc", "kodobce", "nazobce", "kodokresu", "nazokresu",
     "kodkraj", "nazevkraj", "kodmomc", "nazmomc", "kodpobvod", "nazpobvod"),
    encoding="windows-1250", delimiter=";",
)


class ExportLinkParser(HTMLParser):
    """Hledá CSV odkaz za názvem sestavy, i když název obsahuje HTML tagy."""

    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.text = ""
        self.active = False
        self.href: Optional[str] = None
        self.link_text = ""
        self.links: List[str] = []

    def handle_starttag(self, tag: str, attrs: list) -> None:
        if tag == "a":
            self.href = dict(attrs).get("href")
            self.link_text = ""

    def handle_data(self, data: str) -> None:
        self.text += data
        if self.href is not None:
            self.link_text += data
        if EXPORT_TITLE in " ".join(self.text.split()):
            self.active = True

    def handle_endtag(self, tag: str) -> None:
        if tag == "a":
            if self.active and self.href and "CSV" in self.link_text.upper():
                self.links.append(self.href)
                # Další CSV odkazy již patří jiným sestavám.
                self.active = False
                self.text = ""
            self.href = None
        if tag in ("p", "div", "li", "br", "h2", "h3"):
            self.text += " "


def find_export_url(html: str, page_url: str = PAGE_URL) -> str:
    parser = ExportLinkParser()
    parser.feed(html)
    if len(parser.links) != 1:
        raise DownloadError("Česká pošta: nenalezen jednoznačný CSV odkaz pro adresní PSČ")
    url = urljoin(page_url, parser.links[0])
    parsed = urlparse(url)
    if parsed.scheme != "https" or parsed.hostname not in ("www.ceskaposta.cz", "ceskaposta.cz"):
        raise DownloadError("Česká pošta: neočekávaná adresa exportu")
    return url


def extract_csv(content: bytes) -> bytes:
    try:
        with zipfile.ZipFile(io.BytesIO(content)) as archive:
            candidates = [item for item in archive.infolist()
                          if not item.is_dir() and PurePosixPath(item.filename).suffix.lower() == ".csv"]
            if len(candidates) != 1:
                raise DownloadError("Česká pošta: ZIP musí obsahovat právě jeden CSV soubor")
            if candidates[0].file_size > 50 * 1024 * 1024:
                raise DownloadError("Česká pošta: CSV překračuje limit 50 MiB")
            return archive.read(candidates[0])
    except (zipfile.BadZipFile, RuntimeError, NotImplementedError, EOFError) as exc:
        raise DownloadError(f"Česká pošta: neplatný ZIP: {exc}") from exc


def download(session: requests.Session) -> List[Download]:
    with get(session, PAGE_URL) as response:
        # HTML stránky České pošty je UTF-8, nikoli implicitní ISO-8859-1 requests.
        url = find_export_url(response.content.decode("utf-8-sig"), response.url)
    with get(session, url) as response:
        content = extract_csv(response.content)
    return [Download("Česká pošta", PSC_TABLE, content)]


if __name__ == "__main__":
    raise SystemExit(run_cli(download, "Stažení adresních PSČ České pošty"))
