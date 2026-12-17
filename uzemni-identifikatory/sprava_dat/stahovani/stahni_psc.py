"""Odvození vazeb PSČ z celostátního exportu adresních míst RÚIAN."""
from collections import Counter
import csv
import hashlib
import io
import json
from pathlib import Path
import re
import sys
import tempfile
from typing import Optional, Tuple
from urllib.parse import urljoin
from xml.etree import ElementTree
from zipfile import ZipFile
from zlib import error as ChybaDekomprese

import requests

from sprava_dat.porovnat_tabulky import SLOZKA_PUVODNI, nacist_pouzivane_hodnoty, vazby_psc

URL_ATOM = "https://atom.cuzk.gov.cz/RUIAN-CSV-ADR-ST/RUIAN-CSV-ADR-ST.xml"
ATOM = "{http://www.w3.org/2005/Atom}"
CILOVY_SOUBOR = Path(__file__).resolve().parents[2] / "tabulky_nove" / "psc_ruian.csv"
HLAVICKA_PSC = ("psc", "kodobce", "kodmomc", "kodcobce")
SLOUPCE_RUIAN = ("PSČ", "Kód obce", "Kód MOMC", "Kód části obce")
KODOVANI = "windows-1250"
VZOR_ZIP = re.compile(r"/([0-9]{8})_OB_ADR_csv\.zip$")
FORMAT_PSC = re.compile(r"[0-9]{5}")
FORMAT_MOMC = re.compile(r"[0-9]{6}")
FORMAT_CASTI_OBCE = re.compile(r"[0-9]{1,6}")
MAXIMALNI_POKLES_PROCENT = 20


def odkazy_atom(url: str) -> list[str]:
    with requests.get(url, timeout=(15, 120)) as odpoved:
        odpoved.raise_for_status()
        try:
            feed = ElementTree.fromstring(odpoved.content)
        except ElementTree.ParseError as chyba:
            raise ValueError(f"ČÚZK nevrátil platný Atom feed: {url}") from chyba

        odkazy = feed.findall(f"{ATOM}entry/{ATOM}link[@rel='alternate']")
        return [
            urljoin(odpoved.url, odkaz.attrib["href"])
            for odkaz in odkazy
            if odkaz.get("href")
        ]


def najit_archiv() -> Tuple[str, str]:
    archivy = []
    for odkaz in odkazy_atom(URL_ATOM):
        for url in odkazy_atom(odkaz):
            shoda = VZOR_ZIP.search(url)
            if shoda:
                archivy.append((shoda.group(1), url))
    if not archivy:
        raise ValueError("Atom feed ČÚZK neobsahuje odkaz na celostátní ZIP adresních míst.")
    return max(archivy)


def nacist_adresy(archiv: ZipFile, datum: str, ocekavane_obce: set[str]) -> set[Tuple[str, ...]]:
    vzor_clenu = re.compile(rf"(?:CSV/)?{datum}_OB_([0-9]{{6}})_ADR\.csv")
    obce = set()
    radky = set()
    for clen in archiv.infolist():
        if not clen.filename.lower().endswith(".csv"):
            continue
        shoda = vzor_clenu.fullmatch(clen.filename)
        if not shoda or shoda.group(1) in obce:
            raise ValueError(f"Neočekávaný nebo duplicitní soubor v archivu RÚIAN: {clen.filename}")
        kod_obce = shoda.group(1)
        obce.add(kod_obce)
        with archiv.open(clen) as data, io.TextIOWrapper(data, encoding=KODOVANI, newline="") as soubor:
            reader = csv.reader(soubor, delimiter=";", strict=True)
            hlavicka = next(reader, [])
            if any(hlavicka.count(sloupec) != 1 for sloupec in SLOUPCE_RUIAN):
                raise ValueError(f"Neočekávaná hlavička RÚIAN: {clen.filename}")
            i_psc, i_obec, i_momc, i_cast = [hlavicka.index(sloupec) for sloupec in SLOUPCE_RUIAN]
            for radek in reader:
                if len(radek) != len(hlavicka):
                    raise ValueError(f"{clen.filename}:{reader.line_num}: neplatný počet sloupců.")
                psc = radek[i_psc].replace(" ", "").strip().lstrip("0")
                obec = radek[i_obec].strip().lstrip("0")
                momc = radek[i_momc].strip().lstrip("0")
                cast_obce = radek[i_cast].strip().lstrip("0")
                if obec != kod_obce:
                    raise ValueError(f"{clen.filename}:{reader.line_num}: kód obce neodpovídá názvu souboru.")
                if (not FORMAT_PSC.fullmatch(psc)
                        or (momc and not FORMAT_MOMC.fullmatch(momc))
                        or (cast_obce and not FORMAT_CASTI_OBCE.fullmatch(cast_obce))):
                    raise ValueError(f"{clen.filename}:{reader.line_num}: neplatné PSČ nebo územní kód.")
                radky.add((psc, obec, momc, cast_obce))
    chybejici = ocekavane_obce - obce
    if chybejici:
        ukazka = ", ".join(sorted(chybejici)[:5])
        raise ValueError(f"Neúplný archiv RÚIAN: chybí CSV pro {len(chybejici)} obcí ({ukazka}).")
    if not radky:
        raise ValueError("Archiv RÚIAN neobsahuje žádné platné adresy.")
    return radky


def overit_pokles(radky: set[Tuple[str, ...]], puvodni: Path) -> None:
    stare = Counter(typ for typ, _, _ in vazby_psc(nacist_pouzivane_hodnoty(puvodni)))
    nove = Counter(typ for typ, _, _ in vazby_psc(radky))
    for sloupec in HLAVICKA_PSC[1:]:
        minimalni_pocet = stare[sloupec] * (100 - MAXIMALNI_POKLES_PROCENT) / 100
        if nove[sloupec] < minimalni_pocet:
            raise ValueError(
                f"Podezřelý pokles počtu vazeb PSČ pro {sloupec}: {stare[sloupec]} → {nove[sloupec]}."
            )


def otisk(soubor: Path) -> str:
    return hashlib.sha256(soubor.read_bytes()).hexdigest()


def ulozeny_pocet(verze: Path, url: str) -> Optional[int]:
    try:
        udaje = json.loads(verze.read_text(encoding="utf-8"))
        if udaje["url"] == url and udaje["sha256"] == otisk(CILOVY_SOUBOR):
            return int(udaje["pocet"])
    except (OSError, ValueError, KeyError, TypeError):
        pass
    return None


def stahni_psc() -> int:
    """Uloží odvozené vazby jedné verze RÚIAN a vrátí počet výstupních řádků."""
    datum, url = najit_archiv()
    verze = CILOVY_SOUBOR.with_suffix(".csv.verze")
    pocet = ulozeny_pocet(verze, url)
    if pocet is not None:
        print(f"PSČ RÚIAN: verze {datum} už je zpracovaná.")
        return pocet

    obce = {kod for kod, _, _ in nacist_pouzivane_hodnoty(SLOZKA_PUVODNI / "VAZ0043_0101_CS.csv")}
    with tempfile.TemporaryDirectory(dir=CILOVY_SOUBOR.parent) as adresar:
        docasne = Path(adresar)
        zip_cesta = docasne / "export.zip"
        with requests.get(url, timeout=(15, 120), stream=True) as odpoved:
            odpoved.raise_for_status()
            with zip_cesta.open("wb") as soubor:
                for blok in odpoved.iter_content(chunk_size=1024 * 1024):
                    soubor.write(blok)
        try:
            with ZipFile(zip_cesta) as archiv:
                radky = nacist_adresy(archiv, datum, obce)
        except (ChybaDekomprese, EOFError) as chyba:
            raise ValueError("Archiv RÚIAN je poškozený.") from chyba
        overit_pokles(radky, SLOZKA_PUVODNI / CILOVY_SOUBOR.name)

        csv_cesta = docasne / CILOVY_SOUBOR.name
        with csv_cesta.open("w", encoding=KODOVANI, newline="") as soubor:
            writer = csv.writer(soubor, delimiter=";")
            writer.writerow(HLAVICKA_PSC)
            writer.writerows(sorted(radky))

        verze_cesta = docasne / verze.name
        verze_cesta.write_text(json.dumps({
            "url": url, "sha256": otisk(csv_cesta), "pocet": len(radky),
        }), encoding="utf-8")
        # Otisk zaručí nové stažení i po přerušení mezi oběma výměnami souborů.
        verze_cesta.replace(verze)
        csv_cesta.replace(CILOVY_SOUBOR)
    print(f"PSČ RÚIAN: zpracována verze {datum}.")
    return len(radky)


if __name__ == "__main__":
    try:
        pocet = stahni_psc()
    except Exception as chyba:
        print(f"Stažení PSČ selhalo: {chyba}", file=sys.stderr)
        raise SystemExit(1)
    print(f"K dispozici {pocet} záznamů v {CILOVY_SOUBOR}.")
