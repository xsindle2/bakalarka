# Nepoužívaná varianta: stahuje celý rozsáhlý CSV číselník MONITORu.
# Nahrazena ../stahni_ico.py, který stahuje pouze filtrované obce přes JSON.
"""Stažení vazeb IČO na kódy obcí z číselníku účetních jednotek MONITORu.

MONITOR byl zvolen kvůli vazbě IČO na kód ZÚJ zastupované obce.
V ARES pole sidlo.kodObce označuje obec sídla úřadu, která se může
od zastupované obce lišit. Ani název obce v kombinaci s okresem není
vždy unikátní.
"""

import csv
import io
import os
import tempfile
from datetime import datetime
from typing import Optional
from zoneinfo import ZoneInfo

import requests

URL_EXPORTU = "https://monitor.statnipokladna.gov.cz/data/csv/CIS_UCJED.CSV"
CILOVY_SOUBOR = "/Users/jakubsindler/bakalarka/obec-finder-v1/tabulky_temp/ico_obce.csv"


def stahni_ico() -> int:
    """Vybere platné obce typu 04 a uloží IČO, kód obce a název."""
    dnes = datetime.now(ZoneInfo("Europe/Prague")).strftime("%Y%m%d")
    radky = []
    pouzita_ico = set()
    pouzite_kody = set()

    with requests.get(URL_EXPORTU, timeout=(15, 120)) as odpoved:
        odpoved.raise_for_status()
        obsah = odpoved.content

    reader = csv.DictReader(
        io.StringIO(obsah.decode("utf-8-sig"), newline=""), delimiter=";", strict=True,
    )
    povinne_sloupce = [
        "DATEFROM Platí od", "DATETO Platí do",
        "/BIC/ZC_DUIF Druh účetní jednotky", "/BIC/ZC_ICO IČO",
        "/BIC/ZC_ZUJ Základní územní jednotka", "TXTXL Dlouhý text",
        "/BIC/ZC_EXPDAT Datum konce platnosti",
    ]
    if not set(povinne_sloupce).issubset(reader.fieldnames or []):
        raise ValueError("MONITOR vrátil neočekávanou hlavičku číselníku účetních jednotek.")

    for zaznam in reader:
        if None in zaznam or any(hodnota is None for hodnota in zaznam.values()):
            raise ValueError("Číselník účetních jednotek obsahuje neúplný řádek.")
        if zaznam["/BIC/ZC_DUIF Druh účetní jednotky"] != "04":
            continue  # Ostatní organizace např. školy nepoužíváme
        if not zaznam["DATEFROM Platí od"] <= dnes <= zaznam["DATETO Platí do"]:
            continue  # Historické a budoucí verze záznamu
        datum_zaniku = zaznam["/BIC/ZC_EXPDAT Datum konce platnosti"]
        if datum_zaniku not in ("", "00000000") and datum_zaniku <= dnes:
            continue

        ico = zaznam["/BIC/ZC_ICO IČO"]
        kod_obce = zaznam["/BIC/ZC_ZUJ Základní územní jednotka"]
        nazev = zaznam["TXTXL Dlouhý text"]
        if len(ico) != 8 or not ico.isdigit():
            raise ValueError(f"MONITOR vrátil neplatné IČO: {ico}")
        if len(kod_obce) != 6 or not kod_obce.isdigit() or kod_obce == "000000":
            raise ValueError(f"U IČO {ico} je neplatný kód obce: {kod_obce}")
        if not nazev.strip():
            raise ValueError(f"U IČO {ico} chybí platný název obce.")
        if ico in pouzita_ico or kod_obce in pouzite_kody:
            raise ValueError(f"Nejednoznačná vazba IČO {ico} na kód obce {kod_obce}.")

        radky.append([ico, kod_obce, nazev])
        pouzita_ico.add(ico)
        pouzite_kody.add(kod_obce)

    if not radky:
        raise ValueError("MONITOR nevrátil žádné platné obce.")

    docasna_cesta: Optional[str] = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w", encoding="utf-8", newline="",
            dir=os.path.dirname(CILOVY_SOUBOR) or ".", delete=False,
        ) as soubor:
            docasna_cesta = soubor.name
            writer = csv.writer(soubor, delimiter=";")
            writer.writerow(["ico", "kod_obce", "nazev"])
            writer.writerows(radky)
        os.replace(docasna_cesta, CILOVY_SOUBOR)
        docasna_cesta = None
    finally:
        if docasna_cesta is not None:
            os.remove(docasna_cesta)

    return len(radky)


if __name__ == "__main__":
    try:
        pocet = stahni_ico()
    except Exception as chyba:
        print(f"Stažení IČO obcí selhalo: {chyba}")
        raise SystemExit(1)
    print(f"Uloženo {pocet} záznamů do {CILOVY_SOUBOR}.")
