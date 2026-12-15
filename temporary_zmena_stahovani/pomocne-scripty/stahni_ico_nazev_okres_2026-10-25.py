"""Stažení IČO, názvů a okresů obcí z MONITORu Státní pokladny."""
import csv
import os
import tempfile
from typing import Optional

import requests

URL_OBDOBI = "https://monitor.statnipokladna.gov.cz/api/obdobi"
URL_EXPORTU = "https://monitor.statnipokladna.gov.cz/api/kraj/obce"
CILOVY_SOUBOR = "/Users/jakubsindler/bakalarka/obec-finder-v1/tabulky_temp/uzemni-samosprava_obce_30-11-2025.csv"


def stahni_ico() -> int:
    """Vybere aktuální období, ověří data obcí a uloží třísloupcové CSV."""
    with requests.get(URL_OBDOBI, timeout=(15, 120)) as odpoved:
        odpoved.raise_for_status()
        obdobi = odpoved.json()

    # Stejný výběr období jako na stránce seznamu obcí (FIN_M).
    dostupna_obdobi = [p for p in obdobi if p["active"] and p["finM"]]
    if not dostupna_obdobi:
        raise ValueError("MONITOR nevrátil žádné dostupné období pro seznam obcí.")
    posledni_obdobi = max(dostupna_obdobi, key=lambda p: p["loadID"])

    with requests.get(
        URL_EXPORTU, params={"obdobi": posledni_obdobi["loadID"]}, timeout=(15, 120),
    ) as odpoved:
        odpoved.raise_for_status()
        obce = odpoved.json()

    if not isinstance(obce, list) or not obce:
        raise ValueError("MONITOR nevrátil seznam obcí s daty.")

    radky = []
    for obec in obce:
        ico = obec["ic"]
        nazev = obec["name"]
        okres = obec["county"]
        if len(ico) != 8 or not ico.isdigit():
            raise ValueError(f"MONITOR vrátil neplatné IČO: {ico}")
        if not nazev.strip() or not okres.strip():
            raise ValueError(f"U obce s IČO {ico} chybí název nebo okres.")
        radky.append([ico, nazev, okres])

    # CSV zapisujeme až po kontrole všech záznamů.
    docasna_cesta: Optional[str] = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w", encoding="utf-8-sig", newline="",
            dir=os.path.dirname(CILOVY_SOUBOR) or ".", delete=False,
        ) as soubor:
            docasna_cesta = soubor.name
            writer = csv.writer(soubor, delimiter=";")
            writer.writerow(["IČO", "Název", "Okres"])
            writer.writerows(radky)
        os.replace(docasna_cesta, CILOVY_SOUBOR)
        docasna_cesta = None
    finally:
        if docasna_cesta is not None:
            os.remove(docasna_cesta)

    print(f"Období dat MONITORu: {posledni_obdobi['label']}.")
    return len(radky)


if __name__ == "__main__":
    try:
        pocet = stahni_ico()
    except Exception as chyba:
        print(f"Stažení IČO obcí selhalo: {chyba}")
        raise SystemExit(1)
    print(f"Uloženo {pocet} záznamů do {CILOVY_SOUBOR}.")
