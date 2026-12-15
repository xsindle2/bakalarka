"""Aktualizace pouze názvů existujících obcí z místních CSV ČSÚ."""

import json
import os
from pathlib import Path
import sys
from typing import Any, Dict

import psycopg2

from porovnat_obce import porovnat_obce, SOUBOR_OBCI, SOUBOR_OKRESU


def aktualizovat_nazvy_obci(
    cursor: psycopg2.extensions.cursor, soubor_obci: Path, soubor_okresu: Path
) -> Dict[str, Any]:
    """Použije změny názvů z porovnání; transakci řídí volající."""
    # Po dobu porovnání a zápisu zachová mapování identifikátorů i stav uzlů.
    cursor.execute("LOCK TABLE geo_locations, ids IN SHARE ROW EXCLUSIVE MODE;")
    prehled = porovnat_obce(cursor, soubor_obci, soubor_okresu)
    for zmena in prehled["zmeny_nazvu"]:
        cursor.execute(
            "UPDATE geo_locations SET nazev = %s WHERE pk_id = %s AND typ = 'OBEC';",
            (zmena["novy"], zmena["pk_id"]),
        )
    return {
        "prejmenovano": len(prehled["zmeny_nazvu"]),
        "prehled_pred_aktualizaci": prehled,
    }


def main() -> None:
    conn = psycopg2.connect(
        host=os.getenv("DB_HOST"), database=os.getenv("DB_NAME"),
        user=os.getenv("DB_USER"), password=os.getenv("DB_PASS"),
    )
    try:
        with conn:
            with conn.cursor() as cursor:
                vysledek = aktualizovat_nazvy_obci(cursor, SOUBOR_OBCI, SOUBOR_OKRESU)
        print(json.dumps(vysledek, ensure_ascii=False, indent=2))
    finally:
        conn.close()


if __name__ == "__main__":
    try:
        main()
    except Exception as chyba:
        print(f"Aktualizace názvů obcí selhala: {chyba}", file=sys.stderr)
        raise SystemExit(1)
