"""Přehled rozdílů mezi místními CSV ČSÚ a databází, bez zápisu."""

import csv
import json
import os
from pathlib import Path
import sys
from typing import Any, Dict

import psycopg2

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from main import vycistit_nazev

SLOZKA_TABULEK = Path(__file__).resolve().parent.parent / "tabulky"
SOUBOR_OBCI = SLOZKA_TABULEK / "VAZ0043_0101_CS.csv"
SOUBOR_OKRESU = SLOZKA_TABULEK / "CIS0101_CS.csv"


def porovnat_obce(
    cursor: psycopg2.extensions.cursor, soubor_obci: Path, soubor_okresu: Path
) -> Dict[str, Any]:
    """Spáruje obce podle LAU2 a rodičovské okresy porovná podle LAU1."""
    with soubor_okresu.open(encoding="utf-8", newline="") as f:
        okresy = {r["chodnota"]: r["okres_lau"] for r in csv.DictReader(f)}

    zdroj = {}
    with soubor_obci.open(encoding="utf-8", newline="") as f:
        for row in csv.DictReader(f):
            lau2 = row["chodnota1"]
            if lau2 in zdroj:
                raise ValueError(f"Opakovaný LAU2 ve zdroji: {lau2}")
            zdroj[lau2] = {
                "nazev": vycistit_nazev(row["text1"]),
                "okres_lau1": okresy[row["chodnota2"]],
            }
    if not zdroj:
        raise ValueError("Soubor obcí je prázdný.")

    cursor.execute("""
        SELECT o.pk_id, o.nazev, lau.value, p.pk_id, p.typ, okres.value
        FROM geo_locations o
        LEFT JOIN ids lau ON lau.location_pk = o.pk_id AND lau.type = 'LAU2'
        LEFT JOIN geo_locations p ON p.pk_id = o.parent_id
        LEFT JOIN ids okres ON okres.location_pk = p.pk_id AND okres.type = 'LAU1'
        WHERE o.typ = 'OBEC'
        ORDER BY o.pk_id;
    """)
    vysledek = {
        "nove": [], "chybejici_ve_zdroji": [], "zmeny_nazvu": [],
        "zmeny_okresu": [], "bez_lau2": [], "problemy_rodice": [],
    }
    databaze = {}
    for pk, nazev, lau2, parent_pk, parent_typ, lau1 in cursor.fetchall():
        if parent_typ != "OKRES" or not lau1:
            vysledek["problemy_rodice"].append({
                "pk_id": pk, "lau2": lau2, "parent_id": parent_pk,
                "typ_rodice": parent_typ, "okres_lau1": lau1,
            })
        if lau2 is None:
            vysledek["bez_lau2"].append({"pk_id": pk, "nazev": nazev})
            continue
        if lau2 in databaze:
            raise ValueError(f"Nejednoznačný LAU2 nebo LAU1 rodiče v databázi: {lau2}")
        databaze[lau2] = {
            "pk_id": pk, "nazev": nazev,
            "okres_lau1": lau1 if parent_typ == "OKRES" else None,
        }

    for lau2, novy in sorted(zdroj.items()):
        puvodni = databaze.get(lau2)
        if puvodni is None:
            vysledek["nove"].append({"lau2": lau2, **novy})
            continue
        for pole, kategorie in (("nazev", "zmeny_nazvu"), ("okres_lau1", "zmeny_okresu")):
            # Neznámý okres hlásíme jako problém rodiče, nikoliv jako přesun.
            if pole == "okres_lau1" and not puvodni[pole]:
                continue
            if puvodni[pole] != novy[pole]:
                vysledek[kategorie].append({
                    "lau2": lau2, "pk_id": puvodni["pk_id"],
                    "puvodni": puvodni[pole], "novy": novy[pole],
                })
    for lau2 in sorted(databaze.keys() - zdroj.keys()):
        vysledek["chybejici_ve_zdroji"].append({"lau2": lau2, **databaze[lau2]})

    return {
        "souhrn": {
            "obci_ve_zdroji": len(zdroj),
            "obci_s_lau2_v_db": len(databaze),
            **{klic: len(radky) for klic, radky in vysledek.items()},
        },
        **vysledek,
    }


def main() -> None:
    conn = psycopg2.connect(
        host=os.getenv("DB_HOST"), database=os.getenv("DB_NAME"),
        user=os.getenv("DB_USER"), password=os.getenv("DB_PASS"),
    )
    try:
        conn.set_session(readonly=True, isolation_level="REPEATABLE READ")
        with conn:
            with conn.cursor() as cursor:
                vysledek = porovnat_obce(cursor, SOUBOR_OBCI, SOUBOR_OKRESU)
        print(json.dumps(vysledek, ensure_ascii=False, indent=2))
    finally:
        conn.close()


if __name__ == "__main__":
    try:
        main()
    except Exception as chyba:
        print(f"Porovnání obcí selhalo: {chyba}", file=sys.stderr)
        raise SystemExit(1)
