"""Přidání nových obcí z místních CSV ČSÚ pod existující okresy."""

import json
import os
from pathlib import Path
import sys
from typing import Any, Dict

import psycopg2

from porovnat_obce import porovnat_obce, SOUBOR_OBCI, SOUBOR_OKRESU


def pridat_nove_obce(
    cursor: psycopg2.extensions.cursor, soubor_obci: Path, soubor_okresu: Path
) -> Dict[str, Any]:
    """Přidá jen chybějící LAU2 na uzlech OBEC; transakci řídí volající."""
    cursor.execute("LOCK TABLE geo_locations, ids IN SHARE ROW EXCLUSIVE MODE;")
    prehled = porovnat_obce(cursor, soubor_obci, soubor_okresu)
    nove_obce = []
    if prehled["nove"]:
        if prehled["bez_lau2"]:
            raise ValueError("Nejprve doplňte LAU2 existujících obcí bez identifikátoru.")

        potrebne_okresy = sorted({obec["okres_lau1"] for obec in prehled["nove"]})
        cursor.execute("""
            SELECT i.value, o.pk_id, o.ltree_path
            FROM ids i
            JOIN geo_locations o ON o.pk_id = i.location_pk
            WHERE i.type = 'LAU1' AND o.typ = 'OKRES' AND i.value = ANY(%s);
        """, (potrebne_okresy,))
        okresy = {}
        for lau1, pk, cesta in cursor.fetchall():
            if lau1 in okresy:
                raise ValueError(f"Nejednoznačný cílový okres LAU1: {lau1}")
            if not cesta:
                raise ValueError(f"Cílový okres {lau1} nemá stromovou cestu.")
            okresy[lau1] = (pk, cesta)
        chybejici = set(potrebne_okresy) - okresy.keys()
        if chybejici:
            raise ValueError("Chybějící cílové okresy LAU1: " + ", ".join(sorted(chybejici)))

        for obec in prehled["nove"]:
            parent_pk, parent_cesta = okresy[obec["okres_lau1"]]
            cursor.execute(
                "INSERT INTO geo_locations (parent_id, typ, nazev) VALUES (%s, 'OBEC', %s) RETURNING pk_id;",
                (parent_pk, obec["nazev"]),
            )
            pk = cursor.fetchone()[0]
            cesta = f"{parent_cesta}.{pk}"
            cursor.execute("UPDATE geo_locations SET ltree_path = %s WHERE pk_id = %s;", (cesta, pk))
            cursor.execute(
                "INSERT INTO ids (location_pk, value, type, priority) VALUES (%s, %s, 'LAU2', 100);",
                (pk, obec["lau2"]),
            )
            nove_obce.append({
                "pk_id": pk, "lau2": obec["lau2"], "nazev": obec["nazev"],
                "parent_id": parent_pk, "ltree_path": cesta,
            })
    return {
        "pridano": len(nove_obce), "nove_obce": nove_obce,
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
                vysledek = pridat_nove_obce(cursor, SOUBOR_OBCI, SOUBOR_OKRESU)
        print(json.dumps(vysledek, ensure_ascii=False, indent=2))
    finally:
        conn.close()


if __name__ == "__main__":
    try:
        main()
    except Exception as chyba:
        print(f"Přidání nových obcí selhalo: {chyba}", file=sys.stderr)
        raise SystemExit(1)
