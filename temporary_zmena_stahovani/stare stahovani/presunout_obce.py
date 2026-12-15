"""Přesun existujících obcí a jejich větví podle místních CSV ČSÚ."""

import json
import os
from pathlib import Path
import sys
from typing import Any, Dict

import psycopg2

from porovnat_obce import porovnat_obce, SOUBOR_OBCI, SOUBOR_OKRESU


def presunout_obce(
    cursor: psycopg2.extensions.cursor, soubor_obci: Path, soubor_okresu: Path
) -> Dict[str, Any]:
    """Přesune jen změny okresů; potvrzení či rollback řídí volající."""
    cursor.execute("LOCK TABLE geo_locations, ids IN SHARE ROW EXCLUSIVE MODE;")
    prehled = porovnat_obce(cursor, soubor_obci, soubor_okresu)
    presuny = []
    if prehled["zmeny_okresu"]:
        potrebne_okresy = sorted({zmena["novy"] for zmena in prehled["zmeny_okresu"]})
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

        for zmena in prehled["zmeny_okresu"]:
            pk_obce = zmena["pk_id"]
            parent_pk, parent_cesta = okresy[zmena["novy"]]
            # UNION ukončí průchod i při případném cyklu parent_id.
            cursor.execute("""
                WITH RECURSIVE vetev AS (
                    SELECT pk_id
                    FROM geo_locations WHERE pk_id = %s
                    UNION
                    SELECT pot.pk_id
                    FROM geo_locations pot JOIN vetev v ON pot.parent_id = v.pk_id
                )
                SELECT o.pk_id, o.ltree_path,
                       p.ltree_path::text || '.' || o.pk_id::text AS ocekavana_cesta
                FROM vetev v JOIN geo_locations o ON o.pk_id = v.pk_id
                LEFT JOIN geo_locations p ON p.pk_id = o.parent_id;
            """, (pk_obce,))
            vetev = cursor.fetchall()
            pk_vetve = []
            puvodni_cesta = None
            for pk, cesta, ocekavana_cesta in vetev:
                if not cesta or cesta != ocekavana_cesta:
                    raise ValueError(f"Uzel {pk} má cestu neodpovídající rodičovské vazbě.")
                pk_vetve.append(pk)
                if pk == pk_obce:
                    puvodni_cesta = cesta
            if parent_pk in pk_vetve:
                raise ValueError(f"Cílový okres obce {pk_obce} je uvnitř přesouvané větve.")

            nova_cesta = f"{parent_cesta}.{pk_obce}"
            cursor.execute("""
                UPDATE geo_locations
                SET ltree_path = %s::ltree || subpath(ltree_path, nlevel(%s::ltree))
                WHERE pk_id = ANY(%s) AND pk_id <> %s;
            """, (nova_cesta, puvodni_cesta, pk_vetve, pk_obce))
            cursor.execute("""
                UPDATE geo_locations SET parent_id = %s, ltree_path = %s
                WHERE pk_id = %s AND typ = 'OBEC';
            """, (parent_pk, nova_cesta, pk_obce))
            presuny.append({
                "pk_id": pk_obce, "lau2": zmena["lau2"],
                "puvodni_okres_lau1": zmena["puvodni"], "novy_okres_lau1": zmena["novy"],
                "parent_id": parent_pk, "puvodni_cesta": puvodni_cesta,
                "nova_cesta": nova_cesta, "pocet_potomku": len(pk_vetve) - 1,
            })
    return {
        "presunuto": len(presuny), "presunute_obce": presuny,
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
                vysledek = presunout_obce(cursor, SOUBOR_OBCI, SOUBOR_OKRESU)
        print(json.dumps(vysledek, ensure_ascii=False, indent=2))
    finally:
        conn.close()


if __name__ == "__main__":
    try:
        main()
    except Exception as chyba:
        print(f"Přesun obcí selhal: {chyba}", file=sys.stderr)
        raise SystemExit(1)
