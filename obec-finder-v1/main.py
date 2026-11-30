from contextlib import contextmanager
import time
from datetime import datetime
import json
import os
from pathlib import Path
import sys
from zoneinfo import ZoneInfo

import psycopg2
from psycopg2 import sql
from aktivni_data import (
    nacist_aktivni_schema, nastavit_aktivni_schema, vytvorit_tabulku_aktivnich_dat,
)
from fastapi import FastAPI, HTTPException, Query
from typing import Dict, Generator, List, Optional, Tuple
from validace_identifikatoru import (
    TYPY_KODU_OBCE,
    TypIdentifikatoru,
    VysledekValidace,
    overit_identifikator,
    pripravit_presne_kandidaty,
    typ_v_databazi,
)

sys.path.insert(0, str(Path(__file__).resolve().parent / "pomocne-scripty"))
from sestavit_uzemni_zaklad import sestavit_uzemni_zaklad
from nahradit_ico_obci import nahradit_ico_obci
from nahradit_ico_mestskych_casti import nahradit_ico_mestskych_casti
from nahradit_wikidata_obci import nahradit_wikidata_obci
from nahradit_psc import nahradit_psc
from nahradit_mesta_obce import nahradit_mesta_obce

SLOZKA_TABULEK = Path(__file__).resolve().parent / "tabulky"

app = FastAPI()


def get_db_connection():
    return psycopg2.connect(
        host=os.getenv("DB_HOST"),
        database=os.getenv("DB_NAME"),
        user=os.getenv("DB_USER"),
        password=os.getenv("DB_PASS")
    )


# -------------------------------------------
@app.on_event("startup")
def startup_db() -> None:
    conn = None
    for _ in range(10):
        try:
            conn = get_db_connection()
            break
        except psycopg2.OperationalError:
            time.sleep(2)

    if not conn: return
    try:
        with conn:
            with conn.cursor() as cursor:
                vytvorit_tabulku_aktivnich_dat(cursor)
                cursor.execute("SELECT 1 FROM public.aktivni_data WHERE id = 1;")
                if cursor.fetchone() is not None:
                    return

                schema = datetime.now(ZoneInfo("Europe/Prague")).strftime("data_%Y%m%d_%H%M%S")
                uzemni_zaklad = sestavit_uzemni_zaklad(cursor, SLOZKA_TABULEK, schema)
                importy = {}
                importy["ico_obce.csv"] = nahradit_ico_obci(cursor, SLOZKA_TABULEK / "ico_obce.csv", schema)
                importy["ico_mestske_casti.csv"] = nahradit_ico_mestskych_casti(
                    cursor, SLOZKA_TABULEK / "ico_mestske_casti.csv", schema)
                importy["wikidata_obce.csv"] = nahradit_wikidata_obci(cursor, SLOZKA_TABULEK / "wikidata_obce.csv", schema)
                importy["zv_cobce_psc.csv"] = nahradit_psc(cursor, SLOZKA_TABULEK / "zv_cobce_psc.csv", schema)
                importy["mesta_obce_id.csv"] = nahradit_mesta_obce(cursor, SLOZKA_TABULEK / "mesta_obce_id.csv", schema)
                nastavit_aktivni_schema(cursor, schema)
        print(json.dumps({"uzemni_zaklad": uzemni_zaklad, "importy": importy}, ensure_ascii=False))
    finally:
        conn.close()


@app.get("/validate", response_model=VysledekValidace)
def validate_id(
    type: TypIdentifikatoru = Query(...),
    value: str = Query(...),
) -> VysledekValidace:
    """Ověří formát vstupu a kontrolní číslici u podporovaných typů.

    'format_valid' kontroluje přesný formát, 'accepted' povoluje i drobné úpravy.
    'valid' navíc zohledňuje kontrolní číslici.
    """
    return overit_identifikator(type, value)


ShodaHledani = Tuple[int, str, str, str]


def sestavit_vysledky_hledani(
    cursor: psycopg2.extensions.cursor, shody: List[ShodaHledani],
    location_type: Optional[str] = None,
    include_parents: bool = True,
) -> List[Dict[str, object]]:
    """Vrátí přímé shody a volitelně předky."""
    nalezene_pk = {pk for pk, _, _, _ in shody}

    cursor.execute("""
        SELECT DISTINCT u.pk_id, u.nazev, u.typ, u.ltree_path,
                        nlevel(u.ltree_path) AS hloubka
        FROM geo_locations n
        JOIN geo_locations u ON u.ltree_path @> n.ltree_path OR u.pk_id = n.pk_id
        WHERE n.pk_id = ANY(%s)
        ORDER BY hloubka DESC, u.pk_id;
    """, (list(nalezene_pk),))
    uzly = {}
    predci = {}
    popisky = {}
    for pk, nazev, typ, cesta, _ in cursor.fetchall():
        uzly[pk] = (nazev, typ)
        popisky[pk] = f"{nazev} ({typ})"
        predci[pk] = [int(rodic_pk) for rodic_pk in str(cesta).split(".")[:-1]] if cesta else []

    poradi = list(shody)
    if include_parents:
        shody_predku: Dict[int, List[ShodaHledani]] = {}
        for pk, kod, typ, skore in shody:
            for predek_pk in predci[pk]:
                shody_predku.setdefault(predek_pk, []).append((predek_pk, kod, typ, skore))
        for pk in uzly:
            poradi.extend(shody_predku.get(pk, []))

    vysledky = {}
    for pk, kod, typ, skore in poradi:
        nazev, typ_uzlu = uzly[pk]
        if location_type and typ_uzlu != location_type:
            continue
        klic = (pk, kod, typ)
        if klic in vysledky:
            continue
        cesta = " > ".join(popisky[predek_pk] for predek_pk in predci[pk])
        vysledky[klic] = {
            "nazev": nazev, "kod": kod, "typ": typ, "typ_uzlu": typ_uzlu,
            "shoda": skore, "cesta": cesta or "Kořenový uzel",
        }
    return list(vysledky.values())


# --- VYHLEDÁVÁNÍ ---

@contextmanager
def kurzor_aktivnich_dat() -> Generator[psycopg2.extensions.cursor, None, None]:
    """Ponechá všechny dotazy jednoho hledání nad stejnou verzí dat."""
    conn = get_db_connection()
    try:
        conn.set_session(isolation_level="REPEATABLE READ", readonly=True)
        with conn:
            with conn.cursor() as cursor:
                try:
                    schema = nacist_aktivni_schema(cursor)
                except (ValueError, psycopg2.errors.UndefinedTable) as chyba:
                    raise HTTPException(status_code=503, detail="Aktivní datové schéma není nastavené.") from chyba
                cursor.execute(
                    sql.SQL("SET LOCAL search_path TO {schema}, public, pg_temp").format(
                        schema=sql.Identifier(schema)
                    )
                )
                yield cursor
    finally:
        conn.close()


def pripravit_filtry_hledani(
    typ_uzlu: Optional[str], include_parents: bool,
) -> Tuple[str, List[str]]:
    """Vrátí podmínku pro požadovaný typ územní jednotky."""
    if not typ_uzlu:
        return "", []
    if not include_parents:
        return " AND gl.typ = %s", [typ_uzlu]

    filtr_typu = """
        AND EXISTS (
            SELECT 1 FROM geo_locations u
            WHERE u.typ = %s
              AND (u.ltree_path @> gl.ltree_path OR u.pk_id = gl.pk_id)
        )
    """
    return filtr_typu, [typ_uzlu]


def hledat_presne(
    cursor: psycopg2.extensions.cursor, kandidati: List[Tuple[str, str, bool]],
    filtry_sql: str, parametry_filtru: List[str],
) -> List[ShodaHledani]:
    if not kandidati:
        return []

    formaty = {(typ, kod): spravny_format for typ, kod, spravny_format in kandidati}
    dotaz = """
        SELECT gl.pk_id, i.value, i.type
        FROM ids i
        JOIN geo_locations gl ON i.location_pk = gl.pk_id
        WHERE (i.type, i.value) IN %s
    """ + filtry_sql + " ORDER BY i.priority DESC, i.value, i.type, gl.pk_id;"
    cursor.execute(dotaz, (tuple(formaty), *parametry_filtru))

    spravne_zapsane: List[ShodaHledani] = []
    tolerovane: List[ShodaHledani] = []
    for pk, kod, typ in cursor.fetchall():
        shoda = (pk, kod, typ, "100 %")
        if formaty[(typ, kod)]:
            spravne_zapsane.append(shoda)
        else:
            tolerovane.append(shoda)
    return spravne_zapsane + tolerovane


def hledat_priblizne(
    cursor: psycopg2.extensions.cursor, hodnota: str, typ_vstupu: Optional[TypIdentifikatoru],
    filtry_sql: str, parametry_filtru: List[str], limit: int, min_similarity: float,
) -> List[ShodaHledani]:
    dotaz = """
        SELECT gl.pk_id, i.value, i.type, (i.value <-> %s) AS vzdalenost
        FROM ids i
        JOIN geo_locations gl ON i.location_pk = gl.pk_id
        WHERE TRUE
    """
    parametry: List[object] = [hodnota.strip()]
    if typ_vstupu:
        dotaz += " AND i.type = %s"
        parametry.append(typ_v_databazi(typ_vstupu))
    dotaz += filtry_sql + " ORDER BY vzdalenost ASC, i.priority DESC, i.value, i.type, gl.pk_id LIMIT %s;"
    parametry.extend(parametry_filtru)
    parametry.append(limit)
    cursor.execute(dotaz, tuple(parametry))

    vysledky = cursor.fetchall()
    if not vysledky:
        raise HTTPException(status_code=404, detail="Nic nenalezeno.")

    shody = []
    for pk, kod, typ, vzdalenost in vysledky:
        podobnost = round((1 - vzdalenost) * 100, 2)
        if podobnost >= min_similarity:
            shody.append((pk, kod, typ, f"{podobnost} %"))
    if not shody:
        raise HTTPException(status_code=404, detail="Nic dostatečně podobného nenalezeno.")
    return shody


@app.get("/search/{query}")
def search_id(
    query: str,
    search_type: Optional[TypIdentifikatoru] = Query(None),
    location_type: Optional[str] = Query(None, regex="^(kraj|okres|obec|mestska_cast|cast_obce|katastralni_uzemi)$"),
    fuzzy: bool = Query(True, description="Při nenalezení přesné shody zkusit přibližné hledání."),
    fuzzy_limit: int = Query(5, ge=1, le=100, description="Maximum přibližných kandidátů před přidáním předků; přesné shody neomezuje."),
    min_similarity: float = Query(10, ge=0, le=100, description="Minimální podobnost přibližné shody v procentech (0–100)."),
    include_parents: bool = Query(True, description="Přidat předky přímých shod. Při false se location_type vztahuje jen na přímé shody."),
) -> Dict[str, object]:
    if not query.strip():
        raise HTTPException(status_code=422, detail="Hledaný identifikátor nesmí být prázdný.")

    typ_uzlu = location_type.upper() if location_type else None
    typ_filtru = search_type.upper() if search_type else None
    kandidati = pripravit_presne_kandidaty(query, search_type)
    filtry_sql, parametry_filtru = pripravit_filtry_hledani(typ_uzlu, include_parents)

    with kurzor_aktivnich_dat() as cursor:
        shody = hledat_presne(cursor, kandidati, filtry_sql, parametry_filtru)
        status = "exact_match"
        if not shody:
            if not fuzzy:
                raise HTTPException(status_code=404, detail="Přesná shoda nenalezena.")
            shody = hledat_priblizne(
                cursor, query, search_type, filtry_sql, parametry_filtru, fuzzy_limit, min_similarity,
            )
            status = "fuzzy_match"

        # U obecních kódů vrátím veřejný typ, který klient zvolil.
        if typ_filtru and search_type in TYPY_KODU_OBCE:
            shody = [(pk, kod, typ_filtru, shoda) for pk, kod, _, shoda in shody]
        vysledky = sestavit_vysledky_hledani(cursor, shody, typ_uzlu, include_parents)

    return {
        "status": status,
        "filter": typ_filtru or "all",
        "location_filter": typ_uzlu or "all",
        "count": len(vysledky),
        "results": vysledky,
    }

