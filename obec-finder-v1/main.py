from contextlib import contextmanager
import time
from datetime import datetime
from heapq import nsmallest
import json
from pathlib import Path
from string import ascii_lowercase, ascii_uppercase
from zoneinfo import ZoneInfo

import psycopg2
from psycopg2 import sql
from aktivni_data import (
    nacist_aktivni_schema, nastavit_aktivni_schema, vytvorit_tabulku_aktivnich_dat,
)
from fastapi import FastAPI, HTTPException, Query
from fastapi import Path as PathParam
from pydantic import BaseModel
from rapidfuzz.distance import DamerauLevenshtein
from typing import Annotated, Dict, Generator, List, Literal, Optional, Tuple
from validace_identifikatoru import (
    TYPY_KODU_OBCE,
    TypIdentifikatoru,
    VysledekValidace,
    overit_identifikator,
    pripravit_presne_kandidaty,
    typ_v_databazi,
)

from databaze import pripojit_databazi
from sprava_dat.importy.sestavit_uzemni_zaklad import sestavit_uzemni_zaklad
from sprava_dat.importy.nahradit_ico_obci import nahradit_ico_obci
from sprava_dat.importy.nahradit_ico_mestskych_casti import nahradit_ico_mestskych_casti
from sprava_dat.importy.nahradit_wikidata_obci import nahradit_wikidata_obci
from sprava_dat.importy.nahradit_psc import nahradit_psc
from sprava_dat.importy.nahradit_mesta_obce import nahradit_mesta_obce

SLOZKA_TABULEK = Path(__file__).resolve().parent / "tabulky"
TypUzemniJednotky = Literal["kraj", "okres", "obec", "mestska_cast", "cast_obce", "katastralni_uzemi"]
VELKA_PISMENA_KODU = str.maketrans(ascii_lowercase, ascii_uppercase)
PRIORITY_IDENTIFIKATORU = {
    "KOD_OBCE": 100,
    "ZUJ": 90,
    "MOMC": 90,
    "QCODE": 90,
    "KOD_COBCE": 85,
    "KOD_KU": 85,
    "NUTS3": 80,
    "LAU1": 80,
    "CSU_KRAJ": 80,
    "CSU_OKRES": 80,
    "RUIAN_KRAJ": 80,
    "RUIAN_OKRES": 80,
    "ICO": 80,
    "GEONAMES": 70,
    "PSC": 50,
    "MESTA_OBCE": 40,
}
# Priorita při řazení přesných shod v SQL.
SQL_PRIORITA_TYPU = "CASE i.type" + " WHEN %s THEN %s" * len(PRIORITY_IDENTIFIKATORU) + " ELSE 0 END"
PARAMETRY_PRIORIT: List[object] = []
for typ_identifikatoru, priorita in PRIORITY_IDENTIFIKATORU.items():
    PARAMETRY_PRIORIT.extend((typ_identifikatoru, priorita))

app = FastAPI(
    title="Identifikátory územních jednotek ČR",
    description="Služba vyhledává české územní jednotky, převádí jejich identifikátory a ověřuje jejich zápis.",
    swagger_ui_parameters={"tryItOutEnabled": True},
)


@app.on_event("startup")
def startup_db() -> None:
    for pokus in range(1, 11):
        try:
            conn = pripojit_databazi()
            break
        except psycopg2.OperationalError as chyba:
            if pokus == 10:
                raise RuntimeError("API se při startu nepřipojilo k PostgreSQL ani po 10 pokusech.") from chyba
            time.sleep(2)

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
                importy["psc_ruian.csv"] = nahradit_psc(cursor, SLOZKA_TABULEK / "psc_ruian.csv", schema)
                importy["mesta_obce_id.csv"] = nahradit_mesta_obce(cursor, SLOZKA_TABULEK / "mesta_obce_id.csv", schema)
                nastavit_aktivni_schema(cursor, schema)
        print(json.dumps({"uzemni_zaklad": uzemni_zaklad, "importy": importy}, ensure_ascii=False))
    finally:
        conn.close()


@app.get(
    "/validate",
    summary="Ověřit identifikátor",
    response_model=VysledekValidace,
    response_description="Výsledek kontroly zápisu a případné kontrolní číslice.",
    openapi_extra={"responses": {"422": {"description": "Neplatné parametry požadavku."}}},
)
def validate_id(
    type: TypIdentifikatoru = Query(..., description="Typ ověřovaného identifikátoru."),
    value: str = Query(..., description="Hodnota identifikátoru k ověření."),
) -> VysledekValidace:
    """Ověří zápis a u vybraných typů i kontrolní číslici. Kontrola probíhá bez přístupu k databázi.

    `format_valid` označuje správný zápis, `accepted` zahrnuje i tolerované úpravy
    a `valid` navíc zohledňuje kontrolní číslici, pokud se ověřuje.

    Příklad ověření kódu obce Opava
    `GET /validate?type=kod_obce&value=505927`.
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

    klice_primych_shod = {(pk, kod, typ) for pk, kod, typ, _ in shody}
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
            "je_predek": klic not in klice_primych_shod,
        }
    return list(vysledky.values())


# --- VYHLEDÁVÁNÍ ---

@contextmanager
def kurzor_aktivnich_dat() -> Generator[psycopg2.extensions.cursor, None, None]:
    """Ponechá všechny dotazy jednoho požadavku nad stejnou verzí dat."""
    conn = pripojit_databazi()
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
    """ + filtry_sql + f" ORDER BY {SQL_PRIORITA_TYPU} DESC, i.value, i.type, gl.pk_id;"
    cursor.execute(dotaz, (tuple(formaty), *parametry_filtru, *PARAMETRY_PRIORIT))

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
    filtry_sql: str, parametry_filtru: List[str], limit: int, max_edits: int,
) -> List[ShodaHledani]:
    
    # Translate narozdil od .upper() garantuje stejnou delku po transformaci
    hodnota = hodnota.strip().translate(VELKA_PISMENA_KODU)
    # Rozdíl délek je nejmenší možný počet potřebných oprav.
    dotaz = """
        SELECT gl.pk_id, i.value, i.type
        FROM ids i
        JOIN geo_locations gl ON i.location_pk = gl.pk_id
        WHERE char_length(i.value) BETWEEN %s AND %s
    """
    parametry: List[object] = [len(hodnota) - max_edits, len(hodnota) + max_edits]
    if typ_vstupu:
        dotaz += " AND i.type = %s"
        parametry.append(typ_v_databazi(typ_vstupu))
    dotaz += filtry_sql
    parametry.extend(parametry_filtru)

    cursor.execute(dotaz, tuple(parametry))
    kandidati: List[Tuple[int, str, str, int]] = []
    vzdalenosti: Dict[str, int] = {}
    for pk, kod, typ in cursor.fetchall():
        if kod not in vzdalenosti:
            vzdalenosti[kod] = DamerauLevenshtein.distance(
                hodnota, kod.translate(VELKA_PISMENA_KODU), score_cutoff=max_edits,
            )
        vzdalenost = vzdalenosti[kod]
        if 1 <= vzdalenost <= max_edits:
            kandidati.append((pk, kod, typ, vzdalenost))

    if not kandidati:
        raise HTTPException(status_code=404, detail="Přibližná shoda nenalezena.")
    nejlepsi = nsmallest(limit, kandidati, key=lambda radek: (
        radek[3], -PRIORITY_IDENTIFIKATORU.get(radek[2], 0), radek[1], radek[2], radek[0],
    ))
    return [
        (pk, kod, typ, "1 oprava" if vzdalenost == 1 else "2 opravy")
        for pk, kod, typ, vzdalenost in nejlepsi
    ]


@app.get(
    "/search/{query}",
    summary="Vyhledat územní jednotku",
    response_description="Výsledky vyhledávání podle zadaných filtrů.",
    responses={
        404: {"description": "Žádná přesná ani povolená přibližná shoda nesplňuje podmínky dotazu."},
    },
    openapi_extra={"responses": {"422": {"description": "Neplatné parametry požadavku."}}},
)
def search_id(
    query: Annotated[str, PathParam(description="Hodnota hledaného identifikátoru.")],
    search_type: Optional[TypIdentifikatoru] = Query(
        None, description="Typ hledaného identifikátoru. Bez zadání se zkoušejí všechny podporované typy.",
    ),
    location_type: Optional[TypUzemniJednotky] = Query(
        None, description="Vrátit pouze jednotky zadaného typu, například okresy.",
    ),
    fuzzy: bool = Query(True, description="Při nenalezení přesné shody zkusit přibližné hledání."),
    fuzzy_limit: int = Query(
        5, ge=1, le=100,
        description="Nejvyšší počet přibližných shod před přidáním předků. Přesné shody se počtem neomezují.",
    ),
    max_edits: int = Query(1, ge=1, le=2, description="Nejvyšší počet oprav znaku při přibližném hledání (1 nebo 2)."),
    include_parents: bool = Query(
        True, description="Přidat předky přímých shod. Při false se location_type vztahuje jen na přímé shody.",
    ),
) -> Dict[str, object]:
    """Vyhledá jednotky podle identifikátoru. Při nenalezení přesné shody může nabídnout přibližné shody.

    Příklad vyhledání obce Opava podle jejího kódu
    `GET /search/505927?search_type=kod_obce&include_parents=false`.
    """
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
                cursor, query, search_type, filtry_sql, parametry_filtru, fuzzy_limit, max_edits,
            )
            status = "fuzzy_match"

        # U obecních kódů se vrací veřejný typ, který klient zvolil.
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


class VysledekPrevodu(BaseModel):
    source_name: str
    source_unit_type: str
    target_name: str
    target_unit_type: str
    target_code: str


class OdpovedPrevodu(BaseModel):
    status: Literal["converted", "target_not_found"]
    source_type: Optional[TypIdentifikatoru]
    target_type: TypIdentifikatoru
    results: List[VysledekPrevodu]


@app.get(
    "/convert",
    summary="Převést identifikátor",
    response_description="Výsledky převodu nebo stav target_not_found, pokud cílový kód chybí.",
    responses={
        404: {"description": "Přesná shoda vstupního identifikátoru nenalezena."},
    },
    openapi_extra={"responses": {"422": {"description": "Neplatné parametry požadavku."}}},
)
def convert_id(
    value: Annotated[str, Query(description="Hodnota vstupního identifikátoru.")],
    target_type: Annotated[TypIdentifikatoru, Query(description="Požadovaný typ cílového identifikátoru.")],
    source_type: Annotated[
        Optional[TypIdentifikatoru], Query(description="Typ vstupního identifikátoru, pokud je známý."),
    ] = None,
    target_unit_type: Optional[TypUzemniJednotky] = Query(
        None, description="Omezit převod na cílovou jednotku zadaného typu.",
    ),
) -> OdpovedPrevodu:
    """Převede přesně nalezený identifikátor na kód téže jednotky nebo jejího předka.

    Příklad převodu kódu obce Opava na kód okresu `CZ0805`
    `GET /convert?value=505927&source_type=kod_obce&target_type=lau1`.
    """
    kandidati = pripravit_presne_kandidaty(value, source_type)
    if not kandidati:
        raise HTTPException(status_code=422, detail="Vstup neodpovídá formátu identifikátoru.")

    filtr_typu = " AND cil.typ = %s" if target_unit_type else ""
    parametry_filtru = [target_unit_type.upper()] if target_unit_type else []
    with kurzor_aktivnich_dat() as cursor:
        shody = hledat_presne(cursor, kandidati, "", [])
        if not shody:
            raise HTTPException(status_code=404, detail="Přesná shoda vstupního identifikátoru nenalezena.")

        # Klíče obou jednotek rozliší i převody se stejnými názvy a cílovým kódem.
        cursor.execute("""
            SELECT DISTINCT zdroj.pk_id, cil.pk_id, zdroj.nazev, zdroj.typ,
                            cil.nazev, cil.typ, i.value
            FROM geo_locations zdroj
            JOIN geo_locations cil
              ON cil.ltree_path @> zdroj.ltree_path OR cil.pk_id = zdroj.pk_id
            JOIN ids i ON i.location_pk = cil.pk_id
            WHERE zdroj.pk_id = ANY(%s) AND i.type = %s
        """ + filtr_typu + " ORDER BY zdroj.pk_id, cil.pk_id, i.value;",
            (list({pk for pk, _, _, _ in shody}), typ_v_databazi(target_type), *parametry_filtru))
        vysledky = [
            VysledekPrevodu(
                source_name=zdroj, source_unit_type=typ_zdroje, target_name=cil,
                target_unit_type=typ_cile, target_code=kod,
            )
            for _, _, zdroj, typ_zdroje, cil, typ_cile, kod in cursor.fetchall()
        ]

    return OdpovedPrevodu(
        status="converted" if vysledky else "target_not_found",
        source_type=source_type, target_type=target_type, results=vysledky,
    )

