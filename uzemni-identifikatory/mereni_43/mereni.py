#!/usr/bin/env python3
"""Dva reprodukovatelné HTTP experimenty pro podkapitolu 4.3."""

import argparse
from collections import Counter, defaultdict
from datetime import datetime
import json
from math import ceil
from pathlib import Path
from random import Random
from statistics import median
import subprocess
from typing import TextIO

from prostredi import Klient, Prostredi, hledani, kontrola
from vstupy import POCET, TYPY, Inventar, nacti_inventar, vytvor_vstupy

TRIGRAM_REVIZE = "493f530acdbe7a63e326244752ebb631947b13fa"
METODY = {"trigramy": {"min_similarity": 10},
          "damerau_1": {"max_edits": 1}, "damerau_2": {"max_edits": 2}}
ZAHRATI = 12
SEED_PORADI_ODEZVY = 43


def zapis(soubor: TextIO, radek: dict) -> None:
    print(json.dumps(radek, ensure_ascii=False), file=soubor, flush=True)


def uloz(cesta: Path, data: object) -> None:
    cesta.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def par(radek: dict) -> tuple[str, str]:
    typ = radek["typ"]
    if typ in {"LAU", "RUIAN_OBEC", "CSU_OBEC"}:
        typ = "KOD_OBCE"
    return typ, radek["kod"]


def odpovida_scenari(dotaz: dict, http: int, odpoved: dict) -> bool:
    stav = odpoved.get("status")
    primy = [radek for radek in odpoved.get("results", []) if not radek.get("je_predek")]
    if http != 200 or stav != dotaz["stav"] or not primy:
        return False

    cil = dotaz["cil"]
    parametry = dotaz["parametry"]
    if stav == "exact_match":
        return any(par(radek) == (cil["typ"], cil["kod"]) for radek in primy)
    if stav == "fuzzy_match":
        skore = {"1 oprava"} if parametry["max_edits"] == 1 else {"1 oprava", "2 opravy"}
        typy_souhlasi = "search_type" not in parametry or all(par(r)[0] == cil["typ"] for r in primy)
        return typy_souhlasi and len(primy) <= 5 and all(r["shoda"] in skore for r in primy)
    return (cil in primy and odpoved["target_type"] == parametry["target_type"]
            and odpoved["source_type"] == parametry.get("source_type"))


def mer_odezvu(klient: Klient, scenare: dict, vystup: Path) -> dict:
    rng = Random(SEED_PORADI_ODEZVY)
    casy: dict[str, list[float]] = defaultdict(list)
    with (vystup / "odezva.jsonl").open("w", encoding="utf-8") as soubor:
        for kolo in range(-ZAHRATI, POCET):
            nazvy = rng.sample(sorted(scenare), len(scenare))
            for nazev in nazvy:
                index = kolo % POCET
                dotaz = scenare[nazev][index]
                http, odpoved, ms, bajty = klient.get(dotaz["cesta"], dotaz["parametry"])
                spravne = odpovida_scenari(dotaz, http, odpoved)
                zapis(soubor, dict(scenar=nazev, kolo=kolo, index_vstupu=index, http=http,
                                   status=odpoved.get("status"), ms=round(ms, 6), bajty=bajty,
                                   radku=len(odpoved.get("results", [])),
                                   overeno=spravne, chyba=None if spravne else odpoved))
                kontrola(spravne, (nazev, dotaz, http, odpoved))
                if kolo >= 0:
                    casy[nazev].append(ms)
    return {nazev: dict(n=len(hodnoty), median=median(hodnoty),
                        p95=sorted(hodnoty)[ceil(0.95 * len(hodnoty)) - 1])
            for nazev, hodnoty in casy.items()}


def over_api(klienti: dict, inventar: Inventar, vystup: Path) -> None:
    kod = "505927" if "505927" in inventar["KOD_OBCE"] else inventar["KOD_OBCE"][0]
    kontroly = []
    for metoda, parametry in METODY.items():
        for vstup, stav in ((kod, "exact_match"), (kod + "X", "fuzzy_match")):
            for filtr in (None, "lau"):
                cesta, params = hledani(vstup, filtr, fuzzy_limit=5, include_parents="false", **parametry)
                http, telo, _, _ = klienti[metoda].get(cesta, params)
                kontrola(http == 200 and telo["status"] == stav, (metoda, http, telo))
                primy = telo["results"]
                kontrola(any(par(r) == ("KOD_OBCE", kod) for r in primy), (metoda, telo))
                typ = "LAU" if filtr else "KOD_OBCE"
                kontrola(any(r["typ"] == typ and r["kod"] == kod for r in primy), (metoda, telo))
                kontroly.append(dict(metoda=metoda, cesta=cesta, parametry=params, http=http, odpoved=telo))
    uloz(vystup / "kontrola_api.json", kontroly)


def vyhodnot_odpoved(metoda: str, http: int, telo: dict, cil: tuple[str, str],
                     s_filtrem: bool) -> tuple[dict, set[tuple[str, str]]]:
    stav = telo.get("status")
    primy = telo.get("results", [])
    detail = (metoda, http, cil, telo)
    kontrola(all(not r.get("je_predek") for r in primy), detail)
    dvojice = [par(r) for r in primy]
    if http == 200:
        kontrola(primy and telo["count"] == len(primy) and stav in {"exact_match", "fuzzy_match"}, detail)
        kontrola(stav == "exact_match" or len(primy) <= 5, detail)
        kontrola(not s_filtrem or all(typ == cil[0] for typ, _ in dvojice), detail)
    else:
        povolene = {"Přibližná shoda nenalezena."}
        if metoda == "trigramy":
            povolene = {"Nic nenalezeno.", "Nic dostatečně podobného nenalezeno."}
        kontrola(http == 404 and telo.get("detail") in povolene, detail)
    presne = set(dvojice) if stav == "exact_match" else set()
    poradi = dvojice.index(cil) + 1 if cil in dvojice else None
    return dict(http=http, status=stav, poradi=poradi, odpoved=telo), presne


def mer_kvalitu(klienti: dict, preklepy: list[dict], vystup: Path) -> dict:
    souhrn: dict = {}
    detail: dict = {}
    with (vystup / "kvalita.jsonl").open("w", encoding="utf-8") as soubor:
        for index, pripad in enumerate(preklepy, 1):
            cil = (pripad["typ"], pripad["kod"])
            for filtr in (False, True):
                typ = TYPY[cil[0]] if filtr else None
                odpovedi = {}
                presne = {}
                for metoda, parametry in METODY.items():
                    cesta, params = hledani(pripad["vstup"], typ, fuzzy_limit=5,
                                            include_parents="false", **parametry)
                    http, telo, _, _ = klienti[metoda].get(cesta, params)
                    odpovedi[metoda], presne[metoda] = vyhodnot_odpoved(metoda, http, telo, cil, filtr)
                shody = presne["trigramy"]
                kontrola(all(dvojice == shody for dvojice in presne.values()), (pripad, presne))
                if not shody:
                    skupina = "fuzzy"
                elif cil not in shody:
                    skupina = "kolize"
                elif shody == {cil}:
                    skupina = "tolerovany_zapis"
                else:
                    skupina = "tolerovany_zapis_i_kolize"
                zapis(soubor, dict(id=pripad["id"], filtr=typ, skupina=skupina, metody=odpovedi))
                for klic, tabulka in (
                    (f'{pripad["chyby"]}/{int(filtr)}', souhrn),
                    (f'{pripad["typ"]}/{pripad["chyby"]}/{int(filtr)}', detail),
                ):
                    pocty = tabulka.setdefault(klic, Counter())
                    pocty["celkem"] += 1
                    pocty[skupina] += 1
                    if skupina == "fuzzy":
                        for metoda, odpoved in odpovedi.items():
                            poradi = odpoved["poradi"]
                            pocty[metoda + "_1"] += int(poradi == 1)
                            pocty[metoda + "_5"] += int(poradi is not None and poradi <= 5)
                            pocty[metoda + "_404"] += int(odpoved["http"] == 404)
            if index % 100 == 0:
                print(f"Kvalita: {index}/{len(preklepy)} překlepů", flush=True)
    return dict(celkem=souhrn, podle_typu=detail)


def napis_tabulky(vystup: Path, odezva: dict, kvalita: dict) -> None:
    varianty = [
        ("Přesné hledání", "search_presne", (0, 1)),
        ("Přibližné hledání, limit 1", "search_fuzzy1", (0, 1)),
        ("Přibližné hledání, limit 2", "search_fuzzy2", (0, 1)),
        ("Převod IČO na kód obce", "convert_obec", (0, 1)),
        ("Převod kódu obce na NUTS 3", "convert_kraj", (0,)),
    ]
    radky = [
        "# Výsledky měření pro 4.3", "", "## Doba odezvy", "",
        "| Scénář | Filtr vstupního typu | Požadavků | Medián (ms) | P95 (ms) |",
        "|---|---|---:|---:|---:|",
    ]
    for popis, klic, filtry in varianty:
        for filtr in filtry:
            data = odezva[f"{klic}_{filtr}"]
            radky.append(f'| {popis} | {"ano" if filtr else "bez filtru"} | {data["n"]} | '
                         f'{data["median"]:.2f} | {data["p95"]:.2f} |'.replace(".", ","))
    radky.extend([
        "",
        "Při přibližném hledání se oba limity měřily na stejných vstupech s jednou chybou. "
        "Srovnání ukazuje, jak se změní odezva stejného dotazu po povolení druhé opravy.",
        "", "## Pořadí výsledku při překlepu", "",
        "V každé buňce je počet výskytů zamýšleného kódu **na 1. místě / v prvních 5 přímých shodách**.",
        "",
        "| Chyby | Filtr typu | Celkem | Tolerovaný zápis | Kolize | Tolerovaný zápis i kolize | Vstupy vyhodnocené přibližným hledáním | Trigramy | Damerau 1 | Damerau 2 |",
        "|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|",
    ])
    for chyby in (1, 2):
        for filtr in (0, 1):
            data = kvalita["celkem"][f"{chyby}/{filtr}"]
            hodnoty = [chyby, "ano" if filtr else "bez filtru", data["celkem"]]
            hodnoty.extend(data.get(k, 0) for k in ("tolerovany_zapis", "kolize", "tolerovany_zapis_i_kolize", "fuzzy"))
            hodnoty.extend(f"{data.get(m + '_1', 0)} / {data.get(m + '_5', 0)}" for m in METODY)
            radky.append("| " + " | ".join(map(str, hodnoty)) + " |")
    psc = kvalita["podle_typu"].get("PSC/2/0", {})
    if psc.get("fuzzy"):
        radky.extend([
            "",
            "U PSČ se dvěma chybami bez filtru se zamýšlený kód objevil "
            f"v první pětici v {psc.get('damerau_2_5', 0)} ze {psc['fuzzy']} případů "
            f"u Dameraua s limitem dvou oprav a v {psc.get('trigramy_5', 0)} "
            f"ze {psc['fuzzy']} případů u trigramů.",
        ])
    (vystup / "tabulky.md").write_text("\n".join(radky) + "\n", encoding="utf-8")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--vystup", type=Path, required=True, help="nový adresář s výsledky")
    parser.add_argument("--seed", type=int, default=20261207)
    parser.add_argument("--api-obraz", help="volitelný existující obraz se závislostmi měření")
    parser.add_argument("--pg-obraz", default="postgres:15")
    parser.add_argument("--vstupy", type=Path, help="adresář s uloženými vstupy pro opakování")
    args = parser.parse_args()
    slozka_mereni = Path(__file__).resolve().parent
    zdroj = slozka_mereni.parent
    stary = slozka_mereni / "trigramy"
    if not (stary / "main.py").is_file():
        parser.error(f"Chybí trigramová verze v {stary}.")

    args.vystup.mkdir(parents=True, exist_ok=False)
    pg = Prostredi()
    klienti = {}
    obraz = args.api_obraz
    try:
        if not obraz:
            obraz = pg.prefix + "-api"
            subprocess.run(["docker", "build", "-t", obraz, str(slozka_mereni)], check=True)
        print("Spouštím izolovanou databázi a běžný import CSV.", flush=True)
        pg.start_db(args.pg_obraz)
        finalni = pg.start_api("finalni", zdroj, obraz)
        klienti = {"damerau_1": finalni, "damerau_2": finalni}

        pg.sql("ANALYZE ids; ANALYZE geo_locations;")
        metadata = pg.popis(zdroj, obraz, args.pg_obraz)
        metadata.update(
            zdroj_finalni=zdroj.name, revize_trigramy=TRIGRAM_REVIZE, seed=args.seed,
            zahrev_na_variantu=ZAHRATI, pozadavku_na_variantu=POCET,
            seed_poradi_odezvy=SEED_PORADI_ODEZVY,
        )
        uloz(args.vystup / "prostredi.json", metadata)

        inventar = nacti_inventar(pg)
        if args.vstupy:
            stare_meta = json.loads((args.vstupy / "prostredi.json").read_text(encoding="utf-8"))
            kontrola(stare_meta["csv_sha256"] == metadata["csv_sha256"], "otisky vstupních CSV")
            preklepy = json.loads((args.vstupy / "vstupy_kvalita.json").read_text(encoding="utf-8"))
            scenare = json.loads((args.vstupy / "vstupy_odezva.json").read_text(encoding="utf-8"))
            metadata["seed"] = stare_meta["seed"]
            metadata["opakovani_vstupu"] = str(args.vstupy)
        else:
            preklepy, scenare = vytvor_vstupy(pg, finalni, inventar, args.seed)
        uloz(args.vystup / "vstupy_kvalita.json", preklepy)
        uloz(args.vystup / "vstupy_odezva.json", scenare)

        print("Měřím odezvu finální služby (9 variant, 120 požadavků na variantu).", flush=True)
        odezva = mer_odezvu(finalni, scenare, args.vystup)
        uloz(args.vystup / "souhrn_odezva.json", odezva)

        # Historický operátor <-> potřebuje pg_trgm. Tabulky i data zůstávají stejné.
        pg.sql("CREATE EXTENSION IF NOT EXISTS pg_trgm WITH SCHEMA public;", schema=False)
        metadata["pg_trgm"] = pg.sql("SELECT extversion FROM pg_extension WHERE extname='pg_trgm';")
        klienti["trigramy"] = pg.start_api("trigramy", stary, obraz)
        over_api(klienti, inventar, args.vystup)
        print(f"Měřím pořadí výsledků pro {len(preklepy)} překlepů.", flush=True)
        kvalita = mer_kvalitu(klienti, preklepy, args.vystup)
        uloz(args.vystup / "souhrn_kvalita.json", kvalita)
        napis_tabulky(args.vystup, odezva, kvalita)
        metadata["dokonceni"] = datetime.now().astimezone().isoformat()
        uloz(args.vystup / "prostredi.json", metadata)
    finally:
        for klient in set(klienti.values()):
            klient.spojeni.close()
        pg.zavri(args.vystup)
        if not args.api_obraz and obraz:
            subprocess.run(["docker", "image", "rm", obraz], stdout=subprocess.DEVNULL)


if __name__ == "__main__":
    main()
