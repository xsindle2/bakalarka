"""Výběr kódů, tvorba překlepů a příprava HTTP dotazů pro měření 4.3."""

from collections import defaultdict
from itertools import chain
import json
from random import Random
from string import ascii_uppercase, digits
from typing import Iterator

from prostredi import Klient, Prostredi, hledani, kontrola

TYPY = {"KOD_OBCE": "lau", "ICO": "ico", "PSC": "psc", "NUTS3": "nuts3"}
CHYBY = ("vlozeni", "vynechani", "zamena", "prohozeni")
POCET = 120
KONVERZE_SQL = """
SELECT DISTINCT zdroj.value AS kod, obec.nazev AS obec, obce.value AS kod_obce,
                kraj.nazev AS kraj, regionu.value AS nuts3
FROM geo_locations obec
JOIN ids obce ON obce.location_pk = obec.pk_id AND obce.type = 'KOD_OBCE'
JOIN ids zdroj ON zdroj.location_pk = obec.pk_id AND zdroj.type = 'ICO'
JOIN geo_locations kraj ON kraj.typ = 'KRAJ' AND kraj.ltree_path @> obec.ltree_path
JOIN ids regionu ON regionu.location_pk = kraj.pk_id AND regionu.type = 'NUTS3'
WHERE obec.typ = 'OBEC'
ORDER BY kod, kod_obce;
"""
Inventar = dict[str, list[str]]


def mutace(kod: str, operace: str, abeceda: str) -> Iterator[str]:
    if operace == "vlozeni":
        for i in range(len(kod) + 1):
            for znak in abeceda + (" " if 0 < i < len(kod) else ""):
                yield kod[:i] + znak + kod[i:]
    elif operace == "vynechani":
        for i in range(len(kod)):
            yield kod[:i] + kod[i + 1:]
    elif operace == "zamena":
        for i in range(len(kod)):
            for znak in abeceda:
                if kod[i] != znak:
                    yield kod[:i] + znak + kod[i + 1:]
    elif operace == "prohozeni":
        for i in range(len(kod) - 1):
            if kod[i] != kod[i + 1]:
                yield kod[:i] + kod[i + 1] + kod[i] + kod[i + 2:]


def vzorek_preklepu(inventar: Inventar, rng: Random) -> list[dict]:
    pripady = []
    for typ, kody in inventar.items():
        abeceda = digits + ascii_uppercase if typ == "NUTS3" else digits
        for kod in rng.sample(kody, min(30, len(kody))):
            jednoduchy = {op: sorted(set(mutace(kod, op, abeceda))) for op in CHYBY}
            vzdalenost_1 = set(chain.from_iterable(jednoduchy.values()))
            pouzite = {kod}
            for pocet_chyb in (1, 2):
                druhe_operace = rng.sample(CHYBY, len(CHYBY))
                for op, druha in zip(CHYBY, druhe_operace):
                    if pocet_chyb == 1:
                        mezikod = None
                        operace = [op]
                        upraveny = rng.choice(sorted(set(jednoduchy[op]) - pouzite))
                    else:
                        operace = [op, druha]
                        prvni_kroky = rng.sample(jednoduchy[op], len(jednoduchy[op]))
                        for mezikod in prvni_kroky:
                            moznosti = set(mutace(mezikod, druha, abeceda))
                            moznosti = {v for v in moznosti if v == v.strip()}
                            moznosti -= vzdalenost_1 | pouzite
                            if moznosti:
                                upraveny = rng.choice(sorted(moznosti))
                                break
                        else:
                            raise RuntimeError(f"Nelze vytvořit dvě chyby pro {kod}, {operace}.")
                    pouzite.add(upraveny)
                    pripady.append({
                        "id": len(pripady) + 1, "typ": typ, "kod": kod, "vstup": upraveny,
                        "chyby": pocet_chyb, "operace": operace, "mezivysledek": mezikod,
                    })
    rng.shuffle(pripady)
    return pripady


def priprav_odezvu(klient: Klient, inventar: Inventar, prevody: list[dict],
                   preklepy: list[dict], rng: Random) -> dict:
    scenare: dict[str, list[dict]] = defaultdict(list)

    def pridej(nazev: str, http: tuple[str, dict], stav: str, ocekavano: dict) -> None:
        cesta, params = http
        scenare[nazev].append(dict(cesta=cesta, parametry=params, stav=stav, cil=ocekavano))

    for typ, kody in inventar.items():
        for kod in rng.sample(kody, {"KOD_OBCE": 36, "ICO": 35, "PSC": 35, "NUTS3": 14}[typ]):
            for filtr in (False, True):
                pridej(f"search_presne_{int(filtr)}", hledani(kod, TYPY[typ] if filtr else None),
                       "exact_match", {"typ": typ, "kod": kod})

        vhodne = []
        zkusene = set()
        for pripad in preklepy:
            vstup = pripad["vstup"]
            if pripad["typ"] != typ or pripad["chyby"] != 1 or vstup in zkusene:
                continue
            zkusene.add(vstup)
            http, telo, _, _ = klient.get(*hledani(vstup, None, fuzzy="false", include_parents="false"))
            if http == 404 and telo == {"detail": "Přesná shoda nenalezena."}:
                vhodne.append(pripad)
            else:
                kontrola(http == 200 and telo["status"] == "exact_match", (http, telo))
            if len(vhodne) == 30:
                break
        kontrola(len(vhodne) == 30, (typ, len(vhodne)))
        for pripad in vhodne:
            for limit in (1, 2):
                for filtr in (False, True):
                    pridej(f"search_fuzzy{limit}_{int(filtr)}",
                           hledani(pripad["vstup"], TYPY[typ] if filtr else None, max_edits=limit,
                                   fuzzy_limit=5, include_parents="true"),
                           "fuzzy_match", {k: pripad[k] for k in ("typ", "kod", "id")})

    for radek in rng.sample(prevody, POCET):
        for filtr in (False, True):
            params = {"value": radek["kod"], "target_type": "ruian_obec"}
            if filtr:
                params["source_type"] = "ico"
            cil = dict(source_name=radek["obec"], source_unit_type="OBEC", target_name=radek["obec"],
                       target_unit_type="OBEC", target_code=radek["kod_obce"])
            pridej(f"convert_obec_{int(filtr)}", ("/convert", params), "converted", cil)
    for radek in rng.sample(prevody, POCET):
        cil = dict(source_name=radek["obec"], source_unit_type="OBEC", target_name=radek["kraj"],
                   target_unit_type="KRAJ", target_code=radek["nuts3"])
        pridej("convert_kraj_0", ("/convert", {"value": radek["kod_obce"], "target_type": "nuts3"}),
               "converted", cil)

    # Promíchat vstupy společně pro párové varianty téhož scénáře.
    for prefix in ("search_presne", "search_fuzzy", "convert_obec", "convert_kraj"):
        poradi = rng.sample(range(POCET), POCET)
        for nazev in scenare:
            if nazev.startswith(prefix):
                scenare[nazev] = [scenare[nazev][i] for i in poradi]
    return dict(scenare)


def nacti_inventar(pg: Prostredi) -> Inventar:
    # Sdílená přiřazení PSČ se vzorkují jednou. Řazení zajišťuje opakovatelnost výběru.
    return {
        typ: pg.sql(f"SELECT DISTINCT value FROM ids WHERE type = '{typ}' ORDER BY value;").splitlines()
        for typ in TYPY
    }


def vytvor_vstupy(pg: Prostredi, klient: Klient, inventar: Inventar, seed: int) -> tuple[list[dict], dict]:
    rng = Random(seed)
    sql = KONVERZE_SQL.strip().rstrip(";")
    prevody = [json.loads(radek) for radek in pg.sql(f"SELECT row_to_json(r) FROM ({sql}) r;").splitlines()]
    preklepy = vzorek_preklepu(inventar, rng)
    return preklepy, priprav_odezvu(klient, inventar, prevody, preklepy, rng)
