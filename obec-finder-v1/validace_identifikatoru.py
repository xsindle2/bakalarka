"""Kontrola zápisu identifikátorů bez připojení k databázi."""

import re
from typing import Dict, List, Literal, Optional, Tuple

from pydantic import BaseModel, StrictStr


TypIdentifikatoru = Literal[
    "ico", "zuj", "nuts3", "lau1", "ruian_kraj", "ruian_okres", "qcode",
    "geonames", "momc", "kod_cobce", "psc", "mesta_obce", "kod_ku",
    "csu_obec", "ruian_obec", "lau", "csu_kraj", "csu_okres",
]

TYPY_KODU_OBCE = ("csu_obec", "ruian_obec", "lau")
SESTIMISTNE_TYPY = (*TYPY_KODU_OBCE, "zuj", "momc", "kod_ku")
FORMAT_KODU_OBCE = (r"[0-9]{6}", "Kód obce musí obsahovat přesně 6 číslic.")

# Pravidla přesného vstupního zápisu.
FORMATY: Dict[str, Tuple[str, str]] = {
    "csu_obec": FORMAT_KODU_OBCE,
    "ruian_obec": FORMAT_KODU_OBCE,
    "lau": FORMAT_KODU_OBCE,
    "csu_kraj": (r"3[0-9]{3}", "Kód kraje ČSÚ musí mít 4 číslice a začínat číslicí 3."),
    "csu_okres": (r"4[0-9]{4}", "Kód okresu ČSÚ musí mít 5 číslic a začínat číslicí 4."),
    "kod_ku": (r"[0-9]{6}", "Kód katastrálního území musí obsahovat přesně 6 číslic; přijímají se i nuly na začátku."),
    "ico": (r"[0-9]{8}", "IČO musí obsahovat přesně 8 číslic včetně úvodních nul."),
    "zuj": (r"[0-9]{6}", "Kód ZÚJ musí obsahovat přesně 6 číslic."),
    "nuts3": (r"[Cc][Zz][0-9]{3}", "NUTS3 musí mít tvar CZ a 3 číslice."),
    "lau1": (r"[Cc][Zz][0-9]{3}[0-9A-Za-z]", "LAU1 musí mít tvar CZ, 3 číslice a číslici nebo písmeno."),
    "ruian_kraj": (r"[1-9][0-9]{0,2}", "Kód kraje v RÚIAN musí být kladné číslo s nejvýše 3 číslicemi po odstranění úvodních nul."),
    "ruian_okres": (r"[1-9][0-9]{0,3}", "Kód okresu v RÚIAN musí být kladné číslo s nejvýše 4 číslicemi po odstranění úvodních nul."),
    "qcode": (r"[Qq][1-9][0-9]*", "QCODE musí obsahovat Q a kladné celé číslo bez úvodních nul."),
    "geonames": (r"[1-9][0-9]*", "GEONAMES musí být kladné celé číslo bez úvodních nul; přijímají se i nuly na začátku."),
    "momc": (r"[0-9]{6}", "MOMC musí obsahovat přesně 6 číslic; přijímají se i nuly na začátku."),
    "kod_cobce": (
        r"[0-9]{6}|[1-9][0-9]{0,5}",
        "Kód části obce musí být kladné číslo s nejvýše 6 číslicemi po odstranění úvodních nul.",
    ),
    "psc": (r"[0-9]{3}[ \u00a0\u202f]?[0-9]{2}", "PSČ musí mít tvar 123 45 nebo 12345."),
    "mesta_obce": (r"[1-9][0-9]*", "MESTA_OBCE musí být kladné celé číslo."),
}


class VysledekValidace(BaseModel):
    type: str
    input_value: str
    format_valid: bool
    accepted: bool
    checksum_valid: Optional[bool] = None
    valid: bool
    errors: List[Dict[str, str]] = []


def normalizovat_sestimisty_kod(hodnota: str) -> str:
    """Z úplného šestimístného kódu odstraní nuly přidané před něj."""
    return hodnota[-6:] if re.fullmatch(r"0+[0-9]{6}", hodnota) else hodnota


def normalizovat_zapis(typ: str, hodnota: str) -> Tuple[Optional[str], bool]:
    """Vrátí hodnotu v databázovém zápisu a příznak plně platného formátu."""
    vstup = hodnota.strip()
    vzor, _ = FORMATY[typ]
    if re.fullmatch(vzor, vstup):
        if typ == "psc":
            return vstup[:3] + vstup[-2:], True
        if typ == "kod_cobce":
            kod = vstup.lstrip("0")
            if not kod:
                return None, False
            return kod, True
        return vstup.upper(), True

    if typ == "ico" and re.fullmatch(r"[0-9]{1,7}|0+[0-9]{8}", vstup):
        return vstup[-8:].zfill(8), False
    if typ in SESTIMISTNE_TYPY:
        upravena = normalizovat_sestimisty_kod(vstup)
        if upravena != vstup:
            return upravena, False
    if typ in ("csu_kraj", "csu_okres", "kod_cobce", "mesta_obce", "ruian_kraj", "ruian_okres", "geonames"):
        upravena = vstup.lstrip("0")
        if re.fullmatch(vzor, upravena):
            return upravena, False
    return None, False


def typ_v_databazi(typ: str) -> str:
    """Přeloží veřejný název typu na označení uložené v ids."""
    return "KOD_OBCE" if typ in TYPY_KODU_OBCE else typ.upper()


def pripravit_presne_kandidaty(
    hodnota: str, zadany_typ: Optional[TypIdentifikatoru] = None,
) -> List[Tuple[str, str, bool]]:
    """Vrátí typ, databázovou hodnotu a příznak správného vstupního zápisu."""
    if zadany_typ:
        typy = (zadany_typ,)
    else:
        # ČSÚ, RÚIAN a LAU sdílejí stejný zápis i databázový typ KOD_OBCE.
        typy = tuple(
            typ for typ in FORMATY
            if typ not in TYPY_KODU_OBCE or typ == "csu_obec"
        )

    kandidati: List[Tuple[str, str, bool]] = []
    for typ in typy:
        normalizovano, spravny_format = normalizovat_zapis(typ, hodnota)
        if normalizovano is not None:
            kandidati.append((typ_v_databazi(typ), normalizovano, spravny_format))

    return kandidati


def overit_identifikator(typ: TypIdentifikatoru, hodnota: str) -> VysledekValidace:
    """Ověří zápis, u IČO i kontrolní číslici; valid nevyjadřuje existenci."""
    upravena, format_valid = normalizovat_zapis(typ, hodnota)
    accepted = upravena is not None
    vysledek = VysledekValidace(
        type=typ, input_value=hodnota, format_valid=format_valid,
        accepted=accepted, valid=accepted,
    )
    if upravena is None:
        _, popis = FORMATY[typ]
        vysledek.errors.append({"code": "invalid_format", "message": popis})
        return vysledek

    if typ == "ico":
        # Váhy 8 až 2 a modulo 11 odhalují překlep i u správné délky IČO
        soucet = sum(int(cislice) * vaha for cislice, vaha in zip(upravena[:7], range(8, 1, -1)))
        kontrolni_cislice = (11 - soucet % 11) % 10
        vysledek.checksum_valid = int(upravena[-1]) == kontrolni_cislice
        vysledek.valid = vysledek.checksum_valid
        if not vysledek.checksum_valid:
            vysledek.errors.append({"code": "invalid_checksum", "message": "Kontrolní číslice IČO neodpovídá."})
    return vysledek
