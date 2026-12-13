"""Čištění názvů územních jednotek od nadbytečných prefixů."""


def vycistit_nazev(nazev_s_typem: str) -> str:
    cisty_nazev = nazev_s_typem.strip()
    # U těchto obcí je „Město“ součástí oficiálního názvu.
    if cisty_nazev in ("Město Libavá", "Město Touškov", "Město Albrechtice"):
        return cisty_nazev

    predpony = ["Hlavní město ", "Statutární město ", "Město ", "Městys ", "Obec "]
    for p in predpony:
        if cisty_nazev.startswith(p):
            return cisty_nazev[len(p):]

    return cisty_nazev
