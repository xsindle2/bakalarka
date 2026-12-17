# Výsledky měření pro 4.3

## Doba odezvy

| Scénář | Filtr vstupního typu | Požadavků | Medián (ms) | P95 (ms) |
|---|---|---:|---:|---:|
| Přesné hledání | bez filtru | 120 | 6,63 | 9,39 |
| Přesné hledání | ano | 120 | 6,76 | 9,96 |
| Přibližné hledání, limit 1 | bez filtru | 120 | 72,97 | 107,45 |
| Přibližné hledání, limit 1 | ano | 120 | 19,73 | 36,34 |
| Přibližné hledání, limit 2 | bez filtru | 120 | 89,01 | 125,80 |
| Přibližné hledání, limit 2 | ano | 120 | 19,68 | 38,62 |
| Převod IČO na kód obce | bez filtru | 120 | 6,81 | 10,12 |
| Převod IČO na kód obce | ano | 120 | 6,76 | 9,80 |
| Převod kódu obce na NUTS 3 | bez filtru | 120 | 6,63 | 9,04 |

Při přibližném hledání se oba limity měřily na stejných vstupech s jednou chybou. Srovnání ukazuje, jak se změní odezva stejného dotazu po povolení druhé opravy.

## Pořadí výsledku při překlepu

V každé buňce je počet výskytů zamýšleného kódu **na 1. místě / v prvních 5 přímých shodách**.

| Chyby | Filtr typu | Celkem | Tolerovaný zápis | Kolize | Tolerovaný zápis i kolize | Vstupy vyhodnocené přibližným hledáním | Trigramy | Damerau 1 | Damerau 2 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | bez filtru | 416 | 7 | 39 | 1 | 369 | 127 / 200 | 185 / 297 | 185 / 297 |
| 1 | ano | 416 | 8 | 10 | 0 | 398 | 184 / 250 | 246 / 349 | 246 / 349 |
| 2 | bez filtru | 416 | 0 | 38 | 0 | 378 | 40 / 81 | 0 / 0 | 63 / 122 |
| 2 | ano | 416 | 0 | 5 | 0 | 411 | 74 / 124 | 0 / 0 | 121 / 196 |

U PSČ se dvěma chybami bez filtru se zamýšlený kód objevil v první pětici v 1 ze 99 případů u Dameraua s limitem dvou oprav a v 2 ze 99 případů u trigramů.
