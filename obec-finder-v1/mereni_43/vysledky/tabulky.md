# Výsledky měření pro 4.3

## Doba odezvy

| Scénář | Filtr vstupního typu | Požadavků | Medián (ms) | P95 (ms) |
|---|---|---:|---:|---:|
| Přesné hledání | bez filtru | 120 | 6,31 | 7,97 |
| Přesné hledání | ano | 120 | 6,32 | 7,91 |
| Přibližné hledání, limit 1 | bez filtru | 120 | 71,86 | 96,28 |
| Přibližné hledání, limit 1 | ano | 120 | 19,28 | 35,56 |
| Přibližné hledání, limit 2 | bez filtru | 120 | 87,11 | 115,82 |
| Přibližné hledání, limit 2 | ano | 120 | 19,63 | 36,54 |
| Převod IČO na kód obce | bez filtru | 120 | 6,29 | 7,32 |
| Převod IČO na kód obce | ano | 120 | 6,28 | 7,31 |
| Převod kódu obce na NUTS 3 | bez filtru | 120 | 6,20 | 7,06 |

Při přibližném hledání se oba limity měřily na stejných vstupech s jednou chybou. Srovnání ukazuje, jak se změní odezva stejného dotazu po povolení druhé opravy.

## Pořadí výsledku při překlepu

V každé buňce je počet výskytů zamýšleného kódu **na 1. místě / v prvních 5 přímých shodách**.

| Chyby | Filtr typu | Celkem | Tolerovaný zápis | Kolize | Tolerovaný zápis i kolize | Vstupy vyhodnocené přibližným hledáním | Trigramy | Damerau 1 | Damerau 2 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | bez filtru | 416 | 7 | 39 | 1 | 369 | 125 / 196 | 185 / 299 | 185 / 299 |
| 1 | ano | 416 | 8 | 13 | 0 | 395 | 182 / 256 | 239 / 352 | 239 / 352 |
| 2 | bez filtru | 416 | 0 | 37 | 0 | 379 | 41 / 81 | 0 / 0 | 63 / 122 |
| 2 | ano | 416 | 0 | 4 | 0 | 412 | 73 / 123 | 0 / 0 | 118 / 190 |

U PSČ se dvěma chybami bez filtru se zamýšlený kód objevil v první pětici v 1 ze 100 případů u Dameraua s limitem dvou oprav a v 2 ze 100 případů u trigramů.
