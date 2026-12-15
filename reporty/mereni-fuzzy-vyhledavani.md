# Měření rychlosti přibližného vyhledávání identifikátorů

Měření z 1. prosince 2026 slouží jako podklad pro volbu algoritmu ve službě pro mapování identifikátorů obcí. `/search` nabízí **jednu opravu podle Damerauovy–Levenshteinovy vzdálenosti jako výchozí režim a dvě opravy jako volbu klienta**. Oba režimy teď počítají vzdálenost přímo nad uloženými kódy omezenými délkou a případně typem. V prvním návrhu se pro jednu opravu používalo generování variant a dohledání přes B-tree index. Dopad sjednocení na přímý výpočet zachycuje páté měření. Výchozí aplikace na revizi `493f530` používá trigramy.

## Podmínky měření

- Použila se dočasná databáze PostgreSQL 15.17 v Dockeru, naplněná běžným importem z přijatých CSV. Tabulka `ids` obsahovala **90 225 přiřazení identifikátorů**. Po importu proběhlo `ANALYZE` tabulek `ids` a `geo_locations`.
- Všechny fuzzy dotazy měly limit pěti výsledků a zachovávaly prioritu typu jako druhé kritérium po vzdálenosti. Scénáře byly s filtrem typu identifikátoru i bez něj. Filtr územní jednotky se v měření nepoužíval.
- Jednotlivé série rozlišují čas vykonání SQL z `EXPLAIN ANALYZE` a čas měřený z Pythonu. Druhý údaj zahrnuje komunikaci s databází, načtení řádků a případné generování variant nebo výpočet vzdálenosti. Měření se týká fuzzy větve před přidáním předků. Doba celého HTTP požadavku, souběžná zátěž a studený start jsou samostatné otázky.

## 1. Plány současných SQL dotazů

Následující hodnoty jsou jednotlivé časy vykonání SQL v milisekundách. Kontrolní převod IČO `00300535` vrátil kód okresu Opava `3806`.

| Dotaz | Čas | Pozorovaný plán |
|---|---:|---|
| Přesné hledání `505927` bez filtru typu | 0,100 ms | B-tree nad `ids.value` |
| Fuzzy hledání `505927x` bez filtru typu | 101,155 ms | Sekvenční čtení, spojení a řazení |
| Fuzzy hledání `505927x` s filtrem `lau` | 13,422 ms | Sekvenční čtení, spojení a řazení |
| Převod Opavy, přesná vstupní shoda | 0,058 ms | B-tree nad `ids.value` |
| Převod Opavy, předek a cílový kód | 0,149 ms | GiST nad `ltree_path` a index vytvořený z `UNIQUE (location_pk, type, value)` |

Po zkušebním přidání trigramového GiST indexu nad `ids.value` trvalo přesné hledání 2,027 ms a plán vybral přidaný GiST. Fuzzy dotaz zůstal u sekvenčního čtení a řazení. Trval 100,628 ms bez filtru a 13,325 ms s filtrem `lau`. Samotné přidání GiST v tomto pokusu fuzzy dotaz nezrychlilo.

Současný GIN index podporuje například výběr podle trigramového predikátu podobnosti. Řazení podle operátoru vzdálenosti `<->` může v jednoduchém dotazu obsloužit GiST. V aplikaci do volby plánu vstupuje také spojení s územními jednotkami a další kritéria řazení. [Dokumentace PostgreSQL k pg_trgm](https://www.postgresql.org/docs/15/pgtrgm.html#PGTRGM-INDEX)

## 2. Trigramy a běžná Levenshteinova vzdálenost

Mediány 11 vykonání SQL po dvou zahřívacích opakováních. Běžný Levenshtein řadil všechny kandidáty podle počtu oprav. Omezená varianta použila `levenshtein_less_equal` a před řazením vyřadila kódy vzdálené více než jednu opravu. [Dokumentace PostgreSQL k Levenshteinově vzdálenosti](https://www.postgresql.org/docs/15/fuzzystrmatch.html#FUZZYSTRMATCH-LEVENSHTEIN)

| Vstup | Filtr | Trigramy | Levenshtein | Levenshtein do 1 opravy |
|---|---|---:|---:|---:|
| `505927x` | žádný | 91,42 ms | 39,35 ms | 9,67 ms |
| `505927x` | `lau` | 14,16 ms | 10,34 ms | 8,42 ms |
| `74601x` | žádný | 95,22 ms | 39,34 ms | 11,30 ms |
| `74601x` | `psc` | 26,26 ms | 15,25 ms | 7,62 ms |

U `505927x` nechal limit jedné opravy jen kód `505927`. U `74601x` bez filtru měly PSČ `74601` i kód katastrálního území `746011` vzdálenost jedna. Podle stávající priority vyhrálo katastrální území. Trigramy v tomto případě řadily zamýšlené PSČ první. Volba metriky tedy ovlivňuje vedle času také to, co uživatel uvidí jako první.

## 3. Jedna oprava včetně prohození sousedních znaků

Damerauova–Levenshteinova vzdálenost počítá vložení, smazání, nahrazení a prohození dvou sousedních znaků. Převod `505297` na `505927` znamená jednu opravu. U běžného Levenshteina vyžaduje dvě. Pro limit jedné opravy stačí vygenerovat kandidáty dosažitelné jednou z těchto operací a dohledat je přesnou shodou. [Damerauův článek z roku 1964](https://doi.org/10.1145/363958.363994)

Mediány 11 opakování po dvou zahřívacích průchodech. Časy jsou měřené z Pythonu a u Damerauovy varianty zahrnují i vytvoření všech variant. Použitá abeceda byla `0–9` a `A–Z`. Všech 90 225 uložených hodnot do ní spadalo. PostgreSQL v každém z těchto scénářů vybral B-tree index nad `ids.value`.

| Vstup | Filtr | Počet variant | Trigramy | Levenshtein do 1 opravy | Damerau do 1 opravy |
|---|---|---:|---:|---:|---:|
| `505927x` | žádný | 541 | 80,001 ms | 9,044 ms | 4,940 ms |
| `505927x` | `lau` | 541 | 10,885 ms | 6,345 ms | 2,307 ms |
| `505297` | žádný | 467 | 79,249 ms | 10,255 ms | 4,907 ms |
| `505297` | `lau` | 467 | 14,496 ms | 7,890 ms | 2,414 ms |
| `74601x` | žádný | 469 | 102,987 ms | 12,610 ms | 5,958 ms |
| `74601x` | `psc` | 469 | 32,564 ms | 10,658 ms | 2,636 ms |

Pro `505297` nabídla Damerauova varianta zamýšlený kód `505927` na druhém místě s filtrem i bez něj. Trigramy ho v první pětici neměly a Levenshtein s limitem jedné opravy ho vyřadil. U vstupu `74601x` bez filtru bylo zamýšlené PSČ první u trigramů a druhé u obou variant založených na počtu oprav. U ostatních uvedených scénářů se cílový kód objevil první ve všech třech metodách.

## 4. Jedna versus dvě opravy

Pro dvě opravy se zkoušelo generování druhé sady variant a přímý výpočet pomocí RapidFuzz 3.9.7. Přímý výpočet použil `score_cutoff=2` a načítal pouze kódy, jejichž délka se od vstupu lišila nejvýše o dva znaky, případně omezil typ. Stejnou hodnotu přiřazenou více jednotkám stačilo vyhodnotit jednou v rámci dotazu. Obě metody se dvěma opravami v osmi časových scénářích vrátily shodné řádky ve shodném pořadí. [Dokumentace RapidFuzz](https://rapidfuzz.github.io/RapidFuzz/Usage/distance/DamerauLevenshtein.html)

Čas v milisekundách je medián pěti opakování po dvou zahřívacích průchodech. Měření z Pythonu zahrnuje načtení výsledků i práci s kandidáty. Poslední dva řádky slouží jako kontrola vstupu se třemi chybami vůči IČO `00300535`.

| Vstup | Filtr | Oprav k cíli | Variant do 2 oprav | Trigramy | Damerau do 1 přes index | Damerau do 2 přímo | Damerau do 2 generováním |
|---|---|---:|---:|---:|---:|---:|---:|
| `505297` | žádný | 1 | 100 606 | 86,44 | 5,18 | 72,29 | 347,51 |
| `505297` | `lau` | 1 | 100 606 | 11,47 | 2,20 | 10,81 | 322,39 |
| `505297X` | žádný | 2 | 135 270 | 83,58 | 5,06 | 61,15 | 428,27 |
| `505297X` | `lau` | 2 | 135 270 | 11,77 | 2,57 | 10,77 | 427,41 |
| `7460XY` | žádný | 2 | 100 679 | 78,99 | 4,60 | 62,70 | 315,48 |
| `7460XY` | `psc` | 2 | 100 679 | 26,23 | 2,18 | 27,17 | 316,38 |
| `00305X3Y` | žádný | 3 | 172 896 | 69,59 | 10,74 | 58,40 | 645,14 |
| `00305X3Y` | `ico` | 3 | 172 896 | 12,52 | 10,65 | 10,33 | 651,11 |

U `505297X` našly dvě opravy zamýšlený kód `505927` na druhém místě s filtrem i bez něj. Trigramy a limit jedné opravy ho v první pětici neměly. U `7460XY` řadily trigramy zamýšlené PSČ `74601` první s filtrem i bez něj. Dvě opravy ho řadily první s filtrem `psc`, bez filtru se do první pětice nevešlo. U kontrolního vstupu se třemi chybami se zamýšlené IČO neobjevilo v první pětici žádné metody.

### Pořadí zamýšleného kódu

Použila se dvojice skutečných kódů pro každý ze čtyř typů. Pro `lau` kódy `505927` a `554782`, pro `psc` kódy `74601` a `11000`, pro `nuts3` kódy `CZ080` a `CZ010` a pro `ico` kódy `00300535` a `00064581`. Pro každý kód vznikly čtyři vstupy s jednou chybou a dva vstupy se dvěma chybami. Jedna chyba zahrnovala nahrazení, smazání, přidání a prohození. Dvě chyby zahrnovaly dvě nahrazení nebo kombinaci prohození s přidaným znakem.

Každý vstup se hledal s filtrem typu i bez něj. Tři z 96 kombinací měly přesnou shodu po normalizaci, a proto se do posouzení fuzzy větve nezařadily. Za úspěch se počítal návrat zamýšlené hodnoty se správným typem identifikátoru. Sloupce uvádějí počet výskytů **na prvním místě / v první pětici** před přidáním předků.

| Scénář | Počet vstupů | Trigramy | Damerau do 1 opravy | Damerau do 2 oprav |
|---|---:|---:|---:|---:|
| 1 chyba, bez filtru typu | 30 | 27 / 27 | 23 / 26 | 23 / 26 |
| 1 chyba, s filtrem typu | 31 | 28 / 28 | 26 / 28 | 26 / 28 |
| 2 chyby, bez filtru typu | 16 | 3 / 4 | 0 / 0 | 10 / 11 |
| 2 chyby, s filtrem typu | 16 | 3 / 5 | 0 / 0 | 10 / 11 |

Pro jednu chybu měly trigramy zamýšlený kód první v 55 z 61 scénářů, Damerau v 49 z 61. V první pětici šlo o 55 a 54 případů. Pro dvě chyby měl Damerau s limitem dvou oprav zamýšlený kód první ve 20 z 32 scénářů a v první pětici ve 22 z 32. U trigramů to bylo 6 z 32 a 9 z 32. Výsledky vycházejí z malého souboru uměle vytvořených překlepů.

## Původní rozhodnutí pro návrh vyhledávání

1. **Výchozí limit jedna oprava.** Pro krátké kódy se dá výsledek vysvětlit konkrétní záměnou, doplněním, smazáním nebo prohozením znaku. Generování variant a jejich přesné dohledání využívá existující index. Měření ukázalo krátkou odezvu a podobnou úspěšnost v první pětici pro vstupy s jednou chybou. Trigramy v tomtéž vzorku častěji zařadily zamýšlený kód první.
2. **Dvě opravy na výslovnou volbu klienta.** Druhá oprava výrazně zlepšila pokrytí testovaných vstupů se dvěma chybami. Přímý výpočet se v časových scénářích pohyboval přibližně mezi 10 a 72 ms. Generování všech variant do dvou oprav přidalo řádově stovky milisekund.
3. **Pořadí podle počtu oprav a priority typu.** Přesná shoda se zkouší jako první. Mezi přibližnými kandidáty má přednost menší počet oprav a při shodě rozhoduje priorita typu. Znalost typu omezuje počet kandidátů a pomáhá u případů, kdy stejný překlep může odkazovat na kódy z různých číselníků. `/convert` používá výhradně přesné shody.
4. **Vyjádřit výsledek počtem oprav.** Současný `min_similarity` a procenta v odpovědi vycházejí z trigramů. Při zavedení editovací vzdálenosti je potřeba dohodnout, jak API zpřístupní maximální počet oprav a jak uvede vzdálenost výsledku.

Pro kapitolu 3 je podstatný zvolený postup a důvod volby. Do kapitoly 4 patří ověření doby odezvy celého API a vyhodnocení na širší sadě překlepů. Pro praktické ověření je důležité sledovat čas i četnost zamýšleného kódu na prvním místě a v první pětici.

## 5. Sjednocení implementace na přímý výpočet

Pro jednodušší implementaci se oba režimy sjednotily na přímý výpočet. PostgreSQL nejprve vybere kódy podle délky a zadaných filtrů. Délka kódu se smí od vstupu lišit nejvýše o `max_edits`. RapidFuzz pak spočítá vzdálenost a Python vybere výsledky podle počtu oprav a priority typu. Tento postup pokrývá stejným způsobem i kódy se znaky mimo abecedu původního generátoru.

Srovnání obou implementací proběhlo nad stejným čistým importem s 90 225 přiřazeními. Včetně práce v Pythonu a čekání na databázi jde o mediány sedmi opakování po dvou zahřívacích průchodech. Obě implementace v uvedených scénářích vrátily shodný výsledek.

| Vstup | Filtr | `max_edits` | Před sjednocením | Po sjednocení |
|---|---|---:|---:|---:|
| `505297` | žádný | 1 | 20,59 ms | 63,08 ms |
| `505297` | `lau` | 1 | 1,90 ms | 11,78 ms |
| `74601x` | žádný | 1 | 20,00 ms | 63,05 ms |
| `74601x` | `psc` | 1 | 1,93 ms | 26,72 ms |
| `505297X` | žádný | 2 | 74,10 ms | 73,51 ms |
| `505297X` | `lau` | 2 | 11,78 ms | 11,82 ms |

Přímý výpočet při jedné opravě zvýšil dobu fuzzy hledání, protože místo indexovaného výběru vygenerovaných variant porovnává uložené kódy z předvýběru. U dvou oprav už předchozí implementace používala přímý výpočet a naměřené časy jsou prakticky stejné.

## 6. Srovnání celého HTTP požadavku s trigramy

Původní `/search` z revize `493f530` a současný `/search` s přímým výpočtem běžely ve stejném Docker prostředí a střídavě obsluhovaly požadavky nad stejnou databází PostgreSQL 15.17 s 90 225 přiřazeními. Testovací schéma obsahovalo také původní trigramový GIN index. Obě verze používaly výchozí limit pěti fuzzy kandidátů a přidávaly předky. Ve sloupcích s časy je medián a v závorce 95. percentil v milisekundách. Každý scénář má 21 měřených požadavků na variantu po třech zahřívacích opakováních.

| Vstup | Filtr | `max_edits` | Trigramy | Přímý Damerau | Položek v odpovědi, trigramy / Damerau |
|---|---|---:|---:|---:|---:|
| `505927` (přesná shoda) | `lau` | 1 | 3,53 (3,69) | 3,51 (3,90) | 3 / 3 |
| `505297` | žádný | 1 | 83,72 (88,32) | 69,57 (71,26) | 16 / 9 |
| `505297` | `lau` | 1 | 15,90 (16,07) | 16,40 (16,57) | 15 / 6 |
| `505927x` | žádný | 1 | 87,73 (89,83) | 60,56 (68,87) | 16 / 3 |
| `505927x` | `lau` | 1 | 16,57 (18,29) | 16,31 (17,60) | 15 / 3 |
| `74601x` | žádný | 1 | 84,27 (86,35) | 71,53 (74,04) | 7 / 10 |
| `74601x` | `psc` | 1 | 32,39 (37,46) | 33,21 (35,53) | 7 / 7 |
| `CZ08x` | `nuts3` | 1 | 8,43 (8,90) | 5,16 (6,43) | 5 / 1 |
| `0030053x` | `ico` | 1 | 17,94 (18,89) | 17,04 (18,59) | 15 / 3 |
| `505297x` | žádný | 2 | 87,38 (89,06) | 81,63 (83,67) | 16 / 15 |
| `505297x` | `lau` | 2 | 15,89 (16,39) | 16,17 (16,37) | 15 / 9 |
| `7460xy` | žádný | 2 | 82,85 (84,52) | 82,47 (84,68) | 7 / 20 |
| `7460xy` | `psc` | 2 | 31,32 (32,37) | 32,21 (34,67) | 7 / 7 |

Při jedné opravě bez filtru typu měl přímý výpočet ve třech měřených případech medián nižší přibližně o 15–31 %. S filtrem typu byly rozdíly většinou malé a pořadí metod se měnilo podle vstupu. Pro dvě opravy byly časy v tomto vzorku blízko trigramům. Rozdíly v počtech vrácených položek jsou součástí srovnání celých endpointů. Měření popisuje lokální odezvu s jedním klientem a zahřátou databází.

## Jádro měřených variant

Následují zkrácené ukázky měřeného postupu. Původní porovnání používalo trigramovou funkci z revize `493f530`, stejnou prioritu typu a limit pěti výsledků.

~~~python
from string import ascii_uppercase, digits


ABECEDA = digits + ascii_uppercase


def varianty_jedne_opravy(hodnota: str) -> set[str]:
    varianty = set()
    for i, znak in enumerate(hodnota):
        pred, po = hodnota[:i], hodnota[i + 1:]
        varianty.add(pred + po)
        varianty.update(pred + novy + po for novy in ABECEDA if novy != znak)
        if i + 1 < len(hodnota) and znak != hodnota[i + 1]:
            varianty.add(pred + hodnota[i + 1] + znak + hodnota[i + 2:])
    for i in range(len(hodnota) + 1):
        pred, po = hodnota[:i], hodnota[i:]
        varianty.update(pred + novy + po for novy in ABECEDA)
    return varianty
~~~

Pro jednu opravu předá Python tyto hodnoty do podmínky `i.value = ANY(%s)` nebo ekvivalentní `i.value IN %s`. Pro generování do dvou oprav se tatáž funkce zavolá i pro každou variantu první sady. Obě sady se sjednotí, původní vstup se vyřadí a při řazení se upřednostní kandidáti z první sady.

Přímá varianta pro dvě opravy používá podmínku `char_length(i.value) BETWEEN %s AND %s` s mezemi odvozenými od délky vstupu. Pro každou unikátní hodnotu vypočte `DamerauLevenshtein.distance(vstup, kod, score_cutoff=2)` a ponechá vzdálenosti jedna a dvě. V časovém měření se výpočet opakoval s načtením kandidátů z databáze.
