# Měření pro podkapitolu 4.3

[Výsledné tabulky](vysledky/tabulky.md) vycházejí ze dvou samostatných experimentů.

## Spuštění

Rozbalte přílohu a spusťte příkaz ze složky, která obsahuje `uzemni-identifikatory/`. Klient potřebuje Python 3.9 nebo novější a běžící Docker. Výstupní adresář musí být nový.

```sh
python3 uzemni-identifikatory/mereni_43/mereni.py --vystup /tmp/mereni-43-novy-beh
```

Skript spustí finální službu ze složky `uzemni-identifikatory/` a trigramovou službu z přiložené složky `mereni_43/trigramy/`. Ta obsahuje zdrojové soubory potřebné ke spuštění historické revize `493f530` nad databází naplněnou finální službou. Obě složky se do kontejnerů připojí jen pro čtení. Skript sestaví společný obraz podle [Dockerfile měření](Dockerfile) s [připnutými závislostmi](requirements-mereni.txt). Existující obraz lze použít přes `--api-obraz NAZEV_OBRAZU`. Výchozí obraz PostgreSQL je `postgres:15` a lze ho změnit přes `--pg-obraz`.

Skript vytvoří vlastní síť, databázový kontejner a webové kontejnery s dynamickými porty na `127.0.0.1`. Finální služba běžným startem naplní prázdnou databázi z dodaných CSV. Potom skript provede `ANALYZE`. Po skončení uklidí vlastní kontejnery, síť a sestavený obraz. Pro nový vzorek lze volit `--seed`.

### Opakování uloženého běhu

Uložený běh ze 17. prosince 2026 porovnával revizi `6bc6680` s trigramovou revizí `493f530`. Obě pracovaly s databází naplněnou z dodaných CSV včetně `psc_ruian.csv`. V Docker Desktop na Apple M2 běžel Python 3.9.25 a PostgreSQL 15.17. Import obsahoval 34 671 územních jednotek a 90 091 přiřazení identifikátorů. Velikost databáze před experimentem s odezvou byla 30 891 367 B.

Volba `--vstupy` převezme uložené dotazy a zkontroluje otisky CSV. Po změně zdrojových CSV spusťte nový běh bez této volby. Skript vytvoří a uloží novou sadu dotazů. Příkaz k opakování funguje přímo z rozbalené přílohy bez Gitu.

```sh
python3 uzemni-identifikatory/mereni_43/mereni.py --vystup /tmp/mereni-43-opakovani \
  --vstupy uzemni-identifikatory/mereni_43/vysledky \
  --pg-obraz postgres:15.17-trixie@sha256:32016c79bea24c14917660106bc23a03341d94b9983aeb41f4130b4f3fbd6dd0
```

Příkaz používá stejný obraz PostgreSQL jako uložený běh. Nově naměřené časy závisejí na prostředí, včetně hardwaru a zatížení hostitele.

## Doba odezvy

Jeden klient na hostiteli posílá požadavky postupně přes HTTP/1.1 s opakovaným použitím spojení, pokud je server ponechá otevřené. Čas zahrnuje volání `request()`, čekání na odpověď a načtení celého těla. Dekódování JSON a kontrola odpovědi probíhají po měření. Devět variant se střídá v náhodném pořadí v každém kole. Každá má 12 zahřívacích a 120 měřených požadavků. P95 je 114. hodnota ze 120 vzestupně seřazených časů (metoda nejbližšího vyššího pořadí).

- Přesné scénáře používají 36 kódů obcí, 35 IČO, 35 PSČ a 14 NUTS 3. Oba dotazy pro daný vstup musí vrátit zamýšlený typ a kód v přímé shodě.
- Čtyři přibližné scénáře používají stejných 120 různých dvojic vstup a zamýšlený typ v poměru 30 na každý typ. Vybrané překlepy mají jednu editační chybu a už před měřením u nich dotaz s `fuzzy=false` bez typového filtru končí bez přesné shody. Měřené požadavky musí vrátit `fuzzy_match`, nejvýše pět přímých shod a skóre v mezích nastaveného limitu. Výstup zahrnuje i předky.
- Převody vycházejí z vazeb v importovaných tabulkách. U IČO → kód obce se testují stejné vstupy s parametrem `source_type=ico` i bez něj. U převodů kód obce → NUTS 3 se zkouší vstup bez parametru `source_type`. Kontroluje se stav `converted` a očekávaná dvojice zdrojové a cílové jednotky s cílovým kódem.

## Kvalita přibližného vyhledávání

Vzorek tvoří 30 různých hodnot každého z typů kód obce, IČO a PSČ a všech 14 kódů NUTS 3. Pro každý kód vznikají čtyři vstupy s jednou chybou a čtyři se dvěma chybami. První operace je v každé skupině právě jednou vložení, vynechání, záměna a prohození sousedních znaků. U dvou chyb se v náhodném pořadí využijí všechny čtyři operace i pro druhý krok. Výstup s dvěma chybami nesmí být původní hodnotou ani výsledkem jediného kroku. Při vložení a záměně číselných kódů se používají číslice, u NUTS 3 také velká písmena. Vkládání dovoluje i vnitřní mezeru. Pořadí výběru určuje seed `20261207`.

Obě revize používají stejnou importovanou databázi. Po dokončení experimentu s odezvou se pro historickou revizi zapne rozšíření `pg_trgm`. Historická revize používá indexy finálního importu a původní práh trigramové podobnosti 10 %. Pro všechny tři metody je `fuzzy_limit=5` a `include_parents=false`. Před hlavním během skript ověří odpovědi v obou revizích na přesném obecním kódu a na jeho překlepu. Při výpočtu pořadí se zachovávají jednotlivé přímé řádky v pořadí API, včetně přiřazení stejného PSČ k různým jednotkám. Za úspěch se počítá první výskyt zamýšlené dvojice typ a hodnota. Veřejná obecní označení `LAU`, `RUIAN_OBEC`, `CSU_OBEC` se ztotožní s databázovým typem `KOD_OBCE`.

U každého vstupu a nastavení filtru se kontroluje shoda množiny přesných výsledků ve všech metodách. Rozlišuje se tolerovaný zápis původního kódu, kolize s jiným existujícím párem typ a hodnota a kombinace obojího. Tyto případy uvádí tabulka mimo počet fuzzy vstupů. U skutečných fuzzy vstupů se běžná odpověď 404 za nenalezení shody započte jako neúspěch vyhledávání. Neočekávaná odpověď měření ukončí.

## Uložené podklady

- `vstupy_odezva.json` obsahuje skutečné HTTP parametry a kontrolované cíle. `odezva.jsonl` obsahuje jednotlivé časy, HTTP kódy a výsledky kontrol. Záporné kolo označuje zahřívací požadavek.
- `vstupy_kvalita.json` obsahuje původní kódy, typy, překlepy a jejich operace. `kvalita.jsonl` obsahuje klasifikaci a skutečné odpovědi všech metod. Oba soubory spojuje `id`.
- `prostredi.json` uvádí zdroj finální služby, revizi trigramové kopie, otisky CSV, údaje o databázi a verze prostředí. `kontrola_api.json` zachycuje odpovědi z kontroly obou verzí. V logu finální služby je souhrn prvotního importu.
- `souhrn_odezva.json` a `souhrn_kvalita.json` obsahují hodnoty použité v souhrnných tabulkách. U kvality je dostupný i rozpad podle typu kódu a počet očekávaných odpovědí 404.

Časy popisují lokální Docker se zahřátou databází a jedním klientem. Podíl úspěchů závisí na výběru typů, uměle vytvořených překlepech, pravidlech normalizace a prioritách řazení. Vzorek je vyvážený podle operací, přičemž NUTS 3 má jen 14 existujících hodnot. Souhrn proto vyjadřuje úspěšnost tohoto vzorku, jehož skladba se může lišit od reálných uživatelských dotazů.

## Kód měření

- [`mereni.py`](mereni.py) spouští oba experimenty, kontroluje odpovědi a sestavuje tabulky. Průběh celého měření je ve funkci `main`.
- [`vstupy.py`](vstupy.py) vybírá kódy z importovaných dat, vytváří překlepy a připravuje HTTP dotazy.
- [`prostredi.py`](prostredi.py) spouští a uklízí Docker prostředí, zaznamenává jeho parametry a měří dobu HTTP požadavku.
