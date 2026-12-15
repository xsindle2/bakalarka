# Vyhledávání územních celků

Rozpracovaný projekt bakalářské práce zaměřený na ukládání a vyhledávání
územních celků v České republice. Cílem je vytvořit API, které dokáže najít
obec, okres nebo jiný územní celek podle názvu i podle různých dostupných
identifikátorů.

> **Stav projektu:** aktivní vývojový prototyp. Projekt není dokončený ani
> určený pro produkční použití.

## Co je v projektu aktuálně hotové

- hierarchický datový model územních celků (kraj → okres → obec → část obce),
- oddělené ukládání územních uzlů a jejich identifikátorů,
- REST API postavené na FastAPI,
- přesné vyhledávání a fuzzy vyhledávání pro neúplné názvy a překlepy,
- filtrování podle typu identifikátoru a řazení výsledků podle priority,
- přidávání a mazání územních celků včetně práce s jejich hierarchií,
- import vybraných identifikátorů, například IČO, ZUJ/LAU2, LAU1, RÚIAN,
  NUTS3, PSČ, Wikidata Q-kódy a GeoNames ID.

## Technologie

- Python
- FastAPI a Uvicorn
- PostgreSQL
- Docker a Docker Compose

## Spuštění vývojové verze

Požadavky: Docker s podporou Docker Compose.

```bash
cd obec-finder-v1
docker compose up --build
```

API potom běží na <http://localhost:8000>. Dokumentace endpointů je dostupná
na <http://localhost:8000/docs>.

Hlavní endpointy aktuální verze:

- `GET /search/{query}` – vyhledávání,
- `POST /location` – přidání územního celku,
- `DELETE /location/{identifier_value}` – odstranění podle identifikátoru.

Rozhraní se ještě mění, proto není tento seznam ani API kontrakt definitivní.

## Co zbývá dokončit

- stabilizovat API a zpřesnit možnosti filtrování výsledků,
- navrhnout a nastavit vhodné priority identifikátorů,
- doplnit validaci vstupů a rozšířit automatizované testy,
- dokončit práci s datovými sadami a pokrytí všech relevantních typů územních
  celků,
- provést vyhodnocení rychlosti a přesnosti vyhledávání.

## Struktura repozitáře

- `obec-finder-v1/` – aktuální hlavní prototyp API a dat,
- `reporty/` – průběžné reporty a poznámky k vývoji,
- `basic_api_pg_app/`, `first_api_app/`, `first_pg_app/`, `zuj-name-app/` –
  starší prototypy a experimenty.

Projekt vzniká jako bakalářská práce a bude se v průběhu vývoje dále měnit.

## Aktualizace podkladových CSV

Samostatné skripty vyžadují Python 3.9 nebo novější a závislosti z
`obec-finder-v1/requirements.txt`:

```bash
python -m pip install -r obec-finder-v1/requirements.txt
python obec-finder-v1/pomocne-scripty/aktualizuj_tabulky.py
```

Výchozí příkaz aktualizuje osm souborů v `obec-finder-v1/tabulky/`.
Cesta k této složce se odvozuje od umístění skriptu, nikoli od pracovního
adresáře. Z jiného adresáře lze skript spustit jeho absolutní cestou.

Jednotlivé zdroje a alternativní cílovou složku lze vybrat takto:

```bash
python obec-finder-v1/pomocne-scripty/aktualizuj_tabulky.py --zdroj csu
python obec-finder-v1/pomocne-scripty/aktualizuj_tabulky.py --zdroj psc
python obec-finder-v1/pomocne-scripty/aktualizuj_tabulky.py --zdroj wikidata
python obec-finder-v1/pomocne-scripty/aktualizuj_tabulky.py --output-dir /tmp/obec-finder-data
```

Stejné stahování lze spustit přímo pomocí `stahni_csu.py`, `stahni_psc.py`
nebo `stahni_wikidata.py` ve složce `pomocne-scripty/`; všechny podporují
`--output-dir`.

| Zdroj | Aktualizované soubory |
| --- | --- |
| [ČSÚ iSMS](https://apl2.czso.cz/iSMS/home.jsp) | `CIS0100_CS.csv`, `CIS0101_CS.csv`, `zuj-name.csv`, `VAZ0042_0043_CS.csv`, `VAZ0043_0101_CS.csv`, `VAZ0044_0043_CS-2.csv` |
| [Česká pošta](https://www.ceskaposta.cz/ke-stazeni/zakaznicke-vystupy), „Seznam částí obcí a obcí s adresním PSČ“ | `zv_cobce_psc-2.csv` |
| [Wikidata SPARQL](https://query.wikidata.org/) — vlastnosti P7606 a P1566 | `wikidata_obce.csv` |

ČSÚ poskytuje stav platný k datu spuštění v časovém pásmu Europe/Prague.
Česká pošta a Wikidata poskytují aktuálně dostupný export; jednotlivé
zdroje nemusí mít stejné datum aktualizace. Skripty zachovávají názvy,
sloupce a kódování požadované importem, včetně Windows-1250 u PSČ.
`zuj-name.csv` se aktualizuje i přesto, že jej současný hlavní prototyp nepoužívá.

Stahování má časové limity a nejvýše tři pokusy při síťových chybách,
HTTP 429 nebo 5xx; respektuje hlavičku `Retry-After`. Před zápisem se ověří
celá vybraná skupina včetně hlaviček a struktury CSV. Pokud některé stažení
nebo validace selže, původní soubory zůstanou beze změny. Ověřené soubory
se připraví v dočasné složce na stejném disku a jednotlivě atomicky nahradí.
Nahrazení celé skupiny není souborová transakce: při přerušení procesu nebo
chybě disku během závěrečného nahrazování může být aktualizována jen část
skupiny. Aktualizaci proto spouštějte mimo import do databáze a pouze jednou
současně.

Výstup obsahuje zdroj, cestu a počet záznamů. Návratový kód je `0` při
úspěchu, `1` při chybě stahování, validace nebo zápisu (`2` pro neplatné
argumenty). Příkaz je připravený pro pozdější plánované spouštění; plánovač
ani stahování při startu API se nyní nenastavuje.

**Aktualizace CSV neaktualizuje existující data v PostgreSQL.** Současný
import již naplněná data přeskakuje. Tabulka IČO
`uzemni-samosprava_obce_30-11-2025.csv` ani `mesta_obce_id.csv` se tímto
příkazem neaktualizují. Původní scraper mesta.obce.cz zůstává samostatný.

Automatizované testy používají standardní knihovnu `unittest` a nevyžadují
síť ani databázi. Z kořene repozitáře:

```bash
python -m unittest discover -s obec-finder-v1/tests -v
```

Pro kontrolu živých zdrojů použijte společný příkaz s `--output-dir`
směřujícím do dočasné složky; projektové CSV tak zůstanou zachované.
