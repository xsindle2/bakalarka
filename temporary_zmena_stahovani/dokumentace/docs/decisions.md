# Důležitá rozhodnutí

## 2026-10-21 — Stahování podkladových tabulek

- Stahování je samostatný CLI krok. Nemění databázi, její import ani FastAPI
  a nezavádí plánovač. Současný import existující data neaktualizuje.
- První verze pokrývá šest tabulek ČSÚ, adresní PSČ České pošty a Wikidata.
  IČO se vynechává, protože původní zdroj není potvrzený. Na přání uživatele
  se nezapojuje scraper mesta.obce.cz. Nepoužívaný `zuj-name.csv` se zachovává.
- ČSÚ: `https://apl2.czso.cz/iSMS/do_cis_export`, `format=2`, `cisjaz=203`,
  `datpohl=DD.MM.RRRR` podle Europe/Prague. Číselníky 100, 101 a 43 používají
  `typdat=0`. Vazby používají `typdat=1`: 42→43 má `cisvaz=43_1218`,
  43→101 má `cisvaz=101_333`, 44→43 má `cisvaz=43_35`. Parametry byly
  ověřeny proti formulářům `cisdata.jsp` a skutečným CSV odpovědím.
- Česká pošta: export se vyhledává podle názvu sestavy na stránce
  `https://www.ceskaposta.cz/ke-stazeni/zakaznicke-vystupy`; neukládá se
  napevno adresa konkrétní verze ZIPu. Archiv se rozbaluje v paměti.
- Wikidata: zachován dotaz na P7606 s volitelným P1566. Kódy zůstávají
  řetězce; shodné trojice se odstraňují a výstup se stabilně řadí.
- Názvy souborů a jejich importní formáty zůstávají zachované. Sufix `-2`
  v názvu souboru není označení verze dat. Hlavičky jsou výslovně stanovené
  ve skriptech, takže kontrola funguje i při stahování do prázdné složky.
- Před nahrazením souborů se ověřuje celá vybraná skupina. Chyba stahování
  nebo validace zachová původní CSV. Nahrazení je atomické pro jednotlivý
  soubor, nikoli pro skupinu; souběžné spouštění ani import během aktualizace
  nejsou podporovány.
- HTTP používá requests, časový limit připojení 15 s a čtení 120 s.
  Nejvýše tři pokusy jsou určeny pro síťové chyby, 429 a 5xx; ostatní HTTP
  chyby a neplatný obsah se bez opakování hlásí jako chyba.
- Testy jsou v `obec-finder-v1/tests/`, protože složky `testy/` obsahují
  průzkumné nástroje a jsou ignorované Gitem. Runner:
  `python -m unittest discover -s obec-finder-v1/tests -v`.

### Ověření implementace

- Prošlo 17 automatických testů `unittest` bez sítě a databáze.
- Společný příkaz skutečně stáhl všech osm tabulek do `/tmp` a ověřil jejich
  hlavičky, počty sloupců, neprázdnost a kódování. Počty záznamů: CIS0100 15,
  CIS0101 78, obce 6258, vazba částí obcí 15106, obce–okresy 6258,
  městské části–obce 142, PSČ 16205 a Wikidata 6274.
- Ověřeno spuštění z kořene repozitáře i skutečné stažení PSČ z `/tmp`
  pomocí absolutní cesty ke skriptu. Projektové CSV nebyly aktualizovány.
- První požadavek na jednu vazbu ČSÚ vrátil jinou CSV hlavičku. Validace
  zastavila zápis celé skupiny; následné diagnostické a společné stažení
  již prošlo. Neplatný obsah se záměrně neopakuje automaticky.
- Runtime testů byl místní Python 3.14. Syntaxe všech skriptů byla ověřena
  parserem pro Python 3.9; běh přímo v Pythonu 3.9 ani import do PostgreSQL
  nebyl součástí tohoto ověření.
