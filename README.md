# Územní identifikátory

Služba vyhledává české územní jednotky podle identifikátorů, převádí jejich
kódy a ověřuje formát zadávaných hodnot. Podporuje obce, kraje, okresy,
městské části, části obcí a katastrální území. Rozhraní poskytuje FastAPI.
Identifikátory a hierarchii územních jednotek ukládá PostgreSQL.

## Spuštění

Potřebujete Docker s podporou Docker Compose. Následující příkazy spusťte
z adresáře s tímto README.

```sh
cd uzemni-identifikatory
docker compose up --build -d
docker compose logs -f web
```

Při prvním spuštění aplikace naplní prázdnou databázi z dodaných CSV ve
složce `tabulky/` a do logu vypíše souhrn importu. Poté lze API vyzkoušet
v [interaktivní dokumentaci](http://localhost:8000/docs).

Příkaz `docker compose down` služby zastaví a zachová databázový svazek
`postgres_data`. Při dalším spuštění aplikace použije uložená data.

Pokud už máte databázi z instalace před přejmenováním a spouštěli jste
Compose s výchozím názvem projektu, používejte u příkazů z této složky
`docker compose -p obec-finder-v1`. Tím se použije původní databázový svazek.

## Příklady volání API

```sh
# Přesné vyhledání obce Opava podle kódu obce
curl 'http://localhost:8000/search/505927?search_type=lau&fuzzy=false&include_parents=false'

# Převod IČO obce Opava na kód jejího okresu v RÚIAN
curl 'http://localhost:8000/convert?value=00300535&source_type=ico&target_type=ruian_okres'

# Ověření tolerovaného zápisu téhož IČO
curl 'http://localhost:8000/validate?type=ico&value=300535'
```

- **`/search/{query}`** hledá přesnou shodu podle pravidel příslušného
  typu. Pokud ji nenajde, ve výchozím nastavení zkusí přibližné hledání
  s jednou povolenou opravou znaku. `max_edits=2` povolí dvě opravy.
  `fuzzy_limit` omezuje počet přibližných shod před přidáním předků
  a výchozí hodnota je 5. Předci jsou označeni `je_predek: true`
  a přebírají identifikátor přímé shody.
- **`/convert`** vychází z přesné vstupní shody a vrací kódy požadovaného
  typu pro nalezenou jednotku nebo její předky. Příklad vrací kód
  okresu `3806`. Pokud vstupní shoda existuje a odpovídající cílový kód
  chybí, odpověď má stav `target_not_found`.
- **`/validate`** kontroluje formát a u vybraných typů i kontrolní číslici
  bez přístupu k databázi. Zkrácené IČO z příkladu má `format_valid: false`,
  `accepted: true` a `valid: true`.
  [Pravidla validace a význam polí odpovědi](uzemni-identifikatory/VALIDACE.md).

## Aktualizace dat

Z adresáře `uzemni-identifikatory/` zapněte volitelný profil `aktualizace`.

```sh
docker compose --profile aktualizace up --build -d
docker compose logs -f aktualizace
```

Plánovač provede první kontrolu po zpřístupnění aktivních dat. Po každém
běhu čeká 24 hodin. Nové soubory ukládá do `tabulky_nove/` a porovnává
je s dosud používanými CSV v `tabulky/`. Podle výsledku aktualizuje
doplňkové identifikátory nebo sestaví nové schéma s územní hierarchií.
Nové schéma se zpřístupní až po úspěšném potvrzení jeho importu.

Kód ve složce `sprava_dat/stahovani/` připravuje vstupní soubory.
Moduly ve `sprava_dat/importy/` z nich sestavují územní hierarchii
a přiřazují identifikátory. Průběh řídí `sprava_dat/aktualizovat_data.py`.

Dodávaný soubor s PSČ vychází z [exportu adresních míst RÚIAN od ČÚZK](https://geoportal.gov.cz/php/micka/record/basic/CZ-00025712-CUZK_SERIES-MD_RUIAN-CSV-ADR-ST) zveřejněného pod [licencí CC BY 4.0](https://creativecommons.org/licenses/by/4.0/deed.cs).

## Testy a měření

Automatizované testy spusťte z adresáře `uzemni-identifikatory/`. Používají
samostatnou dočasnou databázi PostgreSQL.

```sh
docker compose -f testy_sluzby/compose.yml up --build --exit-code-from tests
docker compose -f testy_sluzby/compose.yml down
```

Podrobnosti jsou v [návodu k testům](uzemni-identifikatory/testy_sluzby/README.md).
[Výsledky a návod k opakování měření pro podkapitolu 4.3](uzemni-identifikatory/mereni_43/README.md)
jsou ve složce `mereni_43/`.
