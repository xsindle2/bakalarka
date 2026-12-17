# Odevzdávané testy Obec Finderu

## Celá sada přes Docker Compose

Ze složky `obec-finder-v1` spusťte:

```sh
docker compose -f tests_odevzdani/compose.yml up --build --exit-code-from tests
```

Compose spustí samostatný PostgreSQL 15 a počká, až přijímá spojení.
Potom spustí 68 testů přes `unittest` v kontejneru s Pythonem 3.12.2
a verzemi závislostí z `tests_odevzdani/requirements.txt`.
Výsledek běhu určuje návratový kód služby `tests`. Databáze je dočasná
a její obsah po zastavení kontejneru zanikne.

Zastavené testovací kontejnery lze odstranit příkazem
`docker compose -f tests_odevzdani/compose.yml down`.

## Spuštění v místním Pythonu

Z adresáře `obec-finder-v1` nainstalujte závislosti v prostředí s Pythonem 3.12.2
a spusťte `unittest`:

```sh
python -m pip install -r tests_odevzdani/requirements.txt
python -B -m unittest discover -s tests_odevzdani -p 'test_*.py' -v
```

Pro celý běh nastavte `DB_HOST`, `DB_NAME`, `DB_USER` a `DB_PASS` na samostatnou
prázdnou databázi PostgreSQL 15. Název musí začínat `test_`. Databázový uživatel
potřebuje právo vytvořit schémata, tabulky a rozšíření `ltree`. Pro jiný port než
5432 nastavte `PGPORT`.

Samostatné ověření `/validate` funguje bez databáze:

```sh
python -B -m unittest discover -s tests_odevzdani -p test_validate_endpoint.py -v
```

TestClient předává požadavky aplikaci FastAPI v témže procesu. Testy `/search`
a `/convert` si samy připravují schémata v PostgreSQL. Test startu spouští
aplikační startup a importuje místní CSV z `tabulky/`. Testy aktualizace
nahrazují veřejné zdroje lokálními CSV a vyvolávají chyby nad skutečnou databází.
