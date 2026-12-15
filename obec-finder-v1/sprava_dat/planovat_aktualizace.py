"""Pravidelné spouštění aktualizace po prvotním naplnění databáze."""

from datetime import datetime
import sys
import time
from zoneinfo import ZoneInfo

import psycopg2

from sprava_dat.aktualizovat_data import main as aktualizovat
from aktivni_data import nacist_aktivni_schema
from databaze import pripojit_databazi

INTERVAL_SEKUND = 24 * 60 * 60
CEKANI_NA_DATA_SEKUND = 5


def pockat_na_aktivni_data() -> None:
    print("Čekám na aktivní data v PostgreSQL.", flush=True)
    while True:
        try:
            conn = pripojit_databazi()
            try:
                with conn.cursor() as cursor:
                    nacist_aktivni_schema(cursor)
            finally:
                conn.close()
            return
        except (psycopg2.OperationalError, psycopg2.errors.UndefinedTable, ValueError):
            time.sleep(CEKANI_NA_DATA_SEKUND)


def main() -> None:
    pockat_na_aktivni_data()
    while True:
        cas = datetime.now(ZoneInfo("Europe/Prague")).isoformat(timespec="seconds")
        print(f"{cas} — Spouštím plánovanou aktualizaci.", flush=True)
        try:
            aktualizovat()
        except Exception as chyba:
            cas = datetime.now(ZoneInfo("Europe/Prague")).isoformat(timespec="seconds")
            print(f"{cas} — Aktualizace selhala: {chyba}", file=sys.stderr, flush=True)
        else:
            cas = datetime.now(ZoneInfo("Europe/Prague")).isoformat(timespec="seconds")
            print(f"{cas} — Plánovaný běh dokončen.", flush=True)
        cas = datetime.now(ZoneInfo("Europe/Prague")).isoformat(timespec="seconds")
        print(f"{cas} — Další aktualizace za {INTERVAL_SEKUND} sekund.", flush=True)
        time.sleep(INTERVAL_SEKUND)


if __name__ == "__main__":
    main()
