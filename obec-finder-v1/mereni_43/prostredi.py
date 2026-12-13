"""Docker, databáze a HTTP spojení pro měření 4.3."""

from datetime import datetime
import hashlib
from http.client import HTTPConnection
import json
from pathlib import Path
import platform
import subprocess
import sys
from time import perf_counter_ns, sleep
from typing import Optional
from urllib.parse import quote, urlencode
from uuid import uuid4

DB = "test_mereni_43"
VYBER_SCHEMATU = r"""SELECT format('SET search_path TO %I, public', schema_name)
FROM public.aktivni_data WHERE id = 1 \gexec
"""
DB_POPIS = """
SELECT json_build_object(
    'databaze', current_database(), 'pg', version(), 'schema', current_schema(),
    'velikost_B', pg_database_size(current_database()),
    'ids_B', pg_total_relation_size('ids'),
    'geo_locations_B', pg_total_relation_size('geo_locations'),
    'uzly', (SELECT count(*) FROM geo_locations),
    'identifikatory', (SELECT count(*) FROM ids),
    'pocty_identifikatoru', (SELECT json_object_agg(type, n)
                            FROM (SELECT type, count(*) AS n FROM ids GROUP BY type) pocty)
);
"""


def prikaz(*args: str, vstup: Optional[str] = None) -> str:
    return subprocess.run(args, input=vstup, text=True, check=True,
                          stdout=subprocess.PIPE).stdout.strip()


class Prostredi:
    """Vlastní síť a kontejnery s náhodným jménem a dynamickými porty na loopbacku."""

    def __init__(self) -> None:
        self.prefix = "mereni43-" + uuid4().hex[:12]
        self.db = self.prefix + "-db"
        self.kontejnery: list[str] = []
        self.sit = False

    def start_db(self, obraz: str) -> None:
        prikaz("docker", "network", "create", self.prefix)
        self.sit = True
        self.kontejnery.append(self.db)
        prikaz("docker", "run", "-d", "--name", self.db, "--network", self.prefix,
               "-e", f"POSTGRES_DB={DB}", "-e", "POSTGRES_PASSWORD=mereni", obraz)
        for _ in range(60):
            pokus = subprocess.run(
                ["docker", "exec", self.db, "pg_isready", "-h", "127.0.0.1",
                 "-U", "postgres", "-d", DB], capture_output=True,
            )
            if pokus.returncode == 0:
                return
            sleep(1)
        raise RuntimeError("PostgreSQL nezačal přijímat spojení.")

    def sql(self, dotaz: str, schema: bool = True) -> str:
        vstup = VYBER_SCHEMATU + dotaz if schema else dotaz
        return prikaz("docker", "exec", "-i", self.db, "psql", "-XAtq", "-v",
                      "ON_ERROR_STOP=1", "-U", "postgres", "-d", DB, vstup=vstup)

    def start_api(self, oznaceni: str, zdroj: Path, obraz: str) -> "Klient":
        kontejner = self.prefix + "-" + oznaceni
        self.kontejnery.append(kontejner)
        prikaz("docker", "run", "-d", "--name", kontejner, "--network", self.prefix,
               "--publish", "127.0.0.1::8000", "--volume", f"{zdroj}:/app:ro",
               "--workdir", "/app", "-e", "PYTHONDONTWRITEBYTECODE=1",
               "-e", f"DB_HOST={self.db}", "-e", f"DB_NAME={DB}", "-e", "DB_USER=postgres",
               "-e", "DB_PASS=mereni", obraz, "uvicorn", "main:app",
               "--host", "0.0.0.0", "--port", "8000")
        port = int(prikaz("docker", "port", kontejner, "8000/tcp").rsplit(":", 1)[1])
        klient = Klient(port)
        for _ in range(90):
            try:
                if klient.get("/openapi.json", {})[0] == 200:
                    return klient
            except OSError:
                klient.spojeni.close()
            if prikaz("docker", "inspect", "-f", "{{.State.Running}}", kontejner) != "true":
                break
            sleep(1)
        klient.spojeni.close()
        raise RuntimeError(f"API {oznaceni} nenastartovalo.")

    def popis(self, zdroj: Path, obraz: str, pg_obraz: str) -> dict:
        metadata = {
            "zahajeni": datetime.now().astimezone().isoformat(),
            "klient": platform.platform(), "python_klient": platform.python_version(),
            "docker": json.loads(prikaz("docker", "info", "--format",
                '{"verze":{{json .ServerVersion}},"os":{{json .OperatingSystem}},'
                '"architektura":{{json .Architecture}},"cpu":{{.NCPU}},"ram_B":{{.MemTotal}}}')),
            "aplikacni_obraz": prikaz("docker", "image", "inspect", "-f", "{{.Id}}", obraz),
            "postgres_obraz": prikaz("docker", "image", "inspect", "-f", "{{.Id}}", pg_obraz),
            "python_api": prikaz("docker", "exec", self.prefix + "-finalni", "python", "--version"),
            "balicky_api": json.loads(prikaz("docker", "exec", self.prefix + "-finalni",
                                          "python", "-m", "pip", "list", "--format=json")),
            "db": json.loads(self.sql(DB_POPIS)),
            "csv_sha256": {p.name: hashlib.sha256(p.read_bytes()).hexdigest()
                           for p in sorted((zdroj / "tabulky").glob("*.csv"))},
        }
        if sys.platform == "darwin":
            metadata["model_hosta"] = prikaz("sysctl", "-n", "hw.model")
            metadata["procesor_hosta"] = prikaz("sysctl", "-n", "machdep.cpu.brand_string")
        return metadata

    def zavri(self, vystup: Path) -> None:
        for kontejner in reversed(self.kontejnery):
            role = kontejner.rsplit("-", 1)[1]
            with (vystup / f"docker-{role}.log").open("w", encoding="utf-8") as log:
                subprocess.run(["docker", "logs", kontejner], stdout=log, stderr=log)
            subprocess.run(["docker", "rm", "-fv", kontejner], stdout=subprocess.DEVNULL)
        if self.sit:
            subprocess.run(["docker", "network", "rm", self.prefix], stdout=subprocess.DEVNULL)


class Klient:
    def __init__(self, port: int) -> None:
        self.spojeni = HTTPConnection("127.0.0.1", port, timeout=30)

    def get(self, cesta: str, parametry: dict) -> tuple[int, dict, float, int]:
        url = cesta + ("?" + urlencode(parametry) if parametry else "")
        zacatek = perf_counter_ns()
        self.spojeni.request("GET", url)
        odpoved = self.spojeni.getresponse()
        telo = odpoved.read()
        ms = (perf_counter_ns() - zacatek) / 1_000_000
        return odpoved.status, json.loads(telo), ms, len(telo)


def kontrola(podminka: bool, detail: object) -> None:
    if not podminka:
        raise RuntimeError(f"Neočekávaný výsledek měření: {detail!r}")


def hledani(vstup: str, filtr: Optional[str], **parametry: object) -> tuple[str, dict]:
    if filtr:
        parametry["search_type"] = filtr
    return "/search/" + quote(vstup, safe=""), parametry
