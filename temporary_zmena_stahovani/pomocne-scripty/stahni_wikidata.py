"""Stažení LAU2, Q-kódů a volitelných GeoNames ID z Wikidat."""
import csv
import io
import re
from typing import List

import requests

from stahovani import Download, DownloadError, Table, get, run_cli

URL = "https://query.wikidata.org/sparql"
TABLE = Table("wikidata_obce.csv", ("qcode", "lau2", "geonames"))
QUERY = """
SELECT ?item ?lau2 ?geonames WHERE {
  ?item wdt:P7606 ?lau2.
  OPTIONAL { ?item wdt:P1566 ?geonames. }
}
"""


def to_csv(data: dict) -> bytes:
    output = io.StringIO(newline="")
    writer = csv.writer(output)
    writer.writerow(TABLE.header)
    try:
        bindings = data["results"]["bindings"]
        if not isinstance(bindings, list):
            raise ValueError("bindings není seznam")
        rows = set()
        for row in bindings:
            item = row["item"]["value"]
            if not re.fullmatch(r"https?://www\.wikidata\.org/entity/Q[1-9][0-9]*", item):
                raise ValueError("neplatná URI položky")
            qcode = item.rsplit("/", 1)[-1]
            lau2 = row["lau2"]["value"]
            geonames = row.get("geonames", {}).get("value", "")
            if not re.fullmatch(r"[0-9]{6}", lau2):
                raise ValueError("neplatný LAU2 kód")
            if geonames and not re.fullmatch(r"[0-9]+", geonames):
                raise ValueError("neplatné GeoNames ID")
            rows.add((qcode, lau2, geonames))
        # Stabilní pořadí usnadňuje kontrolu změn mezi aktualizacemi.
        writer.writerows(sorted(rows, key=lambda row: (row[1], row[0], row[2])))
    except (KeyError, TypeError, ValueError, AttributeError) as exc:
        raise DownloadError(f"Wikidata: neplatná odpověď: {exc}") from exc
    return output.getvalue().encode("utf-8")


def download(session: requests.Session) -> List[Download]:
    with get(session, URL, params={"format": "json", "query": QUERY},
             headers={"Accept": "application/sparql-results+json"}) as response:
        try:
            content = to_csv(response.json())
        except ValueError as exc:
            raise DownloadError("Wikidata: odpověď není JSON") from exc
    return [Download("Wikidata", TABLE, content)]


if __name__ == "__main__":
    raise SystemExit(run_cli(download, "Stažení Wikidata a GeoNames identifikátorů"))
