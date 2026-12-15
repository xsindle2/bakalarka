"""Společný příkaz pro aktualizaci podkladů bez zásahu do databáze."""
import argparse
import logging
from pathlib import Path
from typing import List

import requests

import stahni_csu
import stahni_psc
import stahni_wikidata
from stahovani import DEFAULT_OUTPUT_DIR, Download, run

LOADERS = {"csu": stahni_csu.download, "psc": stahni_psc.download,
           "wikidata": stahni_wikidata.download}


def download(session: requests.Session, source: str) -> List[Download]:
    selected = LOADERS.values() if source == "vse" else [LOADERS[source]]
    result = []
    for loader in selected:
        result.extend(loader(session))
    return result


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--zdroj", choices=["vse", *LOADERS], default="vse")
    parser.add_argument("--output-dir", type=Path, default=DEFAULT_OUTPUT_DIR,
                        help="Cílová složka (výchozí: tabulky vedle aplikace)")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(levelname)s: %(message)s")
    return run(lambda session: download(session, args.zdroj), args.output_dir)


if __name__ == "__main__":
    raise SystemExit(main())
