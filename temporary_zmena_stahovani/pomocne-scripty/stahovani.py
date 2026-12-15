"""Společné HTTP, validace a bezpečné ukládání podkladových tabulek."""
import argparse
import csv
import io
import logging
import os
import tempfile
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path
from typing import Any, Callable, List, Optional, Tuple

import requests

LOGGER = logging.getLogger(__name__)
DEFAULT_OUTPUT_DIR = Path(__file__).resolve().parent.parent / "tabulky"
TIMEOUT = (15, 120)
MAX_ATTEMPTS = 3


class DownloadError(Exception):
    """Zdroj nelze bezpečně použít k aktualizaci."""


@dataclass(frozen=True)
class Table:
    filename: str
    header: Tuple[str, ...]
    encoding: str = "utf-8"
    delimiter: str = ","


@dataclass(frozen=True)
class Download:
    source: str
    table: Table
    content: bytes


def create_session() -> requests.Session:
    session = requests.Session()
    session.headers.update({"User-Agent": "MuniResolver/1.0 (bachelor thesis; CSV updater)"})
    return session


def retry_delay(value: Optional[str], attempt: int) -> float:
    if value:
        try:
            return max(0.0, float(value))
        except ValueError:
            try:
                date = parsedate_to_datetime(value)
                if date.tzinfo is None:
                    date = date.replace(tzinfo=timezone.utc)
                return max(0.0, (date - datetime.now(timezone.utc)).total_seconds())
            except (ValueError, TypeError, OverflowError):
                pass
    return float(2 ** attempt)


def get(session: requests.Session, url: str, **kwargs: Any) -> requests.Response:
    """Nejvýše tři pokusy, pouze pro síťové chyby, 429 a 5xx."""
    for attempt in range(MAX_ATTEMPTS):
        try:
            response = session.get(url, timeout=TIMEOUT, **kwargs)
        except (requests.Timeout, requests.ConnectionError) as exc:
            if attempt == MAX_ATTEMPTS - 1:
                raise DownloadError(f"{url}: {exc}") from exc
            delay = retry_delay(None, attempt)
        except requests.RequestException as exc:
            raise DownloadError(f"{url}: {exc}") from exc
        else:
            transient = response.status_code == 429 or 500 <= response.status_code < 600
            if not transient or attempt == MAX_ATTEMPTS - 1:
                try:
                    response.raise_for_status()
                except requests.RequestException as exc:
                    response.close()
                    raise DownloadError(f"{url}: {exc}") from exc
                return response
            delay = retry_delay(response.headers.get("Retry-After"), attempt)
            response.close()
        LOGGER.warning("Opakuji požadavek %s za %.1f s (%d/%d).", url, delay, attempt + 2, MAX_ATTEMPTS)
        time.sleep(delay)
    raise DownloadError(f"{url}: vyčerpány pokusy")


def validate_csv(table: Table, content: bytes) -> int:
    try:
        text = content.decode(table.encoding)
        if "\x00" in text:
            raise DownloadError(f"{table.filename}: neplatný znak NUL")
        reader = csv.reader(io.StringIO(text, newline=""), delimiter=table.delimiter, strict=True)
        header = next(reader, None)
        if header != list(table.header):
            raise DownloadError(f"{table.filename}: neočekávaná hlavička {header!r}")
        count = 0
        for line, row in enumerate(reader, start=2):
            if len(row) != len(table.header) or not any(value.strip() for value in row):
                raise DownloadError(f"{table.filename}: neplatný řádek {line}")
            count += 1
        if not count:
            raise DownloadError(f"{table.filename}: tabulka neobsahuje data")
        return count
    except (UnicodeError, csv.Error) as exc:
        raise DownloadError(f"{table.filename}: neplatné CSV: {exc}") from exc


def save_downloads(downloads: List[Download], output_dir: Path) -> None:
    """Ověří celou skupinu, připraví soubory na stejném disku a nahradí je."""
    if not downloads:
        raise DownloadError("Nebyla získána žádná tabulka")
    counts = [validate_csv(item.table, item.content) for item in downloads]
    output_dir.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix=".aktualizace-", dir=str(output_dir)) as staging:
        staged = []
        for item in downloads:
            path = Path(staging) / item.table.filename
            path.write_bytes(item.content)
            staged.append(path)
        for item, path, count in zip(downloads, staged, counts):
            target = output_dir / item.table.filename
            os.replace(str(path), str(target))
            LOGGER.info("%s: %s — %d záznamů, uloženo", item.source, target, count)


def run_cli(loader: Callable[[requests.Session], List[Download]], description: str) -> int:
    parser = argparse.ArgumentParser(description=description)
    parser.add_argument("--output-dir", type=Path, default=DEFAULT_OUTPUT_DIR,
                        help="Cílová složka (výchozí: tabulky vedle aplikace)")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(levelname)s: %(message)s")
    return run(loader, args.output_dir)


def run(loader: Callable[[requests.Session], List[Download]], output_dir: Path) -> int:
    try:
        with create_session() as session:
            downloads = loader(session)
        save_downloads(downloads, output_dir.resolve())
    except (DownloadError, requests.RequestException, OSError, UnicodeError) as exc:
        LOGGER.error("Aktualizace selhala: %s", exc)
        return 1
    return 0
