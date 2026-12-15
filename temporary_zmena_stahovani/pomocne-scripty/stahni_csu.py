"""Aktuální číselníky a vazby z oficiálního exportu ČSÚ iSMS."""
from datetime import datetime
from typing import List
from zoneinfo import ZoneInfo

import requests

from stahovani import Download, Table, get, run_cli

EXPORT_URL = "https://apl2.czso.cz/iSMS/do_cis_export"
# cisvaz obsahuje cílový číselník a interní ID vazby z cisdata.jsp.
VAZ_HEADER = ("kodjaz", "typvaz", "akrcis1", "kodcis1", "chodnota1", "text1",
              "akrcis2", "kodcis2", "chodnota2", "text2")
CIS_HEADER = ("kodjaz", "akrcis", "kodcis", "chodnota", "zkrtext", "text", "admplod", "admnepo")
EXPORTS = [
    (Table("CIS0100_CS.csv", CIS_HEADER + ("cznuts", "kod_ruian", "zkrkraj")), 100, None),
    (Table("CIS0101_CS.csv", CIS_HEADER + ("cznuts", "okres_lau", "kraj_1960", "kod_ruian")), 101, None),
    (Table("zuj-name.csv", CIS_HEADER + ("obec_ul", "ob_ul_cor", "sm_rozsah", "sm_typ",
                                        "kodobce_h", "domin_cobc", "porcobec_o")), 43, None),
    (Table("VAZ0042_0043_CS.csv", VAZ_HEADER), 42, "43_1218"),
    (Table("VAZ0043_0101_CS.csv", VAZ_HEADER), 43, "101_333"),
    (Table("VAZ0044_0043_CS-2.csv", VAZ_HEADER), 44, "43_35"),
]


def download(session: requests.Session) -> List[Download]:
    date = datetime.now(ZoneInfo("Europe/Prague")).strftime("%d.%m.%Y")
    downloads = []
    for table, code, relation in EXPORTS:
        params = {"kodcis": str(code), "typdat": "1" if relation else "0",
                  "datpohl": date, "cisjaz": "203", "format": "2"}
        if relation:
            params["cisvaz"] = relation
        with get(session, EXPORT_URL, params=params) as response:
            downloads.append(Download("ČSÚ", table, response.content))
    return downloads


if __name__ == "__main__":
    raise SystemExit(run_cli(download, "Stažení číselníků a vazeb ČSÚ"))
