"""Čekání a pokračování plánovače bez skutečného čekání, sítě nebo DB."""

from contextlib import nullcontext, redirect_stderr, redirect_stdout
from io import StringIO
from pathlib import Path
import sys
import unittest
from unittest.mock import Mock, patch

import psycopg2

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "pomocne-scripty"))
import planovat_aktualizace


def data_jsou_pripravena() -> None:
    """Kontrola připravených dat skončí bez výjimky."""


class PlanovacTest(unittest.TestCase):
    def test_prvni_beh_hned_po_naplneni_databaze(self) -> None:
        poradi = []
        chyby_databaze = [
            psycopg2.errors.UndefinedTable(),
            ValueError("Chybí aktivní schéma."),
        ]
        # Náhradní čtení schématu metody kurzoru nepotřebuje.
        spojeni = Mock(cursor=nullcontext)

        def nacist_aktivni_schema(_cursor: object) -> str:
            if chyby_databaze:
                # Po dvou chybách jsou data připravená.
                raise chyby_databaze.pop(0)
            return "data_test"

        def aktualizovat() -> None:
            poradi.append("aktualizace")

        def cekat(sekundy: int) -> None:
            poradi.append(sekundy)
            if "aktualizace" in poradi:
                raise KeyboardInterrupt()

        with patch.object(planovat_aktualizace, "pripojit_databazi", return_value=spojeni), \
                patch.object(planovat_aktualizace, "nacist_aktivni_schema", new=nacist_aktivni_schema), \
                patch.object(planovat_aktualizace, "aktualizovat", new=aktualizovat), \
                patch.object(planovat_aktualizace.time, "sleep", new=cekat):
            with redirect_stdout(StringIO()), self.assertRaises(KeyboardInterrupt):
                planovat_aktualizace.main()

        self.assertEqual(poradi, [5, 5, "aktualizace", 24 * 60 * 60])
        self.assertEqual(spojeni.close.call_count, 3)

    def test_po_chybe_pokracuje_dalsim_planovanym_behem(self) -> None:
        pokusy = []
        cekani = []

        def aktualizovat() -> None:
            pokusy.append("aktualizace")
            if len(pokusy) == 1:
                raise RuntimeError("Chyba zdroje")

        def cekat(sekundy: int) -> None:
            cekani.append(sekundy)
            if len(cekani) == 2:
                raise KeyboardInterrupt()

        chyby = StringIO()
        vystup = StringIO()
        with patch.object(planovat_aktualizace, "pockat_na_aktivni_data", new=data_jsou_pripravena), \
                patch.object(planovat_aktualizace, "aktualizovat", new=aktualizovat), \
                patch.object(planovat_aktualizace.time, "sleep", new=cekat):
            with redirect_stdout(vystup), redirect_stderr(chyby), self.assertRaises(KeyboardInterrupt):
                planovat_aktualizace.main()

        self.assertEqual(len(pokusy), 2)
        self.assertEqual(cekani, [24 * 60 * 60, 24 * 60 * 60])
        self.assertIn("Aktualizace selhala: Chyba zdroje", chyby.getvalue())
        self.assertIn("Plánovaný běh dokončen", vystup.getvalue())
