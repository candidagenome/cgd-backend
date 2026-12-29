"""Tests for the damaged-character patching in scripts/fix_reference_charset.py."""
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts"))
from fix_reference_charset import patch_damage  # noqa: E402


@pytest.mark.parametrize("old, pubmed, repaired, patched, total", [
    ("rylated in pph3¿/¿ cells.", "rylated in pph3∆/∆ cells.",
     "rylated in pph3Delta/Delta cells.", 2, 2),
    ("albicans (n¿¿¿=¿¿¿16), ", "albicans (n = 16), ",
     "albicans (n = 16), ", 2, 2),
    ("levels of IL-1¿¿, IL-6", "levels of IL-1β, IL-6", "levels of IL-1beta, IL-6", 1, 1),
    ("Ram¿rez-Zavala B", "Ramírez-Zavala B", "Ramírez-Zavala B", 1, 1),
])
def test_patches_damaged_spots(old, pubmed, repaired, patched, total):
    assert patch_damage(old, pubmed) == (repaired, patched, total)


def test_keeps_stored_text_that_differs_elsewhere():
    old = "Smith J, et al., (2020) The efg1¿ mutant, Genetics"
    pubmed = "Smith J et al. (2020) The efg1∆ mutant. Genetics 12:1-9"
    assert patch_damage(old, pubmed)[0] == "Smith J, et al., (2020) The efg1Delta mutant, Genetics"


@pytest.mark.parametrize("old, pubmed", [
    ("with ¿¿¿¿¿¿¿ ¿¿¿¿ were", "with 20% of those with were"),
    ("0.339¿¿¿muM and", "0.339 µM and"),     # curator-edited text next to the spot
    ("Bostanc¿¿ B and", "Bostanc B and"),         # would only become "?"
])
def test_refuses_spots_it_cannot_explain(old, pubmed):
    repaired, patched, _total = patch_damage(old, pubmed)
    assert patched == 0 and repaired == old


def test_medline_text_explains_what_the_xml_cannot():
    # loaded from MEDLINE text ("muM"); the XML has "µM", so only the MEDLINE text lines up
    old = "activity at 7.5¿muM for P1 and 25¿muM for Y1."
    first, patched, _total = patch_damage(old, "activity at 7.5 μM for P1 and 25 μM for Y1.")
    assert patched == 0
    second, patched, total = patch_damage(first, "activity at 7.5 muM for P1 and 25 muM for Y1.")
    assert (second, patched, total) == ("activity at 7.5 muM for P1 and 25 muM for Y1.", 2, 2)
