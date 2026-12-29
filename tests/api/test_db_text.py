"""Tests for cgd.core.db_text: rewriting text for the Windows-1252 database."""
import pytest

from cgd.core.db_text import to_db_text, unstorable_chars


@pytest.mark.parametrize("raw, stored", [
    ("efg1∆/efg1∆", "efg1Delta/efg1Delta"),          # increment sign used for deletions
    ("pho84Δ mutant", "pho84Delta mutant"),               # Greek capital delta
    ("IL-1β and TNF-α", "IL-1beta and TNF-alpha"),
    ("37 °C for 18 h", "37 °C for 18 h"),     # narrow/thin spaces; degree sign kept
    ("C‑terminal − 2", "C-terminal - 2"),
    ("0.5 μg/ml", "0.5 µg/ml"),                 # no-break space; Greek mu -> micro sign
    ("MIC ≥ 8, p ≤ 0.05", "MIC >= 8, p <= 0.05"),
    ("Yılmaz", "Yilmaz"),
    ("Černáková", "Cernáková"),           # accented letters Windows-1252 has are kept
    ("zero​width", "zerowidth"),
    ("H₂O and Ca²⁺", "H2O and Ca²+"),
])
def test_rewrites_unstorable_characters(raw, stored):
    assert to_db_text(raw) == stored
    stored.encode("cp1252")


def test_storable_text_unchanged():
    text = "Ramírez – “quoted” 5 ± 1 × 10 µM"
    assert to_db_text(text) == text


@pytest.mark.parametrize("value", [None, ""])
def test_empty(value):
    assert to_db_text(value) == value


def test_unknown_character_becomes_question_mark():
    assert to_db_text("ab") == "a?b"
    assert unstorable_chars("a∆bβ") == ["β", "∆"]
