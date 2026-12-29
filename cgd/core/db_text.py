"""
Make text storable in the CGD database.

The database character set is WE8MSWIN1252 (single-byte Windows-1252). Oracle
silently stores any character outside it as an inverted question mark, so
PubMed text such as "efg1∆" (U+2206), "37 °C" with a narrow no-break space
(U+202F) or "C‑terminal" (U+2011) ends up as "efg1¿", "37¿°C", "C¿terminal".

to_db_text() rewrites such characters the way CGD text already writes them:
deletions as "Delta" (efg1Delta), Greek letters as their names (alpha),
unusual spaces (including the no-break space) and hyphens as plain ones.
Other characters Windows-1252 can hold (é, ö, °, µ, ±, ×, en/em dashes, curly
quotes) are kept.
"""

import unicodedata

_REPLACEMENTS = {
    # spaces
    **{cp: " " for cp in (0x2000, 0x2001, 0x2002, 0x2003, 0x2004, 0x2005, 0x2006, 0x2007, 0x2008, 0x2009,
                          0x200A, 0x202F, 0x205F, 0x3000)},
    # invisible characters
    **{cp: "" for cp in (0x200B, 0x200C, 0x200D, 0x2060, 0xFEFF)},
    # hyphens and minus signs (en/em dashes are in Windows-1252 and kept)
    **{cp: "-" for cp in (0x2010, 0x2011, 0x2012, 0x2015, 0x2043, 0x2212, 0xFE63, 0xFF0D)},
    # letters with no decomposition to a plain letter
    0x0131: "i", 0x0141: "L", 0x0142: "l", 0x0110: "D", 0x0111: "d", 0x0126: "H", 0x0127: "h",
    0x2206: "Delta",            # INCREMENT, used for gene deletions (efg1∆)
    0x2207: "nabla",
    0x03BC: "µ",           # Greek mu -> micro sign, which Windows-1252 has
    0x237A: "alpha",            # APL alpha
    0x0263: "gamma",            # Latin small gamma, used for gamma
    0x2032: "'", 0x2033: '"',   # prime, double prime
    0x02C2: "<", 0x02C3: ">", 0x02C4: "^",  # modifier-letter arrowheads used as < and >
    0x2264: "<=", 0x2265: ">=", 0x2A7D: "<=", 0x2A7E: ">=", 0x2260: "!=",
    0x2248: "~", 0x223C: "~", 0x2243: "~",
    0x2192: "->", 0x2190: "<-", 0x2194: "<->", 0x21D2: "=>",
    0x2191: "(up)", 0x2193: "(down)",
    0x2103: "°C",          # DEGREE CELSIUS
    0x24C7: "®",           # circled R -> registered sign
    0x2122: "™",
    0x221E: "infinity",
    0x2211: "sum",
    0x2022: "•",
}
# superscript / subscript digits and signs
_REPLACEMENTS.update({0x2070: "0", 0x2074: "4", 0x2075: "5", 0x2076: "6", 0x2077: "7", 0x2078: "8", 0x2079: "9",
                      0x207A: "+", 0x207B: "-", 0x207C: "="})
_REPLACEMENTS.update({0x2080 + d: str(d) for d in range(10)})
_REPLACEMENTS.update({0x208A: "+", 0x208B: "-"})


def _storable(ch: str) -> bool:
    try:
        ch.encode("cp1252")
        return True
    except UnicodeEncodeError:
        return False


def _replacement(ch: str) -> str:
    cp = ord(ch)
    if cp in _REPLACEMENTS:
        return _REPLACEMENTS[cp]
    name = unicodedata.name(ch, "")
    # Greek letters by name: "GREEK SMALL LETTER BETA" -> beta, CAPITAL -> Beta
    for prefix, upper in (("GREEK SMALL LETTER ", False), ("GREEK CAPITAL LETTER ", True)):
        if name.startswith(prefix):
            word = name[len(prefix):].split()[0].lower()
            return word.capitalize() if upper else word
    if name.startswith("MATHEMATICAL ") and "GREEK" not in name:
        # styled letters and digits (bold/italic A, 1): use their plain form
        plain = unicodedata.normalize("NFKC", ch)
        if plain != ch and all(_storable(c) for c in plain):
            return plain
    # accented letters and compatibility forms: base letters without combining marks
    decomposed = "".join(c for c in unicodedata.normalize("NFKD", ch) if not unicodedata.combining(c))
    if decomposed and decomposed != ch and all(_storable(c) for c in decomposed):
        return decomposed
    return "?"


def to_db_text(text):
    """Return text with every character the WE8MSWIN1252 database cannot hold rewritten."""
    if not text:
        return text
    text = text.replace("\u00a0", " ")     # no-break space: storable, but a plain space searches better
    if all(_storable(ch) for ch in text):
        return text
    return "".join(ch if _storable(ch) else _replacement(ch) for ch in text)


def unstorable_chars(text) -> list[str]:
    """Characters in text that to_db_text would rewrite (for reports)."""
    return sorted({ch for ch in text or "" if not _storable(ch)})
