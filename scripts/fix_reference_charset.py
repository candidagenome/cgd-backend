#!/usr/bin/env python3
"""
Repair reference text that the database stored as inverted question marks.

The database character set is Windows-1252 (WE8MSWIN1252). Characters outside
it were stored as U+00BF ("efg1∆" became "efg1¿"); the old loaders also lost
accented letters this way ("Ramírez" became "Ram¿rez", one "¿" per UTF-8
byte). The loaders now rewrite such characters first (cgd.core.db_text).

For every damaged row this script fetches the paper from PubMed (XML, which
keeps the original characters), lines the stored text up against PubMed's, and
replaces each run of "¿" with the matching PubMed characters, rewritten so the
database can hold them (∆ -> Delta, β -> beta). Runs the XML cannot explain are
then tried against PubMed's MEDLINE text, the format the weekly loader reads:
it spells some symbols out (µM as "muM"), so text loaded from it lines up with
it where the XML does not. Only the damaged spots change:
a spot is patched only where the text on both sides matches PubMed exactly, so
curator edits, older citation formats and abstracts PubMed revised later are
left as they are. Spots that cannot be lined up stay as they are and are listed
in the report.

Fixes: ABSTRACT.abstract, REFERENCE.title, REFERENCE.citation,
REF_TEMP.abstract, REF_TEMP.citation and AUTHOR.author_name (a repaired author
name that already exists is merged into the existing author).

Usage:
    python scripts/fix_reference_charset.py --report fix_charset.tsv            # dry run
    python scripts/fix_reference_charset.py --report fix_charset.tsv --apply
    python scripts/fix_reference_charset.py --report fix_charset.tsv --tables ref_temp --apply
"""
from __future__ import annotations

import argparse
import csv
import logging
import os
import re
import sys
import time
import xml.etree.ElementTree as ET
from difflib import SequenceMatcher
from pathlib import Path

import requests
from Bio import Entrez, Medline
from dotenv import load_dotenv
from sqlalchemy import text

PROJECT_ROOT = Path(__file__).resolve().parents[1]
load_dotenv(PROJECT_ROOT / ".env")
sys.path.insert(0, str(PROJECT_ROOT))

from cgd.core.citation import format_citation  # noqa: E402
from cgd.core.db_text import to_db_text  # noqa: E402
from cgd.db.engine import SessionLocal  # noqa: E402

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)

S = os.getenv("DB_SCHEMA", "MULTI")
BAD = "¿"
DAMAGED = "instr({col}, unistr('\\00BF')) > 0"
EFETCH_URL = "https://eutils.ncbi.nlm.nih.gov/entrez/eutils/efetch.fcgi"
NCBI_PARAMS = {"tool": "cgd", "email": os.getenv("NCBI_EMAIL", "admin@candidagenome.org")}
if os.getenv("NCBI_API_KEY"):
    NCBI_PARAMS["api_key"] = os.getenv("NCBI_API_KEY")
MIN_ANCHOR = 3          # matching characters required on each side of a patched spot
TABLES = ("abstract", "reference", "ref_temp", "author")
COLUMN_LIMITS = {"abstract": 4000, "title": 400, "citation": 480, "author_name": 40}


# ---------------------------------------------------------------- PubMed

def _text(el) -> str:
    # collapse ASCII whitespace only: narrow and thin spaces (U+202F, U+2009) are what was lost
    return re.sub(r"[ \t\r\n]+", " ", "".join(el.itertext())).strip() if el is not None else ""


def parse_article(article) -> tuple[int, dict]:
    citation = article.find("MedlineCitation")
    pmid = int(citation.findtext("PMID"))
    art = citation.find("Article")
    sections = []
    for section in art.findall("Abstract/AbstractText"):
        body = _text(section)
        if body:
            sections.append(f"{section.get('Label')}: {body}" if section.get("Label") else body)
    authors = []
    for author in art.findall("AuthorList/Author"):
        if author.find("CollectiveName") is not None:
            authors.append(_text(author.find("CollectiveName")))
        elif author.findtext("LastName"):
            authors.append(f"{author.findtext('LastName')} {author.findtext('Initials') or ''}".strip())
    issue = art.find("Journal/JournalIssue")
    year = (issue.findtext("PubDate/Year") or issue.findtext("PubDate/MedlineDate") or "")[:4]
    return pmid, {
        "title": _text(art.find("ArticleTitle")), "abstract": " ".join(sections), "authors": authors,
        "journal": citation.findtext("MedlineJournalInfo/MedlineTA") or "", "year": year,
        "volume": issue.findtext("Volume") or "", "issue": issue.findtext("Issue") or "",
        "pages": art.findtext("Pagination/MedlinePgn") or "",
    }


def fetch_pubmed(pmids: list[int]) -> dict[int, dict]:
    papers = {}
    for i in range(0, len(pmids), 200):
        chunk = pmids[i:i + 200]
        for attempt in range(3):
            try:
                resp = requests.post(EFETCH_URL, timeout=120, data={
                    **NCBI_PARAMS, "db": "pubmed", "id": ",".join(map(str, chunk)), "retmode": "xml"})
                resp.raise_for_status()
                for article in ET.fromstring(resp.content).iter("PubmedArticle"):
                    pmid, paper = parse_article(article)
                    papers[pmid] = paper
                break
            except (requests.RequestException, ET.ParseError) as exc:
                logger.warning("efetch %d-%d failed (%s), retrying", i, i + len(chunk), exc)
                time.sleep(5 * (attempt + 1))
        time.sleep(0.35)
        if (i // 200) % 10 == 0:
            logger.info("fetched %d / %d PubMed records", min(i + 200, len(pmids)), len(pmids))
    return papers


def fetch_medline(pmids: list[int]) -> dict[int, dict]:
    """The same fields as fetch_pubmed, from PubMed's MEDLINE text format."""
    Entrez.email = NCBI_PARAMS["email"]
    if NCBI_PARAMS.get("api_key"):
        Entrez.api_key = NCBI_PARAMS["api_key"]
    papers = {}
    for i in range(0, len(pmids), 200):
        chunk = pmids[i:i + 200]
        for attempt in range(3):
            try:
                handle = Entrez.efetch(db="pubmed", id=",".join(map(str, chunk)), rettype="medline", retmode="text")
                for rec in Medline.parse(handle):
                    if rec.get("PMID", "").isdigit():
                        papers[int(rec["PMID"])] = {
                            "title": rec.get("TI", ""), "abstract": rec.get("AB", ""), "authors": rec.get("AU", []),
                            "journal": rec.get("TA", ""), "year": (rec.get("DP") or "")[:4],
                            "volume": rec.get("VI", ""), "issue": rec.get("IP", ""), "pages": rec.get("PG", ""),
                        }
                break
            except Exception as exc:  # network errors from NCBI: retry
                logger.warning("MEDLINE efetch %d-%d failed (%s), retrying", i, i + len(chunk), exc)
                time.sleep(5 * (attempt + 1))
        time.sleep(0.35)
    return papers


def source_text(paper: dict, column: str) -> str:
    """PubMed's version of a column, with its original characters."""
    if column in ("abstract", "title"):
        return paper[column]
    return format_citation(paper["year"], paper["title"], paper["journal"], paper["volume"],
                           paper["issue"], paper["pages"], paper["authors"]) or ""


# ---------------------------------------------------------------- repair

def patch_damage(old: str, source: str) -> tuple[str, int, int]:
    """Replace each "¿" run in old with the characters PubMed has there.

    old is lined up against PubMed's original text. A run is replaced only by
    characters that could have been lost (non-ASCII ones, no more of them than
    the run is long), rewritten for the database (∆ -> Delta). Runs separated by
    a few matching characters ("pph3¿/¿") are handled together, and a run or such
    a cluster is patched only between matching text on both sides: at least one
    character each side and MIN_ANCHOR * 2 in total, the start or end of the
    text counting as MIN_ANCHOR. Returns (patched text, spots patched, spots).
    """
    ops = SequenceMatcher(None, old, source, autojunk=False).get_opcodes()

    def is_spot(k: int) -> bool:
        tag, i1, i2, j1, j2 = ops[k]
        segment, lost = old[i1:i2], source[j1:j2]
        return (tag != "equal" and bool(segment) and set(segment) == {BAD} and len(lost) <= len(segment)
                and all(ord(ch) > 127 for ch in lost) and BAD not in lost and "?" not in to_db_text(lost))

    def anchor(k: int) -> int:
        if k < 0 or k >= len(ops):
            return MIN_ANCHOR
        tag, i1, i2, _j1, _j2 = ops[k]
        return i2 - i1 if tag == "equal" else 0

    out, patched, k = [], 0, 0
    while k < len(ops):
        tag, i1, i2, j1, j2 = ops[k]
        if is_spot(k):
            last = k
            while (last + 2 < len(ops) and ops[last + 1][0] == "equal" and anchor(last + 1) < MIN_ANCHOR
                   and is_spot(last + 2)):
                last += 2
            left, right = anchor(k - 1), anchor(last + 1)
            whole_text = k == 0 and last == len(ops) - 1
            if left >= 1 and right >= 1 and left + right >= 2 * MIN_ANCHOR and not whole_text:
                for m in range(k, last + 1):
                    _tag, a1, a2, b1, b2 = ops[m]
                    out.append(old[a1:a2] if m % 2 != k % 2 else to_db_text(source[b1:b2]))
                patched += (last - k) // 2 + 1
                k = last + 1
                continue
        if tag != "insert":                # text only PubMed has: leave the stored text alone
            out.append(old[i1:i2])
        k += 1
    total = sum(1 for _tag, i1, i2, _j1, _j2 in ops if BAD in old[i1:i2])
    return "".join(out), patched, max(total, patched)


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[1])
    ap.add_argument("--report", required=True, help="TSV of every damaged row and what was done")
    ap.add_argument("--apply", action="store_true", help="write the repairs (default: dry run)")
    ap.add_argument("--tables", nargs="+", choices=TABLES, default=list(TABLES),
                    help="tables to repair (default: all)")
    args = ap.parse_args()

    with SessionLocal() as session:
        def q(sql):
            return session.execute(text(sql)).fetchall()

        targets = {
            ("abstract", "abstract", "reference_no"): q(
                f"""SELECT a.reference_no, r.pubmed, a.abstract FROM {S}.abstract a
                JOIN {S}.reference r ON r.reference_no = a.reference_no WHERE {DAMAGED.format(col='a.abstract')}"""),
            ("reference", "title", "reference_no"): q(
                f"SELECT reference_no, pubmed, title FROM {S}.reference WHERE {DAMAGED.format(col='title')}"),
            ("reference", "citation", "reference_no"): q(
                f"SELECT reference_no, pubmed, citation FROM {S}.reference WHERE {DAMAGED.format(col='citation')}"),
            ("ref_temp", "abstract", "ref_temp_no"): q(
                f"SELECT ref_temp_no, pubmed, abstract FROM {S}.ref_temp WHERE {DAMAGED.format(col='abstract')}"),
            ("ref_temp", "citation", "ref_temp_no"): q(
                f"SELECT ref_temp_no, pubmed, citation FROM {S}.ref_temp WHERE {DAMAGED.format(col='citation')}"),
        }
        targets = {key: rows for key, rows in targets.items() if key[0] in args.tables}
        authors = [] if "author" not in args.tables else q(
            f"""SELECT a.author_no, a.author_name, r.pubmed FROM {S}.author a
            JOIN {S}.author_editor ae ON ae.author_no = a.author_no
            JOIN {S}.reference r ON r.reference_no = ae.reference_no
            WHERE {DAMAGED.format(col='a.author_name')} AND r.pubmed IS NOT NULL""")
        logger.info("damaged rows: %s; author names: %d",
                    {f"{t}.{c}": len(rows) for (t, c, _k), rows in targets.items()}, len({a[0] for a in authors}))

        pmids = sorted({int(r[1]) for rows in targets.values() for r in rows if r[1]} | {int(r[2]) for r in authors})
        papers = fetch_pubmed(pmids)
        logger.info("PubMed records: %d of %d", len(papers), len(pmids))

        # First pass against the XML; whatever it leaves is tried against the MEDLINE text
        first = {}
        for (table, column, key_col), rows in targets.items():
            for key, pmid, old in rows:
                paper = papers.get(int(pmid)) if pmid else None
                first[(table, column, key)] = patch_damage(old, source_text(paper, column)) if paper else (old, 0, 0)
        leftover = sorted({int(pmid) for (table, column, _k), rows in targets.items() for key, pmid, old in rows
                           if pmid and BAD in first[(table, column, key)][0]})
        medline = fetch_medline(leftover) if leftover else {}
        logger.info("MEDLINE records for the second pass: %d of %d", len(medline), len(leftover))

        plan = []    # dicts: table, column, key_col, key, pmid, old, new, status
        for (table, column, key_col), rows in targets.items():
            for key, pmid, old in rows:
                row = {"table": table, "column": column, "key_col": key_col, "key": key, "pmid": pmid, "old": old}
                new, patched, total = first[(table, column, key)]
                record = medline.get(int(pmid)) if pmid else None
                if record and BAD in new:
                    new, more, _spots = patch_damage(new, source_text(record, column))
                    patched += more
                    total = patched + len(re.findall(f"{BAD}+", new))
                if not papers.get(int(pmid) if pmid else 0) and not record:
                    plan.append({**row, "new": "", "status": "skip: not in PubMed"})
                    continue
                if patched == 0:
                    status = "skip: could not line up with PubMed"
                elif len(new) > COLUMN_LIMITS[column]:
                    status = "skip: repaired text too long for the column"
                elif patched < total:
                    status = f"partial: {patched} of {total} spots"
                else:
                    status = "fix"
                plan.append({**row, "new": new if not status.startswith("skip") else "", "status": status})

        # Authors: the repaired name is the PubMed author on a linked paper that differs only at the "¿"s
        by_author: dict[int, tuple[str, set]] = {}
        for author_no, name, pmid in authors:
            by_author.setdefault(author_no, (name, set()))[1].add(int(pmid))
        for author_no, (name, author_pmids) in by_author.items():
            fits = set()
            for pm in author_pmids:
                for au in papers.get(pm, {}).get("authors", []):
                    candidate = to_db_text(au)[:40]
                    repaired, patched, total = patch_damage(name, au)
                    if patched and patched == total and repaired == candidate:
                        fits.add(candidate)
            status = "fix" if len(fits) == 1 else ("skip: no PubMed author fits" if not fits
                                                   else "skip: several PubMed authors fit")
            plan.append({"table": "author", "column": "author_name", "key_col": "author_no", "key": author_no,
                         "pmid": ",".join(map(str, sorted(author_pmids))), "old": name,
                         "new": fits.pop() if status == "fix" else " | ".join(sorted(fits)), "status": status})

        merged = 0
        if args.apply:
            for p in plan:
                if p["status"].startswith("skip"):
                    continue
                if p["table"] == "author":
                    existing = session.execute(text(f"SELECT author_no FROM {S}.author WHERE author_name = :n"),
                                               {"n": p["new"]}).scalar()
                    if existing:
                        session.execute(text(f"UPDATE {S}.author_editor SET author_no = :good WHERE author_no = :bad"),
                                        {"good": existing, "bad": p["key"]})
                        session.execute(text(f"DELETE FROM {S}.author WHERE author_no = :bad"), {"bad": p["key"]})
                        merged += 1
                        continue
                session.execute(text(f"UPDATE {S}.{p['table']} SET {p['column']} = :new WHERE {p['key_col']} = :key"),
                                {"new": p["new"], "key": p["key"]})
            session.commit()

    with open(args.report, "w", newline="") as fh:
        w = csv.writer(fh, delimiter="\t")
        w.writerow(["table", "column", "key_column", "key", "pmid", "status", "old", "new"])
        for p in plan:
            w.writerow([p["table"], p["column"], p["key_col"], p["key"], p["pmid"], p["status"], p["old"], p["new"]])

    counts: dict[tuple, int] = {}
    for p in plan:
        status = "partial" if p["status"].startswith("partial") else p["status"]
        counts[(f"{p['table']}.{p['column']}", status)] = counts.get((f"{p['table']}.{p['column']}", status), 0) + 1
    print("\n" + ("APPLIED" if args.apply else "DRY RUN (use --apply to write)"))
    for (col, status), n in sorted(counts.items()):
        print(f"  {col:22} {status:45} {n}")
    if args.apply:
        print(f"  authors merged into an existing author: {merged}")
    print("report:", args.report)
    return 0


if __name__ == "__main__":
    sys.exit(main())
