#!/usr/bin/env python3
"""
Load a set of AI-predicted gene annotations into the files the locus page reads.

A set is one batch of predictions from one AI system for one organism, delivered as
a workbook with three sheets:

    Annotations   one row per gene: NCBI accession, CGD systematic name, the
                  predicted annotation and its mean confidence
    Claims        the individual claims behind each annotation, with type and
                  confidence
    Evidence      the evidence cited for each claim (source, source ID, text)

Internal review columns (rubric scores and reviewer comments) and trace paths are
not carried over. The set is written to
<AI_ANNOTATION_DATA_DIR>/<organism_abbrev>/<set_id>/:

    set.json           metadata: method, organism, date, gene count
    annotations.json   one record per gene with its claims and evidence
    source/            the workbook as delivered (provenance)

The directory is built as <set_id>.new and swapped in, keeping the previous load
as <set_id>.prev. The API picks up the new files without a restart; search picks
them up at the next Elasticsearch reindex (nightly, or run it by hand).

Two tab-delimited download files are written to --download-dir (default
<CGD_DATA_DIR>/downloads/chromosomal_feature_files/<organism_abbrev>, served at
/download/chromosomal_feature_files/<organism_abbrev>/), each headed by a note
that the content is AI-generated and not curated:

    <organism>_<set_id>_ai_predicted_functions.tab          one row per gene
    <organism>_<set_id>_ai_predicted_function_evidence.tab  one row per evidence item

Usage:
    python scripts/ai_annotations/load_ai_annotations.py \\
        --set-id sequora_cauris_2026 --organism C_auris_B8441 \\
        --method Sequora --method-url https://sequora.bio/ --generated 2026-12 \\
        --source Cauris_species_full.xlsx
"""
from __future__ import annotations

import argparse
import json
import logging
import os
import shutil
import sys
from datetime import date
from pathlib import Path

import openpyxl
from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parents[2]
load_dotenv(PROJECT_ROOT / ".env")

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)

ANNOTATION_COLUMNS = {
    "feature_name": "CGD Systematic Name",
    "accession": "NCBI Accession",
    "annotation": "Sequora Annotation",
    "confidence": "Mean Confidence",
}
CLAIM_COLUMNS = {
    "feature_name": "CGD Systematic Name",
    "claim": "Claim #",
    "type": "Claim Type",
    "confidence": "Confidence",
    "statement": "Statement",
}
EVIDENCE_COLUMNS = {
    "feature_name": "CGD Systematic Name",
    "claim": "Claim #",
    "type": "Evidence Type",
    "source": "Source",
    "source_id": "Source ID",
    "description": "Description",
}


def data_root() -> Path:
    if os.getenv("AI_ANNOTATION_DATA_DIR"):
        return Path(os.environ["AI_ANNOTATION_DATA_DIR"])
    return Path(os.getenv("CGD_DATA_DIR", "/data")) / "ai_annotations"


def read_sheet(workbook, name: str, columns: dict[str, str]) -> list[dict]:
    """Rows of a sheet as dicts keyed by our field names; rows without a gene are skipped."""
    rows = list(workbook[name].iter_rows(values_only=True))
    header = [str(h).strip() if h is not None else "" for h in rows[0]]
    missing = [c for c in columns.values() if c not in header]
    if missing:
        sys.exit(f"Sheet '{name}' lacks columns {missing}")
    index = {field: header.index(column) for field, column in columns.items()}
    records = []
    for row in rows[1:]:
        record = {field: row[i] for field, i in index.items()}
        if record["feature_name"]:
            records.append({k: v.strip() if isinstance(v, str) else v for k, v in record.items()})
    return records


def download_root(organism: str) -> Path:
    return Path(os.getenv("CGD_DATA_DIR", "/data")) / "downloads" / "chromosomal_feature_files" / organism


def cell(value) -> str:
    """A value as one tab-delimited field."""
    if value is None:
        return ""
    return " ".join(str(value).split())


def write_tab(path: Path, notes: list[str], header: list[str], rows: list[list]) -> None:
    staging = path.with_name(path.name + ".new")
    with staging.open("w", encoding="utf-8") as out:
        out.writelines(f"! {line}\n" if line else "!\n" for line in notes)
        out.write("\t".join(header) + "\n")
        out.writelines("\t".join(cell(v) for v in row) + "\n" for row in rows)
    staging.rename(path)


def write_downloads(directory: Path, meta: dict, records: list[dict]) -> None:
    prefix = f"{meta['organism_abbrev']}_{meta['set_id']}"
    records = sorted(records, key=lambda r: r["feature_name"])
    notes = [
        f"AI-derived gene summaries for {meta['organism_abbrev']}: {meta['gene_count']} genes",
        f"Predicted by {meta['method']} ({meta['generated']}); loaded into CGD {meta['loaded']}",
        "",
        "These predictions were generated by an AI system from sequence and database",
        "evidence. They are NOT curated CGD descriptions and have not been reviewed by",
        "CGD curators; the curated description of each gene is in the chromosomal",
        "feature file in this directory.",
        "",
    ]
    write_tab(
        directory / f"{prefix}_ai_predicted_functions.tab",
        notes + ["Mean confidence is the average confidence of the claims behind the summary,",
                 "from 0 to 1; higher is better.", ""],
        ["CGD systematic name", "NCBI accession", "AI-derived summary", "Mean confidence"],
        [[r["feature_name"], r["accession"], r["annotation"], r["confidence"]] for r in records],
    )
    write_tab(
        directory / f"{prefix}_ai_predicted_function_evidence.tab",
        notes + ["One row per evidence item cited for each claim behind a summary.",
                 "Claim confidence runs from 0 to 1; higher is better.", ""],
        ["CGD systematic name", "Claim #", "Claim type", "Claim confidence", "Claim",
         "Evidence type", "Evidence source", "Evidence source ID", "Evidence description"],
        [[r["feature_name"], c["number"], c["type"], c["confidence"], c["statement"],
          e.get("type"), e.get("source"), e.get("source_id"), e.get("description")]
         for r in records for c in r["claims"] for e in (c["evidence"] or [{}])],
    )
    logger.info("Wrote download files %s_ai_predicted_*.tab to %s", prefix, directory)


def to_float(value) -> float | None:
    try:
        return round(float(value), 3)
    except (TypeError, ValueError):
        return None


def to_int(value) -> int | None:
    try:
        return int(float(value))
    except (TypeError, ValueError):
        return None


def build(source: Path) -> list[dict]:
    workbook = openpyxl.load_workbook(source, read_only=True, data_only=True)
    annotations = read_sheet(workbook, "Annotations", ANNOTATION_COLUMNS)
    claims = read_sheet(workbook, "Claims", CLAIM_COLUMNS)
    evidence = read_sheet(workbook, "Evidence", EVIDENCE_COLUMNS)

    evidence_by_claim: dict[tuple[str, int], list[dict]] = {}
    for e in evidence:
        evidence_by_claim.setdefault((e["feature_name"], to_int(e["claim"])), []).append({
            "type": e["type"], "source": e["source"],
            "source_id": str(e["source_id"]) if e["source_id"] not in (None, "", "N/A") else None,
            "description": e["description"],
        })
    claims_by_gene: dict[str, list[dict]] = {}
    for c in claims:
        number = to_int(c["claim"])
        claims_by_gene.setdefault(c["feature_name"], []).append({
            "number": number, "type": c["type"], "confidence": to_float(c["confidence"]),
            "statement": c["statement"], "evidence": evidence_by_claim.get((c["feature_name"], number), []),
        })

    records, seen = [], set()
    for a in annotations:
        name = a["feature_name"]
        if name in seen:
            sys.exit(f"{name} appears twice in the Annotations sheet")
        seen.add(name)
        if not a["annotation"]:
            logger.warning("%s has no annotation; skipped", name)
            continue
        records.append({
            "feature_name": name, "accession": a["accession"], "annotation": a["annotation"],
            "confidence": to_float(a["confidence"]),
            "claims": sorted(claims_by_gene.get(name, []), key=lambda c: c["number"] or 0),
        })
    orphans = set(claims_by_gene) - seen
    if orphans:
        logger.warning("%d genes have claims but no annotation: %s", len(orphans), sorted(orphans)[:5])
    return records


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--set-id", required=True, help="e.g. sequora_cauris_2026")
    parser.add_argument("--organism", required=True, help="CGD organism_abbrev, e.g. C_auris_B8441")
    parser.add_argument("--method", required=True, help="name of the AI system, e.g. Sequora")
    parser.add_argument("--generated", required=True, help="when the predictions were made, e.g. 2026-12")
    parser.add_argument("--source", required=True, type=Path, help="the delivered .xlsx workbook")
    parser.add_argument("--method-url", help="public page of the AI system or its publication, linked from "
                                             "its name on CGD pages, e.g. https://sequora.bio/")
    parser.add_argument("--supersedes", action="append", default=[], metavar="SET_ID",
                        help="an earlier set of the same organism whose predictions this set replaces for "
                             "the genes in both (repeatable); the earlier set's download files are kept")
    parser.add_argument("--download-dir", type=Path,
                        help="where to write the download files (default: the organism's chromosomal feature "
                             "file directory; skipped if it does not exist)")
    args = parser.parse_args()

    records = build(args.source)
    meta = {
        "set_id": args.set_id, "organism_abbrev": args.organism, "method": args.method,
        "generated": args.generated, "loaded": date.today().isoformat(), "gene_count": len(records),
        "source_file": args.source.name,
    }
    if args.method_url:
        meta["method_url"] = args.method_url
    if args.supersedes:
        meta["supersedes"] = args.supersedes

    final = data_root() / args.organism / args.set_id
    staging = final.with_name(f"{args.set_id}.new")
    previous = final.with_name(f"{args.set_id}.prev")
    shutil.rmtree(staging, ignore_errors=True)
    (staging / "source").mkdir(parents=True)
    shutil.copy2(args.source, staging / "source" / args.source.name)
    (staging / "set.json").write_text(json.dumps(meta, indent=2) + "\n")
    (staging / "annotations.json").write_text(json.dumps(records, indent=1, ensure_ascii=False) + "\n")
    if final.exists():
        shutil.rmtree(previous, ignore_errors=True)
        final.rename(previous)
    staging.rename(final)
    claims = sum(len(r["claims"]) for r in records)
    evidence = sum(len(c["evidence"]) for r in records for c in r["claims"])
    logger.info("Loaded %s: %d genes, %d claims, %d evidence items -> %s",
                args.set_id, len(records), claims, evidence, final)

    download_dir = args.download_dir or download_root(args.organism)
    if download_dir.is_dir():
        write_downloads(download_dir, meta, records)
    else:
        logger.warning("No download directory %s; download files not written", download_dir)


if __name__ == "__main__":
    main()
