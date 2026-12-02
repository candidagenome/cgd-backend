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
as <set_id>.prev. The API picks up the new files without a restart.

Usage:
    python scripts/ai_annotations/load_ai_annotations.py \\
        --set-id sequora_cauris_2026 --organism C_auris_B8441 \\
        --method Sequora --generated 2026-12 --source Cauris_hiqual_full.xlsx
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
    args = parser.parse_args()

    records = build(args.source)
    meta = {
        "set_id": args.set_id, "organism_abbrev": args.organism, "method": args.method,
        "generated": args.generated, "loaded": date.today().isoformat(), "gene_count": len(records),
        "source_file": args.source.name,
    }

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


if __name__ == "__main__":
    main()
