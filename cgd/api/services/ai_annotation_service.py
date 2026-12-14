"""
AI-predicted gene annotations shown on the locus Summary tab beside the curated description.

Each set is a directory written by scripts/ai_annotations/load_ai_annotations.py under
<AI_ANNOTATION_DATA_DIR>/<organism_abbrev>/<set_id>/ (set.json and annotations.json).
Sets are read from disk and cached until their files change. A missing or unreadable
set never breaks the locus page: the gene is shown without AI annotations. A set whose
set.json lists earlier sets under "supersedes" replaces their predictions for the genes
in both.

The /ai-annotations page lists the sets (list_sets) and each set's genes (list_genes).
"""
from __future__ import annotations

import json
import logging
import time
from pathlib import Path

from sqlalchemy import select
from sqlalchemy.orm import Session

from cgd.core.settings import settings
from cgd.models.models import Feature, Organism
from cgd.schemas.ai_annotation_schema import AiAnnotationDownload, AiAnnotationGene, AiAnnotationSet
from cgd.schemas.locus_schema import AiAnnotationOut

logger = logging.getLogger(__name__)

_sets: dict[Path, dict] = {}  # set directory -> {"mtime", "meta", "by_feature", "claims", "evidence"}
_genes: dict[str, tuple[float, float, list]] = {}  # set_id -> (set mtime, built at, genes)
GENES_TTL_SECONDS = 3600  # gene names and curated descriptions change rarely


def _data_dir() -> Path:
    if settings.ai_annotation_data_dir:
        return Path(settings.ai_annotation_data_dir)
    return Path(settings.cgd_data_dir) / "ai_annotations"


def _load(directory: Path) -> dict:
    # either file may change: set.json alone when a set's metadata (e.g. its method_url) is edited
    mtime = max((directory / name).stat().st_mtime for name in ("annotations.json", "set.json"))
    cached = _sets.get(directory)
    if cached and cached["mtime"] == mtime:
        return cached
    meta = json.loads((directory / "set.json").read_text())
    records = json.loads((directory / "annotations.json").read_text())
    cached = {
        "mtime": mtime, "meta": meta, "by_feature": {r["feature_name"].upper(): r for r in records},
        "claims": sum(len(r.get("claims") or []) for r in records),
        "evidence": sum(len(c.get("evidence") or []) for r in records for c in r.get("claims") or []),
    }
    _sets[directory] = cached
    return cached


def _set_dirs(organism_dir: Path):
    """The loaded set directories of one organism (skipping .new / .prev / .retired copies)."""
    for directory in sorted(organism_dir.iterdir()):
        if "." not in directory.name and (directory / "set.json").is_file():
            yield directory


def get_for_feature(organism_abbrev: str | None, feature_name: str | None) -> list[AiAnnotationOut]:
    """Every loaded AI annotation of a gene, newest set first."""
    if not organism_abbrev or not feature_name:
        return []
    root = _data_dir() / organism_abbrev
    if not root.is_dir():
        return []
    found, superseded = [], set()
    for directory in _set_dirs(root):
        try:
            data = _load(directory)
        except (OSError, ValueError) as exc:
            logger.warning("Skipping AI annotation set %s: %s", directory, exc)
            continue
        record = data["by_feature"].get(feature_name.upper())
        if record:
            meta = data["meta"]
            superseded.update(meta.get("supersedes") or [])
            found.append(AiAnnotationOut(
                set_id=meta["set_id"], method=meta["method"], method_url=meta.get("method_url"),
                generated=meta.get("generated"),
                **{k: record.get(k) for k in ("accession", "annotation", "confidence", "claims")},
            ))
    found = [a for a in found if a.set_id not in superseded]
    return sorted(found, key=lambda a: a.generated or "", reverse=True)


class AiAnnotationSetNotFound(Exception):
    pass


def _downloads(meta: dict) -> list[AiAnnotationDownload]:
    """The download files the loader writes for a set (see write_downloads in load_ai_annotations.py)."""
    base = f"/download/chromosomal_feature_files/{meta['organism_abbrev']}/{meta['organism_abbrev']}_{meta['set_id']}"
    return [
        AiAnnotationDownload(label="AI-derived summaries (one row per gene)",
                             url=f"{base}_ai_predicted_functions.tab"),
        AiAnnotationDownload(label="Claims and evidence (one row per evidence item)",
                             url=f"{base}_ai_predicted_function_evidence.tab"),
    ]


def _loaded_sets() -> list[dict]:
    root = _data_dir()
    if not root.is_dir():
        return []
    loaded = []
    for organism_dir in sorted(p for p in root.iterdir() if p.is_dir()):
        for directory in _set_dirs(organism_dir):
            try:
                loaded.append(_load(directory))
            except (OSError, ValueError) as exc:
                logger.warning("Skipping AI annotation set %s: %s", directory, exc)
    return loaded


def list_sets(db: Session) -> list[AiAnnotationSet]:
    """Every loaded set with its gene, claim and evidence counts, newest first."""
    loaded = _loaded_sets()
    abbrevs = {d["meta"]["organism_abbrev"] for d in loaded}
    names = dict(db.execute(select(Organism.organism_abbrev, Organism.organism_name)
                            .where(Organism.organism_abbrev.in_(abbrevs))).all()) if abbrevs else {}
    superseded_by: dict[str, list[str]] = {}
    for d in loaded:
        for old in d["meta"].get("supersedes") or []:
            superseded_by.setdefault(old, []).append(d["meta"]["set_id"])
    sets = [
        AiAnnotationSet(
            set_id=d["meta"]["set_id"], method=d["meta"]["method"], method_url=d["meta"].get("method_url"),
            generated=d["meta"].get("generated"),
            loaded=d["meta"].get("loaded"), organism_abbrev=d["meta"]["organism_abbrev"],
            organism_name=names.get(d["meta"]["organism_abbrev"]), gene_count=len(d["by_feature"]),
            claim_count=d["claims"], evidence_count=d["evidence"],
            supersedes=d["meta"].get("supersedes") or [], superseded_by=superseded_by.get(d["meta"]["set_id"], []),
            downloads=_downloads(d["meta"]),
        )
        for d in loaded
    ]
    return sorted(sets, key=lambda s: (s.generated or "", s.loaded or ""), reverse=True)


def list_genes(db: Session, set_id: str) -> list[AiAnnotationGene]:
    """A set's genes with their CGD gene name, curated description and AI-derived summary."""
    data = next((d for d in _loaded_sets() if d["meta"]["set_id"] == set_id), None)
    if data is None:
        raise AiAnnotationSetNotFound(f"No AI annotation set {set_id}")
    cached = _genes.get(set_id)
    if cached and cached[0] == data["mtime"] and time.monotonic() - cached[1] < GENES_TTL_SECONDS:
        return cached[2]
    curated = {
        name.upper(): (gene, headline)
        for name, gene, headline in db.execute(
            select(Feature.feature_name, Feature.gene_name, Feature.headline)
            .join(Organism, Organism.organism_no == Feature.organism_no)
            .where(Organism.organism_abbrev == data["meta"]["organism_abbrev"])
        ).all()
    }
    genes = []
    for key, record in data["by_feature"].items():
        gene_name, headline = curated.get(key, (None, None))
        genes.append(AiAnnotationGene(
            feature_name=record["feature_name"], gene_name=gene_name, curated_description=headline,
            accession=record.get("accession"), annotation=record["annotation"],
            confidence=record.get("confidence"), claim_count=len(record.get("claims") or []),
        ))
    genes.sort(key=lambda g: g.feature_name)
    _genes[set_id] = (data["mtime"], time.monotonic(), genes)
    return genes
