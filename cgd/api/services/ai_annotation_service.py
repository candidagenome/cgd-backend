"""
AI-predicted gene annotations shown on the locus Summary tab beside the curated description.

Each set is a directory written by scripts/ai_annotations/load_ai_annotations.py under
<AI_ANNOTATION_DATA_DIR>/<organism_abbrev>/<set_id>/ (set.json and annotations.json).
Sets are read from disk and cached until their files change. A missing or unreadable
set never breaks the locus page: the gene is shown without AI annotations. A set whose
set.json lists earlier sets under "supersedes" replaces their predictions for the genes
in both.
"""
from __future__ import annotations

import json
import logging
from pathlib import Path

from cgd.core.settings import settings
from cgd.schemas.locus_schema import AiAnnotationOut

logger = logging.getLogger(__name__)

_sets: dict[Path, dict] = {}  # set directory -> {"mtime", "meta", "by_feature"}


def _data_dir() -> Path:
    if settings.ai_annotation_data_dir:
        return Path(settings.ai_annotation_data_dir)
    return Path(settings.cgd_data_dir) / "ai_annotations"


def _load(directory: Path) -> dict:
    mtime = (directory / "annotations.json").stat().st_mtime
    cached = _sets.get(directory)
    if cached and cached["mtime"] == mtime:
        return cached
    meta = json.loads((directory / "set.json").read_text())
    records = json.loads((directory / "annotations.json").read_text())
    cached = {"mtime": mtime, "meta": meta, "by_feature": {r["feature_name"].upper(): r for r in records}}
    _sets[directory] = cached
    return cached


def get_for_feature(organism_abbrev: str | None, feature_name: str | None) -> list[AiAnnotationOut]:
    """Every loaded AI annotation of a gene, newest set first."""
    if not organism_abbrev or not feature_name:
        return []
    root = _data_dir() / organism_abbrev
    if not root.is_dir():
        return []
    found, superseded = [], set()
    for directory in sorted(root.iterdir()):
        if "." in directory.name or not (directory / "set.json").is_file():
            continue  # .new / .prev copies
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
                set_id=meta["set_id"], method=meta["method"], generated=meta.get("generated"),
                **{k: record.get(k) for k in ("accession", "annotation", "confidence", "claims")},
            ))
    found = [a for a in found if a.set_id not in superseded]
    return sorted(found, key=lambda a: a.generated or "", reverse=True)
