"""
Gene co-expression from the precomputed RNA-seq expression matrix
(scripts/expression/build_expression_matrix_cache.py), for the Gene List
Workbench: a gene's top co-expressed genes, and co-expression between the
genes of a list.

Method (after SPELL, Hibbs et al. 2007): fold changes are log2-transformed
and each condition is centred on its median (removing study-wide offsets).
Within every study with at least MIN_STUDY_CONDITIONS conditions, each gene's
profile is z-scored; a gene that is nearly flat in a study (SD below
MIN_STUDY_SD) or misses too many of its conditions is left out of that study.
Pearson correlations are Fisher z-transformed and standardised within the
study (mean and SD estimated from a sample of genes), so studies where
everything is correlated do not dominate. A pair's score is the sum of its
standardised scores over the studies measuring both genes, divided by
(studies + 1) to shrink pairs seen in few studies; a pair needs
MIN_SHARED_STUDIES studies in common (fewer if the organism has fewer).

Organisms with fewer than MIN_STUDIES usable studies have no co-expression.
"""
from __future__ import annotations

import logging
import threading
import warnings
from collections import defaultdict
from typing import Optional

import numpy as np
from fastapi import HTTPException
from sqlalchemy.orm import Session

from cgd.api.services import expression_service as es
from cgd.models.models import Organism

logger = logging.getLogger(__name__)

MIN_STUDY_CONDITIONS = 6
MIN_STUDIES = 2
MIN_SHARED_STUDIES = 3
MIN_STUDY_COVERAGE = 0.8
MIN_STUDY_SD = 0.15
FC_CLIP = 64.0
SAMPLE_GENES = 500
R_CLIP = 0.999

_models: dict[str, "CoexpressionModel"] = {}
_lock = threading.Lock()


class CoexpressionModel:
    """Per-study standardised profiles of one organism's expression matrix."""

    def __init__(self, fold_changes: np.ndarray, feature_nos: list[int], columns: list[tuple]):
        self.feature_nos = np.asarray(feature_nos)
        self.row_of = {int(f): i for i, f in enumerate(feature_nos)}
        values = np.log2(np.clip(fold_changes, 1 / FC_CLIP, FC_CLIP))
        values = values - np.nanmedian(values, axis=0)

        by_study = defaultdict(list)
        for j, column in enumerate(columns):
            by_study[column[0]].append(j)
        self.studies = []  # (study_id, profiles genes x conditions, usable genes, fisher mean, fisher sd)
        rng = np.random.default_rng(0)
        for study_id, cols in sorted(by_study.items()):
            if len(cols) < MIN_STUDY_CONDITIONS:
                continue
            sub = values[:, cols]
            measured = np.isfinite(sub)
            with warnings.catch_warnings():  # genes not measured in the study give all-NaN rows
                warnings.simplefilter("ignore", RuntimeWarning)
                mean = np.nanmean(sub, axis=1, keepdims=True)
                sd = np.nanstd(sub, axis=1, keepdims=True)
            usable = (measured.mean(axis=1) >= MIN_STUDY_COVERAGE) & (np.nan_to_num(sd[:, 0]) >= MIN_STUDY_SD)
            if usable.sum() < SAMPLE_GENES:
                continue
            profiles = np.where(measured, (sub - mean) / np.where(sd > 0, sd, 1), 0.0) / np.sqrt(len(cols))
            profiles[~usable] = 0.0
            sample = rng.choice(np.flatnonzero(usable), SAMPLE_GENES, replace=False)
            fisher = np.arctanh(np.clip(profiles[sample] @ profiles[usable].T, -R_CLIP, R_CLIP))
            self.studies.append((study_id, profiles, usable, float(fisher.mean()), float(fisher.std())))
        self.min_shared = min(MIN_SHARED_STUDIES, len(self.studies))

    @property
    def available(self) -> bool:
        return len(self.studies) >= MIN_STUDIES

    def scores(self, rows: list[int], targets: Optional[list[int]] = None) -> np.ndarray:
        """Co-expression scores, rows x targets (default: every gene); -inf where not comparable."""
        total = None
        count = None
        for _, profiles, usable, mean, sd in self.studies:
            target_profiles = profiles if targets is None else profiles[targets]
            target_usable = usable if targets is None else usable[targets]
            r = np.clip(profiles[rows] @ target_profiles.T, -R_CLIP, R_CLIP)
            both = usable[rows][:, None] & target_usable[None, :]
            standardised = np.where(both, (np.arctanh(r) - mean) / sd, 0.0)
            total = standardised if total is None else total + standardised
            count = both.astype(int) if count is None else count + both
        score = total / (count + 1)
        score[count < self.min_shared] = -np.inf
        return score


def _hts_key(db: Session, organism_no: int) -> str:
    organism = db.query(Organism).filter(Organism.organism_no == organism_no).first()
    if not organism:
        raise HTTPException(status_code=404, detail=f"Organism not found: {organism_no}")
    return es.ORGANISM_TO_HTS_KEY.get(organism.organism_name, organism.organism_abbrev)


def get_model(db: Session, organism_no: int) -> Optional[CoexpressionModel]:
    """The organism's co-expression model, or None when there is no current expression matrix."""
    hts_key = _hts_key(db, organism_no)
    matrix = es._get_matrix_cache(hts_key)
    if matrix is None:
        return None
    with _lock:
        model = _models.get(hts_key)
        if model is None or model.mtime != matrix["mtime"]:
            inverse = sorted(matrix["row_of"].items(), key=lambda item: item[1])
            model = CoexpressionModel(matrix["fold_changes"], [f for f, _ in inverse], matrix["columns"])
            model.mtime = matrix["mtime"]
            _models[hts_key] = model
            logger.info("Co-expression model for %s: %d studies", hts_key, len(model.studies))
    return model


def require_model(db: Session, organism_no: int) -> CoexpressionModel:
    model = get_model(db, organism_no)
    if model is None or not model.available:
        raise HTTPException(status_code=404, detail="Co-expression is not available for this organism: it needs "
                                                    f"RNA-seq data from at least {MIN_STUDIES} studies with "
                                                    f"{MIN_STUDY_CONDITIONS} or more conditions each.")
    return model


def top_partners(model: CoexpressionModel, feature_no: int, top: int) -> list[tuple[int, float]]:
    """A gene's top co-expressed genes: [(feature_no, score)], best first."""
    row = model.row_of.get(feature_no)
    if row is None:
        return []
    score = model.scores([row])[0]
    score[row] = -np.inf
    best = np.argsort(-score)[:top]
    return [(int(model.feature_nos[i]), round(float(score[i]), 3)) for i in best if np.isfinite(score[i])]


def list_pairs(model: CoexpressionModel, feature_nos: list[int], top: int) -> dict[tuple[int, int], tuple[float, int]]:
    """Pairs of list genes where one is among the other's top co-expressed genes genome-wide.

    Returns {(feature_no, feature_no): (score, best rank)} with the smaller feature_no first.
    """
    present = [f for f in feature_nos if f in model.row_of]
    if len(present) < 2:
        return {}
    rows = [model.row_of[f] for f in present]
    scores = model.scores(rows)
    for i, row in enumerate(rows):
        scores[i, row] = -np.inf
    # rank of every gene in each list gene's partner list (0 = best)
    order = np.argsort(-scores, axis=1)[:, :top]
    list_row = {row: f for row, f in zip(rows, present)}
    pairs: dict[tuple[int, int], tuple[float, int]] = {}
    for i, f in enumerate(present):
        for rank, partner_row in enumerate(order[i]):
            partner = list_row.get(int(partner_row))
            score = scores[i, partner_row]
            if partner is None or not np.isfinite(score):
                continue
            key = (min(f, partner), max(f, partner))
            best = pairs.get(key)
            if best is None or rank < best[1]:
                pairs[key] = (round(float(score), 3), rank + 1)
    return pairs
