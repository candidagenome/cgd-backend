"""Schemas for the AI-derived gene summaries page (see cgd/api/services/ai_annotation_service.py)."""
from __future__ import annotations

from typing import Optional

from pydantic import BaseModel


class AiAnnotationDownload(BaseModel):
    label: str
    url: str


class AiAnnotationSet(BaseModel):
    set_id: str
    method: str  # the AI system, e.g. Sequora
    method_url: Optional[str] = None  # its public page, e.g. https://sequora.bio/
    generated: Optional[str] = None  # when the predictions were made, e.g. 2026-12
    loaded: Optional[str] = None  # when the set was loaded into CGD
    organism_abbrev: str
    organism_name: Optional[str] = None
    gene_count: int
    claim_count: int
    evidence_count: int
    supersedes: list[str] = []  # earlier sets this one replaces for the genes in both
    superseded_by: list[str] = []
    downloads: list[AiAnnotationDownload] = []


class AiAnnotationGene(BaseModel):
    feature_name: str
    gene_name: Optional[str] = None
    curated_description: Optional[str] = None  # the CGD headline, for comparison
    accession: Optional[str] = None
    annotation: str
    confidence: Optional[float] = None
    claim_count: int
