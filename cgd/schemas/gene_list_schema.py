"""
Gene List Workbench schemas: regulator and protein domain enrichment, and
building a gene list from a regulator's targets, a protein domain or a paper.
"""
from __future__ import annotations

from enum import Enum
from typing import Optional

from pydantic import BaseModel, Field

from cgd.schemas.phenotype_enrichment_schema import GeneHit, MultipleCorrectionMethod


class RegulationEvidence(str, Enum):
    """Which regulatory associations count: any, DNA binding (direct) or expression (indirect)."""
    ANY = "any"
    BINDING = "binding"
    EXPRESSION = "expression"


class GeneListEnrichmentRequest(BaseModel):
    """A gene list to test for over-represented regulators or protein domains."""
    genes: list[str] = Field(..., min_length=1, description="Gene names or systematic names")
    organism_no: int = Field(..., description="Organism number")
    background_genes: Optional[list[str]] = Field(
        default=None, description="Custom background (default: all genes of the organism)"
    )
    p_value_cutoff: float = Field(default=0.05, ge=0.0, le=1.0, description="Cutoff on the corrected p-value")
    correction_method: MultipleCorrectionMethod = Field(default=MultipleCorrectionMethod.BENJAMINI_HOCHBERG)
    min_genes_in_term: int = Field(default=2, ge=1, description="Fewest list genes a term needs")
    evidence: RegulationEvidence = Field(
        default=RegulationEvidence.ANY, description="Regulator enrichment only: which associations count"
    )


class EnrichedTerm(BaseModel):
    """A regulator or protein domain over-represented in the list."""
    term_id: str  # regulator systematic name, or InterPro accession
    term_name: str  # regulator gene name (or systematic name), or InterPro description
    query_count: int
    query_total: int
    background_count: int
    background_total: int
    fold_enrichment: float
    p_value: float
    fdr: Optional[float] = None
    genes: list[GeneHit]


class GeneListEnrichmentResponse(BaseModel):
    """Result of a regulator or protein domain enrichment."""
    success: bool
    error: Optional[str] = None
    category: str  # "regulator" or "domain"
    query_genes_submitted: int = 0
    query_genes_found: int = 0
    query_genes_annotated: int = 0  # list genes with any regulator / any domain
    query_genes_not_found: list[str] = []
    background_size: int = 0
    background_type: str = "default"
    p_value_cutoff: float = 0.05
    correction_method: str = "bh"
    terms_tested: int = 0
    enriched_terms: list[EnrichedTerm] = []
    warnings: list[str] = []


class ListSourceTerm(BaseModel):
    """A regulator or protein domain a list can be built from."""
    term_id: str
    term_name: str
    gene_count: int


class ListSourceTermsResponse(BaseModel):
    organism_no: int
    terms: list[ListSourceTerm]


class ListSourceGene(BaseModel):
    feature_no: int
    feature_name: str
    gene_name: Optional[str] = None


class ListSourceGenesResponse(BaseModel):
    """Genes of one organism for a list source: a regulator's targets, a domain or a paper."""
    source: str  # "regulator", "domain" or "paper"
    term_id: str
    term_name: str
    organism_no: int
    genes: list[ListSourceGene]
