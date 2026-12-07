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
    score: Optional[float] = None  # co-expression score, for co-expressed genes


class ListSourceGenesResponse(BaseModel):
    """Genes of one organism for a list source: a regulator's targets, a domain or a paper."""
    source: str  # "regulator", "domain" or "paper"
    term_id: str
    term_name: str
    organism_no: int
    genes: list[ListSourceGene]


EDGE_TYPES = ("physical", "genetic", "regulation", "coexpression", "shared_go", "domain", "phenotype", "paper")


class NetworkRequest(BaseModel):
    """A gene list to draw as a network."""
    genes: list[str] = Field(..., min_length=1, description="Gene names or systematic names")
    organism_no: int = Field(..., description="Organism number")
    edge_types: list[str] = Field(
        default=["physical", "genetic", "regulation", "coexpression"],
        description="Connections to draw: " + ", ".join(EDGE_TYPES),
    )
    regulation_evidence: RegulationEvidence = Field(default=RegulationEvidence.BINDING)
    neighbors: int = Field(default=0, ge=0, le=50,
                           description="Add up to this many genes outside the list that connect 2+ list genes "
                                       "by interactions or regulation")
    term_nodes: bool = Field(default=False, description="Draw shared terms as nodes instead of gene-gene edges")
    max_terms: int = Field(default=30, ge=1, le=200, description="Term nodes per kind, most list genes first")
    coexpression_top: int = Field(default=50, ge=5, le=200,
                                  description="A co-expression edge joins genes where one is among the "
                                              "other's top N co-expressed genes")
    max_edges: int = Field(default=2000, ge=10, le=5000)


class NetworkNode(BaseModel):
    id: str
    kind: str  # "gene" or "term"
    name: str
    systematic_name: Optional[str] = None
    headline: Optional[str] = None
    in_list: bool = True
    term_type: Optional[str] = None  # term nodes: the edge type
    term_id: Optional[str] = None
    genome_genes: Optional[int] = None  # term nodes: genes of the organism with the term
    degree: int = 0


class NetworkEdge(BaseModel):
    source: str
    target: str
    type: str
    weight: float = 1
    directed: bool = False
    detail: list[str] = []


class NetworkResponse(BaseModel):
    organism_no: int
    list_size: int
    not_found: list[str] = []
    neighbors_added: int = 0
    edge_types: list[str]
    nodes: list[NetworkNode]
    edges: list[NetworkEdge]
    edge_counts: dict[str, int] = {}
    total_edges: int = 0
    notes: list[str] = []
