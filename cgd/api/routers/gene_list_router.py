"""
Gene List Workbench Router - regulator and protein domain enrichment, gene
lists from a regulator's targets, a protein domain or a paper, the network,
and the Genes, Interactions and Chromosome map tabs.
"""
from __future__ import annotations

from fastapi import APIRouter, Depends, Query
from sqlalchemy.orm import Session

from cgd.api.services import gene_list_details_service, gene_list_network_service, gene_list_service
from cgd.db.deps import get_db
from cgd.schemas.gene_list_schema import (
    ChromosomeMapResponse,
    GeneListEnrichmentRequest,
    GeneListEnrichmentResponse,
    GeneListInteractionsResponse,
    GeneListRequest,
    GeneTableResponse,
    ListSourceGenesResponse,
    ListSourceTermsResponse,
    NetworkRequest,
    NetworkResponse,
    RegulationEvidence,
)

router = APIRouter(prefix="/api/gene-list", tags=["gene-list"])


@router.post("/enrichment/regulators", response_model=GeneListEnrichmentResponse)
def regulator_enrichment(request: GeneListEnrichmentRequest, db: Session = Depends(get_db)):
    """
    Transcriptional regulators with more targets in the gene list than expected.

    Associations come from PathoYeastract and CGD curation; `evidence` limits
    them to DNA binding or expression evidence.
    """
    return gene_list_service.regulator_enrichment(db, request)


@router.post("/enrichment/domains", response_model=GeneListEnrichmentResponse)
def domain_enrichment(request: GeneListEnrichmentRequest, db: Session = Depends(get_db)):
    """InterPro protein domains over-represented in the gene list."""
    return gene_list_service.domain_enrichment(db, request)


@router.get("/regulators", response_model=ListSourceTermsResponse)
def list_regulators(
    organism_no: int = Query(..., description="Organism number"),
    evidence: RegulationEvidence = Query(RegulationEvidence.ANY),
    db: Session = Depends(get_db),
):
    """Every transcriptional regulator of an organism with its number of documented targets."""
    return gene_list_service.list_regulators(db, organism_no, evidence)


@router.get("/regulators/{regulator}/targets", response_model=ListSourceGenesResponse)
def regulator_targets(
    regulator: str,
    organism_no: int = Query(..., description="Organism number"),
    evidence: RegulationEvidence = Query(RegulationEvidence.ANY),
    db: Session = Depends(get_db),
):
    """The documented targets of a regulator (gene or systematic name)."""
    return gene_list_service.regulator_targets(db, regulator, organism_no, evidence)


@router.get("/domains", response_model=ListSourceTermsResponse)
def search_domains(
    organism_no: int = Query(..., description="Organism number"),
    q: str = Query("", description="InterPro accession or words of its name"),
    limit: int = Query(50, ge=1, le=500),
    db: Session = Depends(get_db),
):
    """InterPro domains of an organism matching the query, most genes first."""
    return gene_list_service.search_domains(db, organism_no, q, limit)


@router.get("/domains/{accession}/genes", response_model=ListSourceGenesResponse)
def domain_genes(
    accession: str,
    organism_no: int = Query(..., description="Organism number"),
    db: Session = Depends(get_db),
):
    """The genes of an organism with an InterPro domain."""
    return gene_list_service.domain_genes(db, accession, organism_no)


@router.get("/papers/{pmid}/genes", response_model=ListSourceGenesResponse)
def paper_genes(
    pmid: int,
    organism_no: int = Query(..., description="Organism number"),
    db: Session = Depends(get_db),
):
    """The Literature Guide genes of a paper (by PubMed ID) for one organism."""
    return gene_list_service.paper_genes(db, pmid, organism_no)


@router.post("/network", response_model=NetworkResponse)
def network(request: NetworkRequest, db: Session = Depends(get_db)):
    """
    How the genes of a list are connected: interactions, regulation,
    co-expression, and shared GO terms, protein domains, phenotypes or papers.
    """
    return gene_list_network_service.get_network(db, request)


@router.get("/coexpression/{gene}/genes", response_model=ListSourceGenesResponse)
def coexpressed_genes(
    gene: str,
    organism_no: int = Query(..., description="Organism number"),
    top: int = Query(25, ge=5, le=200, description="How many co-expressed genes"),
    db: Session = Depends(get_db),
):
    """A gene and its top co-expressed genes across CGD's RNA-seq studies (best first)."""
    return gene_list_network_service.coexpressed_genes(db, gene, organism_no, top)


@router.post("/genes", response_model=GeneTableResponse)
def gene_table(request: GeneListRequest, db: Session = Depends(get_db)):
    """
    One row per list gene: identifiers, description, location, GO terms by
    aspect, phenotypes, interaction partner counts, regulators and targets,
    InterPro domains and Literature Guide paper count.
    """
    return gene_list_details_service.gene_table(db, request)


@router.post("/interactions", response_model=GeneListInteractionsResponse)
def list_interactions(request: GeneListRequest, db: Session = Depends(get_db)):
    """Each list gene's interaction partners, one row per gene, partner and kind (physical or genetic)."""
    return gene_list_details_service.list_interactions(db, request)


@router.post("/chromosome-map", response_model=ChromosomeMapResponse)
def chromosome_map(request: GeneListRequest, db: Session = Depends(get_db)):
    """The organism's chromosomes (or contigs) with their lengths, and the list genes' coordinates."""
    return gene_list_details_service.chromosome_map(db, request)
