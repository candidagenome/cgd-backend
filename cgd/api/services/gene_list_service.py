"""
Gene List Workbench service: transcriptional regulator and protein domain
(InterPro) enrichment for a gene list, and building a list from a
regulator's targets, a protein domain or a paper's Literature Guide genes.

Regulators come from the PathoYeastract files the Regulation tab reads (each
regulator's documented targets, flagged by DNA binding / expression evidence)
plus CGD's own REGULATION rows (curated and phenotype-derived). Domains come
from PROTEIN_DETAIL rows linked to an InterPro DBXREF.

Enrichment follows the phenotype enrichment: hypergeometric test over the
same default background, then Bonferroni or Benjamini-Hochberg correction.
"""
from __future__ import annotations

import json
import logging
import threading
import time
from collections import defaultdict
from typing import Callable, Optional

from fastapi import HTTPException
from sqlalchemy import func, text
from sqlalchemy.orm import Session

from cgd.api.services import phenotype_enrichment_service as pe
from cgd.api.services.go_service import locus_features
from cgd.api.services.regulation_service import _data_dir as regulation_data_dir
from cgd.models.models import Feature, Organism, Reference, RefProperty, RefpropFeat, Regulation
from cgd.schemas.gene_list_schema import (
    EnrichedTerm,
    GeneListEnrichmentRequest,
    GeneListEnrichmentResponse,
    ListSourceGene,
    ListSourceGenesResponse,
    ListSourceTerm,
    ListSourceTermsResponse,
    RegulationEvidence,
)
from cgd.schemas.phenotype_enrichment_schema import GeneHit

logger = logging.getLogger(__name__)

CACHE_SECONDS = 600
REGULATORS_FILE = "_regulators.json"

_cache: dict[tuple, tuple[float, object]] = {}
_cache_lock = threading.Lock()


def _cached(key: tuple, build: Callable[[], object], seconds: int = CACHE_SECONDS):
    """A per-process cache: the value for key, rebuilt when older than seconds."""
    now = time.time()
    with _cache_lock:
        hit = _cache.get(key)
    if hit and now - hit[0] < seconds:
        return hit[1]
    value = build()
    with _cache_lock:
        _cache[key] = (now, value)
    return value


class _Names:
    """One organism's features by systematic name, and gene/systematic name lookups."""

    def __init__(self, rows):
        self.by_no = {no: (name, gene) for no, name, gene in rows}
        self.no_by_name = {name.upper(): no for no, name, gene in rows}
        self.no_by_gene = {}
        for no, name, gene in rows:
            if gene and not name.lower().startswith("orf19"):
                self.no_by_gene.setdefault(gene.upper(), no)

    def feature_no(self, orf: str) -> Optional[int]:
        """The feature for a systematic name; a C. albicans _B allele maps to its _A twin."""
        key = orf.upper()
        if key.endswith("_B") and key[:-2] + "_A" in self.no_by_name:
            key = key[:-2] + "_A"
        return self.no_by_name.get(key)

    def lookup(self, name: str) -> Optional[int]:
        key = name.strip().upper()
        return self.no_by_gene.get(key) or self.feature_no(key)

    def label(self, feature_no: int) -> str:
        name, gene = self.by_no.get(feature_no, (str(feature_no), None))
        return gene or name

    def hit(self, feature_no: int) -> GeneHit:
        name, gene = self.by_no.get(feature_no, (str(feature_no), None))
        return GeneHit(feature_no=feature_no, systematic_name=name, gene_name=gene)


def _names(db: Session, organism_no: int) -> _Names:
    return _cached(("names", organism_no), lambda: _Names(
        db.query(Feature.feature_no, Feature.feature_name, Feature.gene_name)
        .filter(Feature.organism_no == organism_no)
        .filter(func.lower(Feature.feature_type) != "allele")
        .all()
    ))


def _organism_abbrev(db: Session, organism_no: int) -> str:
    organism = db.query(Organism).filter(Organism.organism_no == organism_no).first()
    if not organism:
        raise HTTPException(status_code=404, detail=f"Organism not found: {organism_no}")
    return organism.organism_abbrev


# --- Regulators ---------------------------------------------------------------------------------------

def _pathoyeastract_targets(abbrev: str) -> dict[str, dict[str, set[str]]]:
    """PathoYeastract regulators of a species: {regulator ORF: {target ORF: {"binding", "expression"}}}.

    Read from each regulator's own file (its documented targets), cached until
    the loader rewrites _regulators.json.
    """
    species_dir = regulation_data_dir() / abbrev
    regulators_file = species_dir / REGULATORS_FILE
    if not regulators_file.exists():
        return {}
    mtime = regulators_file.stat().st_mtime

    def build():
        out: dict[str, dict[str, set[str]]] = {}
        for tf_orf in json.loads(regulators_file.read_text()):
            path = species_dir / f"{tf_orf}.json"
            try:
                tf = json.loads(path.read_text()).get("tf") or {}
            except (OSError, ValueError):
                continue
            targets = {}
            for target in tf.get("targets") or []:
                if not target.get("documented"):
                    continue  # predicted (consensus) targets don't count
                kinds = {k for k in ("binding", "expression") if target.get(k)}
                targets[target["orf"]] = kinds
            out[tf_orf] = targets
        return out

    return _cached(("pathoyeastract", abbrev, mtime), build, seconds=86400)


def regulation_pairs(db: Session, organism_no: int) -> dict[tuple[int, int], set[str]]:
    """{(regulator feature_no, target feature_no): {"binding", "expression"}} for one organism.

    PathoYeastract documented associations plus CGD REGULATION rows (curated
    and phenotype-derived); cached for CACHE_SECONDS.
    """

    def build():
        names = _names(db, organism_no)
        pairs: dict[tuple[int, int], set[str]] = defaultdict(set)
        for tf_orf, targets in _pathoyeastract_targets(_organism_abbrev(db, organism_no)).items():
            tf_no = names.feature_no(tf_orf)
            if tf_no is None:
                continue
            for target_orf, kinds in targets.items():
                target_no = names.feature_no(target_orf)
                if target_no is not None and kinds:
                    pairs[(tf_no, target_no)] |= kinds
        kind = {"Direct": "binding", "Indirect": "expression"}
        for tf_no, target_no, evidence_code in (
            db.query(Regulation.tf_feature_no, Regulation.target_feature_no, Regulation.evidence_code)
            .join(Feature, Feature.feature_no == Regulation.tf_feature_no)
            .filter(Feature.organism_no == organism_no)
            .all()
        ):
            if evidence_code in kind:
                pairs[(tf_no, target_no)].add(kind[evidence_code])
        return dict(pairs)

    return _cached(("regulation_pairs", organism_no), build)


def _regulator_annotations(db: Session, organism_no: int,
                           evidence: RegulationEvidence) -> dict[int, set[int]]:
    """{target feature_no: {regulator feature_no}} for one organism and evidence kind."""
    wanted = {"binding", "expression"} if evidence == RegulationEvidence.ANY else {evidence.value}
    annotations: dict[int, set[int]] = defaultdict(set)
    for (tf_no, target_no), kinds in regulation_pairs(db, organism_no).items():
        if kinds & wanted:
            annotations[target_no].add(tf_no)
    return annotations


def list_regulators(db: Session, organism_no: int,
                    evidence: RegulationEvidence = RegulationEvidence.ANY) -> ListSourceTermsResponse:
    """Every regulator of an organism with its number of targets, by name."""
    names = _names(db, organism_no)
    targets: dict[int, set[int]] = defaultdict(set)
    for target_no, tf_nos in _regulator_annotations(db, organism_no, evidence).items():
        for tf_no in tf_nos:
            targets[tf_no].add(target_no)
    terms = [
        ListSourceTerm(term_id=names.by_no[tf_no][0], term_name=names.label(tf_no), gene_count=len(genes))
        for tf_no, genes in targets.items()
    ]
    terms.sort(key=lambda t: t.term_name.upper())
    return ListSourceTermsResponse(organism_no=organism_no, terms=terms)


def regulator_targets(db: Session, regulator: str, organism_no: int,
                      evidence: RegulationEvidence = RegulationEvidence.ANY) -> ListSourceGenesResponse:
    """The documented targets of one regulator (gene or systematic name)."""
    names = _names(db, organism_no)
    tf_no = names.lookup(regulator)
    if tf_no is None:
        raise HTTPException(status_code=404, detail=f"Regulator not found: {regulator}")
    target_nos = {t for t, tfs in _regulator_annotations(db, organism_no, evidence).items() if tf_no in tfs}
    return ListSourceGenesResponse(
        source="regulator",
        term_id=names.by_no[tf_no][0],
        term_name=names.label(tf_no),
        organism_no=organism_no,
        genes=_genes(db, organism_no, target_nos),
    )


# --- Protein domains ----------------------------------------------------------------------------------

def _domain_rows(db: Session, organism_no: int) -> tuple[dict[int, set[str]], dict[str, str]]:
    """({feature_no: {InterPro accession}}, {accession: description}) for one organism."""

    def build():
        rows = db.execute(text(
            "SELECT DISTINCT pi.feature_no, d.dbxref_id, d.description "
            "FROM MULTI.protein_detail pd "
            "JOIN MULTI.protein_info pi ON pi.protein_info_no = pd.protein_info_no "
            "JOIN MULTI.feature f ON f.feature_no = pi.feature_no "
            "JOIN MULTI.dbxref d ON TO_CHAR(d.dbxref_no) = pd.interpro_dbxref_id "
            "WHERE f.organism_no = :organism_no AND d.dbxref_type = 'InterPro ID'"
        ), {"organism_no": organism_no}).fetchall()
        annotations: dict[int, set[str]] = defaultdict(set)
        descriptions: dict[str, str] = {}
        for feature_no, accession, description in rows:
            annotations[feature_no].add(accession)
            descriptions[accession] = description or accession
        return dict(annotations), descriptions

    return _cached(("domains", organism_no), build, seconds=3600)


def search_domains(db: Session, organism_no: int, query: str = "", limit: int = 50) -> ListSourceTermsResponse:
    """InterPro domains of an organism matching an accession or words of the description, most genes first."""
    annotations, descriptions = _domain_rows(db, organism_no)
    counts: dict[str, int] = defaultdict(int)
    for accessions in annotations.values():
        for accession in accessions:
            counts[accession] += 1
    words = query.lower().split()
    terms = [
        ListSourceTerm(term_id=acc, term_name=descriptions[acc], gene_count=n)
        for acc, n in counts.items()
        if all(w in f"{acc} {descriptions[acc]}".lower() for w in words)
    ]
    terms.sort(key=lambda t: (-t.gene_count, t.term_name.upper()))
    return ListSourceTermsResponse(organism_no=organism_no, terms=terms[:limit])


def domain_genes(db: Session, accession: str, organism_no: int) -> ListSourceGenesResponse:
    """The genes of an organism with one InterPro domain."""
    annotations, descriptions = _domain_rows(db, organism_no)
    accession = accession.strip().upper()
    if accession not in descriptions:
        raise HTTPException(status_code=404, detail=f"No genes with InterPro domain {accession}")
    feature_nos = {f for f, accessions in annotations.items() if accession in accessions}
    return ListSourceGenesResponse(
        source="domain", term_id=accession, term_name=descriptions[accession],
        organism_no=organism_no, genes=_genes(db, organism_no, feature_nos),
    )


# --- Papers -------------------------------------------------------------------------------------------

def paper_genes(db: Session, pmid: int, organism_no: int) -> ListSourceGenesResponse:
    """The Literature Guide genes of a paper, for one organism."""
    reference = db.query(Reference).filter(Reference.pubmed == pmid).first()
    if not reference:
        raise HTTPException(status_code=404, detail=f"Paper not in CGD: PMID {pmid}")
    feature_nos = {
        row.feature_no for row in
        db.query(RefpropFeat.feature_no)
        .join(RefProperty, RefProperty.ref_property_no == RefpropFeat.ref_property_no)
        .join(Feature, Feature.feature_no == RefpropFeat.feature_no)
        .filter(RefProperty.reference_no == reference.reference_no)
        .filter(RefProperty.property_type == "literature_topic")
        .filter(Feature.organism_no == organism_no)
        .distinct()
        .all()
    }
    return ListSourceGenesResponse(
        source="paper", term_id=str(pmid), term_name=reference.citation or f"PMID {pmid}",
        organism_no=organism_no, genes=_genes(db, organism_no, feature_nos),
    )


def _genes(db: Session, organism_no: int, feature_nos: set[int]) -> list[ListSourceGene]:
    return [
        ListSourceGene(feature_no=f.feature_no, feature_name=f.feature_name, gene_name=f.gene_name)
        for f in locus_features(db, organism_no, feature_nos)
    ]


def resolve_list(db: Session, genes: list[str], organism_no: int) -> tuple[list[int], list[str]]:
    """A pasted list's loci (feature_nos, in order, once each) and the entries not found.

    C. albicans _B alleles are counted as their _A twin, the record annotations use.
    """
    feature_nos, not_found = pe._get_feature_nos_for_genes(db, genes, organism_no)
    names = _names(db, organism_no)
    return list(dict.fromkeys(
        (names.feature_no(names.by_no[f][0]) or f) if f in names.by_no else f for f in feature_nos
    )), not_found


# --- Enrichment ---------------------------------------------------------------------------------------

def _enrich(db: Session, request: GeneListEnrichmentRequest, category: str,
            annotations: dict[int, set], term_name: Callable[[object], str],
            term_id: Callable[[object], str]) -> GeneListEnrichmentResponse:
    """Hypergeometric enrichment of a gene list over term annotations ({feature_no: {term}})."""
    base = {"category": category, "query_genes_submitted": len(request.genes),
            "p_value_cutoff": request.p_value_cutoff, "correction_method": request.correction_method.value}

    query_nos, not_found = resolve_list(db, request.genes, request.organism_no)
    names = _names(db, request.organism_no)
    if not query_nos:
        return GeneListEnrichmentResponse(success=False, error="No valid genes found in the database",
                                          query_genes_not_found=not_found, **base)

    background, background_type, warnings = pe.build_background(db, request.organism_no, request.background_genes)
    background_set = set(background)
    query_nos = [f for f in query_nos if f in background_set]
    base.update(query_genes_found=len(query_nos), query_genes_not_found=not_found,
                background_size=len(background), background_type=background_type, warnings=warnings)
    if not query_nos:
        return GeneListEnrichmentResponse(success=False, error="No query genes found in the background set", **base)

    query_annotations = {f: annotations[f] for f in query_nos if annotations.get(f)}
    background_annotations = {f: annotations[f] for f in background if annotations.get(f)}
    tested = pe._calculate_enrichment(query_annotations, background_annotations, len(query_nos),
                                      len(background), 1.0, request.min_genes_in_term)
    significant = pe._apply_multiple_testing_correction(tested, request.correction_method, request.p_value_cutoff)

    terms = []
    for term, k, n, big_k, big_n, p_value, fdr in significant:
        hits = sorted((f for f, ts in query_annotations.items() if term in ts), key=names.label)
        terms.append(EnrichedTerm(
            term_id=term_id(term), term_name=term_name(term),
            query_count=k, query_total=n, background_count=big_k, background_total=big_n,
            fold_enrichment=round((k / n) / (big_k / big_n), 2) if big_k and big_n and n else 0.0,
            p_value=p_value, fdr=fdr, genes=[names.hit(f) for f in hits],
        ))
    terms.sort(key=lambda t: (t.p_value, t.term_name.upper()))
    return GeneListEnrichmentResponse(
        success=True, query_genes_annotated=len(query_annotations), terms_tested=len(tested),
        enriched_terms=terms, **base,
    )


def regulator_enrichment(db: Session, request: GeneListEnrichmentRequest) -> GeneListEnrichmentResponse:
    """Transcriptional regulators with more targets in the list than expected."""
    names = _names(db, request.organism_no)
    annotations = _regulator_annotations(db, request.organism_no, request.evidence)
    return _enrich(db, request, "regulator", annotations,
                   term_name=names.label, term_id=lambda tf_no: names.by_no[tf_no][0])


def domain_enrichment(db: Session, request: GeneListEnrichmentRequest) -> GeneListEnrichmentResponse:
    """InterPro domains over-represented in the list."""
    annotations, descriptions = _domain_rows(db, request.organism_no)
    return _enrich(db, request, "domain", annotations,
                   term_name=lambda acc: descriptions.get(acc, acc), term_id=lambda acc: acc)
