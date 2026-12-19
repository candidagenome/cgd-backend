"""
Gene List Workbench network: how the genes of a list are connected, and a
gene's co-expressed genes as a list source.

Connections (edge types):
- physical / genetic: interactions (BioGRID and curated), one edge per gene
  pair weighted by the number of interactions; the experiment type tells
  genetic from physical
- regulation: regulator -> target (directed), PathoYeastract and CGD
  curation, limited to DNA binding or expression evidence if asked
- coexpression: pairs where one gene is among the other's top co-expressed
  genes genome-wide (coexpression_service)
- shared_go / domain / phenotype / paper: pairs sharing specific terms of
  that kind (terms small enough to mean something, TERM_TYPES); with
  term_nodes the terms are drawn as nodes linked to their list genes

Genes outside the list that connect two or more list genes by interactions
or regulation can be added as neighbors. Networks over max_edges keep the
strongest edges of each type.
"""
from __future__ import annotations

from collections import defaultdict
from typing import Optional

from fastapi import HTTPException
from sqlalchemy.orm import Session

from cgd.api.services import coexpression_service as coexpression
from cgd.api.services import gene_list_service as gl
from cgd.api.services.go_service import negated_annotation_nos
from cgd.models.models import (
    FeatInteract, Feature, Go, GoAnnotation, Interaction, PhenoAnnotation, Phenotype, Reference, RefProperty,
    RefpropFeat,
)
from cgd.schemas.gene_list_schema import (
    EDGE_TYPES, ListSourceGene, ListSourceGenesResponse, NetworkEdge, NetworkNode, NetworkRequest, NetworkResponse,
    RegulationEvidence,
)

MAX_LIST_GENES = 1000
MAX_COEXPRESSION_GENES = 500
# Shared-term kinds: the largest term counted (genes of the organism) and how
# many shared terms make a gene-gene edge
TERM_TYPES = {
    "shared_go": {"max_genes": 100, "min_shared": 2},
    "domain": {"max_genes": 50, "min_shared": 1},
    "phenotype": {"max_genes": 100, "min_shared": 2},
    "paper": {"max_genes": 20, "min_shared": 1},
}
INTERACTION_TYPES = ("physical", "genetic")
GENETIC_WORDS = ("genetic", "synthetic", "dosage", "phenotypic")


def interaction_kind(experiment_type: Optional[str], has_phenotype: bool = False) -> str:
    """Genetic or physical, from the BioGRID experiment type (e.g. Synthetic Lethality, Two-hybrid)."""
    text = (experiment_type or "").lower()
    return "genetic" if has_phenotype or any(w in text for w in GENETIC_WORDS) else "physical"


# --- Connections --------------------------------------------------------------------------------------

def interaction_records(db: Session, organism_no: int) -> dict[int, tuple[str, str, tuple[int, ...]]]:
    """{interaction_no: (experiment type, source, sorted loci)} for one organism (_B alleles as _A)."""

    def build():
        names = gl._names(db, organism_no)
        members = defaultdict(set)
        about = {}
        for interaction_no, feature_no, experiment_type, source in (
            db.query(FeatInteract.interaction_no, FeatInteract.feature_no, Interaction.experiment_type,
                     Interaction.source)
            .join(Interaction, Interaction.interaction_no == FeatInteract.interaction_no)
            .join(Feature, Feature.feature_no == FeatInteract.feature_no)
            .filter(Feature.organism_no == organism_no)
        ):
            name = names.by_no.get(feature_no, ("",))[0]
            members[interaction_no].add(names.feature_no(name) or feature_no)
            about[interaction_no] = (experiment_type, source)
        return {no: (*about[no], tuple(sorted(genes))) for no, genes in members.items()}

    return gl._cached(("interaction_records", organism_no), build)


def _interaction_pairs(db: Session, organism_no: int) -> dict[tuple[str, int, int], dict]:
    """{(kind, gene1, gene2): {"count", "experiments"}} with gene1 < gene2, for one organism."""

    def build():
        pairs: dict[tuple[str, int, int], dict] = {}
        for experiment_type, _, genes in interaction_records(db, organism_no).values():
            kind = interaction_kind(experiment_type)
            for i, g1 in enumerate(genes):
                for g2 in genes[i + 1:]:
                    pair = pairs.setdefault((kind, g1, g2), {"count": 0, "experiments": set()})
                    pair["count"] += 1
                    pair["experiments"].add(experiment_type)
        return pairs

    return gl._cached(("interaction_pairs", organism_no), build)


def _locus(names, feature_no: int) -> Optional[int]:
    """The locus feature a record counts as: None for C. albicans Assembly 21 (orf19) records, _B -> _A."""
    name = names.by_no.get(feature_no, ("",))[0]
    if not name or name.lower().startswith("orf19"):
        return None
    return names.feature_no(name)


def _term_sets(db: Session, kind: str, organism_no: int) -> tuple[dict, dict]:
    """({term: frozenset(feature_no)}, {term: name}) for one shared-term kind and organism."""

    def build():
        names = gl._names(db, organism_no)
        term_genes = defaultdict(set)
        term_names = {}
        if kind == "shared_go":
            rows = (
                db.query(GoAnnotation.go_annotation_no, GoAnnotation.feature_no, Go.goid, Go.go_term)
                .join(Go, Go.go_no == GoAnnotation.go_no)
                .join(Feature, Feature.feature_no == GoAnnotation.feature_no)
                .filter(Feature.organism_no == organism_no, GoAnnotation.annotation_type != "computational")
                .all()
            )
            negated = negated_annotation_nos(db, {r[0] for r in rows})
            for ann_no, feature_no, goid, term in rows:
                if ann_no not in negated:
                    term_id = f"GO:{goid:07d}"
                    term_genes[term_id].add(feature_no)
                    term_names[term_id] = term
        elif kind == "domain":
            annotations, descriptions = gl._domain_rows(db, organism_no)
            for feature_no, accessions in annotations.items():
                for accession in accessions:
                    term_genes[accession].add(feature_no)
            term_names = descriptions
        elif kind == "phenotype":
            for feature_no, phenotype_no, observable, qualifier in (
                db.query(PhenoAnnotation.feature_no, Phenotype.phenotype_no, Phenotype.observable,
                         Phenotype.qualifier)
                .join(Phenotype, Phenotype.phenotype_no == PhenoAnnotation.phenotype_no)
                .join(Feature, Feature.feature_no == PhenoAnnotation.feature_no)
                .filter(Feature.organism_no == organism_no)
            ):
                # a shared "normal" result connects nothing
                if (qualifier or "").lower().startswith("normal"):
                    continue
                term_id = str(phenotype_no)
                term_genes[term_id].add(feature_no)
                term_names[term_id] = f"{observable}: {qualifier}" if qualifier else observable
        elif kind == "paper":
            for feature_no, reference_no, citation, pubmed in (
                db.query(RefpropFeat.feature_no, Reference.reference_no, Reference.citation, Reference.pubmed)
                .join(RefProperty, RefProperty.ref_property_no == RefpropFeat.ref_property_no)
                .join(Reference, Reference.reference_no == RefProperty.reference_no)
                .join(Feature, Feature.feature_no == RefpropFeat.feature_no)
                .filter(Feature.organism_no == organism_no, RefProperty.property_type == "literature_topic")
                .distinct()
            ):
                term_id = str(pubmed or f"ref{reference_no}")
                term_genes[term_id].add(feature_no)
                term_names[term_id] = citation or term_id
        loci = {}
        for term_id, features in term_genes.items():
            genes = {_locus(names, f) for f in features} - {None}
            if genes:
                loci[term_id] = frozenset(genes)
        return loci, term_names

    return gl._cached(("term_sets", kind, organism_no), build, seconds=3600)


def _list_terms(db: Session, kind: str, organism_no: int, members: set[int]) -> list[tuple]:
    """[(term_id, name, genome genes, sorted list genes)] for small terms with 2+ list genes."""
    term_genes, term_names = _term_sets(db, kind, organism_no)
    max_genes = TERM_TYPES[kind]["max_genes"]
    found = []
    for term_id, genes in term_genes.items():
        if len(genes) > max_genes:
            continue
        in_list = genes & members
        if len(in_list) >= 2:
            found.append((term_id, term_names.get(term_id, term_id), len(genes), sorted(in_list)))
    return found


def _shared_term_edges(found: list[tuple], kind: str) -> list[NetworkEdge]:
    shared = defaultdict(list)
    for term_id, name, genome, in_list in found:
        for i, g1 in enumerate(in_list):
            for g2 in in_list[i + 1:]:
                shared[(g1, g2)].append((genome, name))
    edges = []
    for (g1, g2), terms in shared.items():
        if len(terms) >= TERM_TYPES[kind]["min_shared"]:
            terms.sort()
            edges.append(NetworkEdge(source=str(g1), target=str(g2), type=kind, weight=len(terms),
                                     detail=[name for _, name in terms[:5]]))
    return edges


def _limit_edges(edges: list[NetworkEdge], max_edges: int) -> tuple[list[NetworkEdge], list[str]]:
    """Keep the strongest edges of each type, in proportion to its size."""
    if len(edges) <= max_edges:
        return edges, []
    by_type = defaultdict(list)
    for edge in edges:
        by_type[edge.type].append(edge)
    kept = []
    for kind, group in by_type.items():
        group.sort(key=lambda e: -e.weight)
        kept += group[:max(1, max_edges * len(group) // len(edges))]
    return kept, [f"{len(edges)} connections found; the strongest {len(kept)} are shown, "
                  "kept in proportion to each type"]


# --- Network ------------------------------------------------------------------------------------------

def get_network(db: Session, request: NetworkRequest) -> NetworkResponse:
    unknown = set(request.edge_types) - set(EDGE_TYPES)
    if unknown:
        raise HTTPException(status_code=400, detail=f"Unknown connection type(s): {', '.join(sorted(unknown))}")
    organism_no = request.organism_no
    ids, not_found = gl.resolve_list(db, request.genes, organism_no)
    if not ids:
        raise HTTPException(status_code=400, detail="None of the genes were found")
    if len(ids) > MAX_LIST_GENES:
        raise HTTPException(status_code=400, detail=f"Networks are drawn for lists of up to {MAX_LIST_GENES} genes")
    members = set(ids)
    names = gl._names(db, organism_no)
    notes = []
    edges: list[NetworkEdge] = []

    # interactions and regulation; with neighbors, also edges to genes outside the list
    evidence_edges = []
    for kind in INTERACTION_TYPES:
        if kind in request.edge_types:
            for (pair_kind, g1, g2), pair in _interaction_pairs(db, organism_no).items():
                if pair_kind == kind and (g1 in members or g2 in members):
                    evidence_edges.append(NetworkEdge(source=str(g1), target=str(g2), type=kind,
                                                      weight=pair["count"], detail=sorted(pair["experiments"])))
    if "regulation" in request.edge_types:
        wanted = ({"binding", "expression"} if request.regulation_evidence == RegulationEvidence.ANY
                  else {request.regulation_evidence.value})
        for (tf_no, target_no), kinds in gl.regulation_pairs(db, organism_no).items():
            if tf_no != target_no and kinds & wanted and (tf_no in members or target_no in members):
                evidence_edges.append(NetworkEdge(source=str(tf_no), target=str(target_no), type="regulation",
                                                  directed=True, weight=len(kinds), detail=sorted(kinds)))

    neighbor_ids = []
    if request.neighbors:
        reach = defaultdict(set)
        for edge in evidence_edges:
            a, b = int(edge.source), int(edge.target)
            for outside, inside in ((a, b), (b, a)):
                if outside not in members and inside in members:
                    reach[outside].add(inside)
        ranked = sorted((g for g in reach if len(reach[g]) >= 2), key=lambda g: (-len(reach[g]), names.label(g)))
        neighbor_ids = ranked[:request.neighbors]
    shown = members | set(neighbor_ids)
    edges += [e for e in evidence_edges if int(e.source) in shown and int(e.target) in shown]

    if "coexpression" in request.edge_types:
        model = coexpression.get_model(db, organism_no)
        if model is None or not model.available:
            notes.append("co-expression is not available for this organism (too few RNA-seq studies)")
        elif len(ids) > MAX_COEXPRESSION_GENES:
            notes.append(f"co-expression is drawn for lists of up to {MAX_COEXPRESSION_GENES} genes")
        else:
            for (g1, g2), (score, rank) in coexpression.list_pairs(model, ids, request.coexpression_top).items():
                edges.append(NetworkEdge(source=str(g1), target=str(g2), type="coexpression", weight=score,
                                         detail=[f"score {score:.2f}", f"rank {rank}"]))

    term_nodes = []
    for kind in TERM_TYPES:
        if kind not in request.edge_types:
            continue
        found = _list_terms(db, kind, organism_no, members)
        if not request.term_nodes:
            edges += _shared_term_edges(found, kind)
            continue
        found.sort(key=lambda t: (-len(t[3]), t[2], t[1]))
        if len(found) > request.max_terms:
            notes.append(f"only the {request.max_terms} {kind.replace('shared_', '').replace('_', ' ')} terms "
                         f"with the most list genes are shown (of {len(found)})")
        for term_id, name, genome, in_list in found[:request.max_terms]:
            node_id = f"t:{kind}:{term_id}"
            term_nodes.append(NetworkNode(id=node_id, kind="term", name=name, term_type=kind, term_id=term_id,
                                          genome_genes=genome, in_list=False))
            edges += [NetworkEdge(source=str(g), target=node_id, type=kind) for g in in_list]

    total = len(edges)
    edges, limit_notes = _limit_edges(edges, request.max_edges)
    notes += limit_notes

    degree = defaultdict(int)
    for edge in edges:
        degree[edge.source] += 1
        degree[edge.target] += 1
    headlines = {}
    gene_ids = ids + neighbor_ids
    for i in range(0, len(gene_ids), 900):
        headlines.update(db.query(Feature.feature_no, Feature.headline)
                         .filter(Feature.feature_no.in_(gene_ids[i:i + 900])).all())
    nodes = [
        NetworkNode(id=str(g), kind="gene", name=names.label(g), systematic_name=names.by_no[g][0],
                    headline=headlines.get(g), in_list=g in members, degree=degree[str(g)])
        for g in gene_ids if g in names.by_no
    ]
    nodes += [n.model_copy(update={"degree": degree[n.id]}) for n in term_nodes if degree[n.id]]

    counts = defaultdict(int)
    for edge in edges:
        counts[edge.type] += 1
    return NetworkResponse(
        organism_no=organism_no, list_size=len(ids), not_found=not_found, neighbors_added=len(neighbor_ids),
        edge_types=[t for t in EDGE_TYPES if t in request.edge_types], nodes=nodes, edges=edges,
        edge_counts=dict(counts), total_edges=total, notes=notes,
    )


# --- Co-expressed genes as a list source --------------------------------------------------------------

def coexpressed_genes(db: Session, gene: str, organism_no: int, top: int = 25) -> ListSourceGenesResponse:
    """A gene and its top co-expressed genes (best first)."""
    model = coexpression.require_model(db, organism_no)
    names = gl._names(db, organism_no)
    feature_no = names.lookup(gene)
    if feature_no is None:
        raise HTTPException(status_code=404, detail=f"Gene not found: {gene}")
    if feature_no not in model.row_of:
        raise HTTPException(status_code=404, detail=f"No RNA-seq expression data for {names.label(feature_no)}")
    partners = coexpression.top_partners(model, feature_no, top)
    genes = [ListSourceGene(feature_no=feature_no, feature_name=names.by_no[feature_no][0],
                            gene_name=names.by_no[feature_no][1])]
    genes += [ListSourceGene(feature_no=f, feature_name=names.by_no[f][0], gene_name=names.by_no[f][1], score=s)
              for f, s in partners if f in names.by_no]
    return ListSourceGenesResponse(source="coexpression", term_id=names.by_no[feature_no][0],
                                   term_name=names.label(feature_no), organism_no=organism_no, genes=genes)
