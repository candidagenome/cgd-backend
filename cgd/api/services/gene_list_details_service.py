"""
Gene List Workbench: the Genes table, each list gene's interaction partners,
and where the list genes are on the chromosomes.

- Genes: one row per list gene with its identifiers, description, location,
  GO terms by aspect, phenotypes, interaction partner counts, regulators and
  targets, InterPro domains and Literature Guide paper count.
- Interactions: one row per list gene, partner and kind (physical, genetic)
  over every interaction record of that kind, with experiment types,
  sources and PubMed IDs; and each gene's partner counts by kind.
- Chromosome map: the organism's chromosomes or contigs that carry at least
  MIN_MAP_GENES ORF loci (or a list gene), with their lengths, and the list
  genes' current coordinates. Only ORFs that are loci count, which leaves out
  C. albicans' B haplotype (_B alleles) and the Assembly 19-21 sequences
  (orf19 records) that the database still marks current.

Records on C. albicans _B alleles count for their _A locus, as elsewhere in
the workbench; Assembly 21 (orf19) records are not loci.
"""
from __future__ import annotations

import re
from collections import defaultdict
from typing import Optional

from fastapi import HTTPException
from sqlalchemy import text
from sqlalchemy.orm import Session

from cgd.api.services import gene_list_network_service as net
from cgd.api.services import gene_list_service as gl
from cgd.api.services.go_service import negated_annotation_nos
from cgd.models.models import (
    Alias, FeatAlias, FeatProperty, FeatRelationship, Feature, Go, GoAnnotation, PhenoAnnotation,
    Phenotype, Reference, RefLink, RefProperty, RefpropFeat,
)
from cgd.schemas.gene_list_schema import (
    ChromosomeMapResponse, GeneInteractionCounts, GeneListInteractionsResponse, GeneListRequest,
    GeneTableResponse, GeneTableRow, InteractionPartnerRow, MapChromosome, MapGene,
)

MAX_LIST_GENES = 5000
MAX_INTERACTION_GENES = 1000
# A sequence is drawn on the chromosome map when it carries this many ORF loci
MIN_MAP_GENES = 10
CHUNK = 900

GO_ASPECTS = {"P": "go_process", "F": "go_function", "C": "go_component"}


def _chunks(items: list, size: int = CHUNK):
    for i in range(0, len(items), size):
        yield items[i:i + size]


def _resolve(db: Session, request: GeneListRequest, limit: int) -> tuple[list[int], list[str]]:
    ids, not_found = gl.resolve_list(db, request.genes, request.organism_no)
    if not ids:
        raise HTTPException(status_code=400, detail="None of the genes were found")
    if len(ids) > limit:
        raise HTTPException(status_code=400, detail=f"This tab takes lists of up to {limit} genes")
    return ids, not_found


def _with_twins(names, loci: list[int]) -> dict[int, int]:
    """{feature_no: locus} for the loci and their C. albicans _B alleles, which carry their own annotations."""
    features = {}
    for locus in loci:
        features[locus] = locus
        name = names.by_no.get(locus, ("",))[0]
        if name.upper().endswith("_A"):
            twin = names.no_by_name.get(name.upper()[:-2] + "_B")
            if twin is not None:
                features[twin] = locus
    return features


def _strand(strand: Optional[str]) -> Optional[str]:
    return "+" if strand == "W" else "-" if strand == "C" else None


# --- Genes table ---------------------------------------------------------------------------------------

def _locations(db: Session, feature_nos: list[int]) -> dict[int, tuple[str, int, int, str]]:
    """{feature_no: (sequence name, start, end, strand)} from the current locations."""
    out = {}
    for chunk in _chunks(feature_nos):
        rows = db.execute(text(
            "SELECT fl.feature_no, c.feature_name, fl.start_coord, fl.stop_coord, fl.strand "
            "FROM MULTI.feat_location fl "
            "JOIN MULTI.seq s ON s.seq_no = fl.root_seq_no "
            "JOIN MULTI.feature c ON c.feature_no = s.feature_no "
            "WHERE fl.is_loc_current = 'Y' AND fl.feature_no IN ("
            + ",".join(str(int(f)) for f in chunk) + ")"
        )).fetchall()
        for feature_no, chromosome, start, stop, strand in rows:
            out[feature_no] = (chromosome, start, stop, strand)
    return out


def _go_terms(db: Session, features: dict[int, int]) -> dict[int, dict[str, set[str]]]:
    """{locus: {aspect column: {GO term}}}, NOT annotations left out."""
    rows = []
    for chunk in _chunks(list(features)):
        rows += (
            db.query(GoAnnotation.go_annotation_no, GoAnnotation.feature_no, Go.go_aspect, Go.go_term)
            .join(Go, Go.go_no == GoAnnotation.go_no)
            .filter(GoAnnotation.feature_no.in_(chunk))
            .all()
        )
    negated = negated_annotation_nos(db, {r[0] for r in rows})
    out: dict[int, dict[str, set[str]]] = defaultdict(lambda: defaultdict(set))
    for ann_no, feature_no, aspect, term in rows:
        if ann_no not in negated and aspect in GO_ASPECTS:
            out[features[feature_no]][GO_ASPECTS[aspect]].add(term)
    return out


def _phenotypes(db: Session, features: dict[int, int]) -> dict[int, set[str]]:
    out: dict[int, set[str]] = defaultdict(set)
    for chunk in _chunks(list(features)):
        for feature_no, observable, qualifier in (
            db.query(PhenoAnnotation.feature_no, Phenotype.observable, Phenotype.qualifier)
            .join(Phenotype, Phenotype.phenotype_no == PhenoAnnotation.phenotype_no)
            .filter(PhenoAnnotation.feature_no.in_(chunk))
        ):
            out[features[feature_no]].add(f"{observable}: {qualifier}" if qualifier else observable)
    return out


def _paper_counts(db: Session, features: dict[int, int]) -> dict[int, int]:
    papers: dict[int, set[int]] = defaultdict(set)
    for chunk in _chunks(list(features)):
        for feature_no, reference_no in (
            db.query(RefpropFeat.feature_no, RefProperty.reference_no)
            .join(RefProperty, RefProperty.ref_property_no == RefpropFeat.ref_property_no)
            .filter(RefpropFeat.feature_no.in_(chunk), RefProperty.property_type == "literature_topic")
            .distinct()
        ):
            papers[features[feature_no]].add(reference_no)
    return {locus: len(refs) for locus, refs in papers.items()}


def _aliases(db: Session, loci: list[int]) -> dict[int, list[str]]:
    out: dict[int, list[str]] = defaultdict(list)
    for chunk in _chunks(loci):
        for feature_no, alias in (
            db.query(FeatAlias.feature_no, Alias.alias_name)
            .join(Alias, Alias.alias_no == FeatAlias.alias_no)
            .filter(FeatAlias.feature_no.in_(chunk))
            .order_by(Alias.alias_name)
        ):
            if alias not in out[feature_no]:
                out[feature_no].append(alias)
    return out


def _qualifiers(db: Session, loci: list[int]) -> dict[int, str]:
    out = {}
    for chunk in _chunks(loci):
        out.update(
            db.query(FeatProperty.feature_no, FeatProperty.property_value)
            .filter(FeatProperty.feature_no.in_(chunk), FeatProperty.property_type == "feature_qualifier")
            .all()
        )
    return out


def _assembly21_ids(db: Session, loci: list[int]) -> dict[int, str]:
    """C. albicans orf19 identifiers: the Assembly 21 primary allele linked to each Assembly 22 locus."""
    out = {}
    for chunk in _chunks(loci):
        out.update(
            db.query(FeatRelationship.parent_feature_no, Feature.feature_name)
            .join(Feature, Feature.feature_no == FeatRelationship.child_feature_no)
            .filter(FeatRelationship.parent_feature_no.in_(chunk),
                    FeatRelationship.relationship_type == "Assembly 21 Primary Allele",
                    FeatRelationship.rank == 3)
            .all()
        )
    return out


def _partner_counts(db: Session, organism_no: int, loci: set[int]) -> dict[int, dict[str, set[int]]]:
    """{locus: {"physical"/"genetic": {partner}}} for the list loci."""
    out: dict[int, dict[str, set[int]]] = defaultdict(lambda: defaultdict(set))
    for (kind, g1, g2) in net._interaction_pairs(db, organism_no):
        if g1 in loci:
            out[g1][kind].add(g2)
        if g2 in loci:
            out[g2][kind].add(g1)
    return out


def gene_table(db: Session, request: GeneListRequest) -> GeneTableResponse:
    """The Genes tab: one row per list gene, in list order."""
    organism_no = request.organism_no
    ids, not_found = _resolve(db, request, MAX_LIST_GENES)
    names = gl._names(db, organism_no)
    features = _with_twins(names, ids)
    loci = set(ids)

    records = {f.feature_no: f for chunk in _chunks(ids)
               for f in db.query(Feature).filter(Feature.feature_no.in_(chunk))}
    locations = _locations(db, ids)
    go_terms = _go_terms(db, features)
    phenotypes = _phenotypes(db, features)
    papers = _paper_counts(db, features)
    aliases = _aliases(db, ids)
    qualifiers = _qualifiers(db, ids)
    orf19 = _assembly21_ids(db, ids)
    partners = _partner_counts(db, organism_no, loci)

    regulators: dict[int, set[int]] = defaultdict(set)
    targets: dict[int, set[int]] = defaultdict(set)
    for (tf_no, target_no), kinds in gl.regulation_pairs(db, organism_no).items():
        if tf_no == target_no or not kinds:
            continue
        if target_no in loci:
            regulators[target_no].add(tf_no)
        if tf_no in loci:
            targets[tf_no].add(target_no)
    domain_annotations, domain_names = gl._domain_rows(db, organism_no)

    rows = []
    for locus in ids:
        feature = records.get(locus)
        if feature is None:
            continue
        chromosome, start, end, strand = locations.get(locus, (None, None, None, None))
        go = go_terms.get(locus, {})
        domains = set()
        for f, l in features.items():
            if l == locus:
                domains |= domain_annotations.get(f, set())
        rows.append(GeneTableRow(
            feature_no=locus,
            systematic_name=feature.feature_name,
            gene_name=feature.gene_name,
            assembly21_id=orf19.get(locus),
            aliases=[a for a in aliases.get(locus, []) if a not in (feature.gene_name, feature.feature_name)],
            feature_type=feature.feature_type,
            qualifier=qualifiers.get(locus),
            description=feature.headline,
            chromosome=chromosome,
            start=start,
            end=end,
            strand=_strand(strand),
            go_process=sorted(go.get("go_process", ()), key=str.lower),
            go_function=sorted(go.get("go_function", ()), key=str.lower),
            go_component=sorted(go.get("go_component", ()), key=str.lower),
            phenotypes=sorted(phenotypes.get(locus, ()), key=str.lower),
            physical_partners=len(partners[locus]["physical"]) if locus in partners else 0,
            genetic_partners=len(partners[locus]["genetic"]) if locus in partners else 0,
            regulators=sorted((names.label(r) for r in regulators.get(locus, ())), key=str.upper),
            targets=len(targets.get(locus, ())),
            domains=sorted({domain_names.get(d, d) for d in domains}, key=str.lower),
            papers=papers.get(locus, 0),
        ))
    return GeneTableResponse(organism_no=organism_no, not_found=not_found, genes=rows)


# --- Interactions --------------------------------------------------------------------------------------

def _interaction_pubmeds(db: Session, interaction_nos: list[int]) -> dict[int, set[int]]:
    out: dict[int, set[int]] = defaultdict(set)
    for chunk in _chunks(interaction_nos):
        for interaction_no, pubmed in (
            db.query(RefLink.primary_key, Reference.pubmed)
            .join(Reference, Reference.reference_no == RefLink.reference_no)
            .filter(RefLink.tab_name == "INTERACTION", RefLink.primary_key.in_(chunk))
        ):
            if pubmed:
                out[interaction_no].add(pubmed)
    return out


def list_interactions(db: Session, request: GeneListRequest) -> GeneListInteractionsResponse:
    """Each list gene's interaction partners: one row per gene, partner and kind."""
    organism_no = request.organism_no
    ids, not_found = _resolve(db, request, MAX_INTERACTION_GENES)
    names = gl._names(db, organism_no)
    loci = set(ids)

    pairs: dict[tuple[int, int, str], list[int]] = defaultdict(list)
    records = net.interaction_records(db, organism_no)
    for interaction_no, (experiment_type, _, genes) in records.items():
        in_list = [g for g in genes if g in loci]
        if not in_list:
            continue
        kind = net.interaction_kind(experiment_type)
        for gene in in_list:
            for partner in genes:
                if partner != gene:
                    pairs[(gene, partner, kind)].append(interaction_no)
    pubmeds = _interaction_pubmeds(db, sorted({no for nos in pairs.values() for no in nos}))

    rows = []
    kinds_by_partner: dict[int, dict[int, set[str]]] = defaultdict(lambda: defaultdict(set))
    for (gene, partner, kind), interaction_nos in pairs.items():
        if gene not in names.by_no or partner not in names.by_no:
            continue
        kinds_by_partner[gene][partner].add(kind)
        rows.append(InteractionPartnerRow(
            gene_no=gene, gene=names.label(gene), gene_systematic_name=names.by_no[gene][0],
            partner_no=partner, partner=names.label(partner), partner_systematic_name=names.by_no[partner][0],
            partner_in_list=partner in loci, kind=kind,
            experiment_types=sorted({records[n][0] for n in interaction_nos}),
            sources=sorted({records[n][1] for n in interaction_nos if records[n][1]}),
            records=len(interaction_nos),
            pubmeds=sorted({p for n in interaction_nos for p in pubmeds.get(n, ())}),
        ))
    order = {g: i for i, g in enumerate(ids)}
    rows.sort(key=lambda r: (order[r.gene_no], r.kind, -r.records, r.partner.upper()))

    counts = []
    for gene in ids:
        if gene not in names.by_no:
            continue
        partners = kinds_by_partner.get(gene, {})
        counts.append(GeneInteractionCounts(
            gene_no=gene, gene=names.label(gene), systematic_name=names.by_no[gene][0],
            physical=sum("physical" in k for k in partners.values()),
            genetic=sum("genetic" in k for k in partners.values()),
            both=sum(len(k) == 2 for k in partners.values()),
        ))
    return GeneListInteractionsResponse(organism_no=organism_no, not_found=not_found, genes=counts,
                                        interactions=rows)


# --- Chromosome map ------------------------------------------------------------------------------------

def _natural_key(name: str):
    return [int(part) if part.isdigit() else part.lower() for part in re.split(r"(\d+)", name)]


def _placed_features(db: Session, organism_no: int) -> tuple[dict, dict, set]:
    """({feature_no: (sequence, start, end, strand)}, {sequence: length}, {ORF feature_no}) for one organism.

    Only the current genome version, as the Genome Snapshot counts features:
    current location on a current sequence of the current version, not deleted
    (C. albicans keeps Assembly 19-21 contigs with their own features).
    """

    def build():
        rows = db.execute(text(
            "SELECT fl.feature_no, c.feature_name, s.seq_length, fl.start_coord, fl.stop_coord, fl.strand, "
            "f.feature_type "
            "FROM MULTI.feat_location fl "
            "JOIN MULTI.feature f ON f.feature_no = fl.feature_no "
            "JOIN MULTI.seq s ON s.seq_no = fl.root_seq_no "
            "JOIN MULTI.genome_version gv ON gv.genome_version_no = s.genome_version_no "
            "JOIN MULTI.feature c ON c.feature_no = s.feature_no "
            "WHERE f.organism_no = :organism_no AND fl.is_loc_current = 'Y' "
            "AND s.is_seq_current = 'Y' AND gv.is_ver_current = 'Y' "
            "AND LOWER(f.feature_type) NOT IN ('chromosome', 'contig', 'allele') "
            "AND NOT EXISTS (SELECT 1 FROM MULTI.feat_property fp "
            "WHERE fp.feature_no = f.feature_no AND fp.property_value LIKE 'Deleted%')"
        ), {"organism_no": organism_no}).fetchall()
        placed, lengths, orfs = {}, {}, set()
        for feature_no, sequence, length, start, stop, strand, feature_type in rows:
            placed[feature_no] = (sequence, min(start, stop), max(start, stop), strand)
            lengths[sequence] = max(lengths.get(sequence, 0), length or 0, start, stop)
            if (feature_type or "").upper() == "ORF":
                orfs.add(feature_no)
        return placed, lengths, orfs

    return gl._cached(("placed_features", organism_no), build, seconds=3600)


def chromosome_map(db: Session, request: GeneListRequest) -> ChromosomeMapResponse:
    """Where the list genes are: the organism's chromosomes and the genes' coordinates."""
    organism_no = request.organism_no
    ids, not_found = _resolve(db, request, MAX_LIST_GENES)
    names = gl._names(db, organism_no)
    placed, lengths, orfs = _placed_features(db, organism_no)

    loci_per_sequence: dict[str, int] = defaultdict(int)
    for feature_no in orfs:
        name = names.by_no.get(feature_no, ("",))[0].upper()
        # count each locus once: not its _B allele or Assembly 19-21 record
        if name and not name.endswith("_B") and not name.startswith("ORF19"):
            loci_per_sequence[placed[feature_no][0]] += 1

    genes, unplaced = [], []
    for locus in ids:
        if locus not in names.by_no:
            continue
        location = placed.get(locus)
        if location is None:
            unplaced.append(names.label(locus))
            continue
        sequence, start, end, strand = location
        genes.append(MapGene(feature_no=locus, name=names.label(locus), systematic_name=names.by_no[locus][0],
                             chromosome=sequence, start=start, end=end, strand=_strand(strand) or "+"))

    drawn = {s for s, n in loci_per_sequence.items() if n >= MIN_MAP_GENES} | {g.chromosome for g in genes}
    chromosomes = [MapChromosome(name=s, length=lengths[s], genome_genes=loci_per_sequence.get(s, 0))
                   for s in sorted(drawn, key=_natural_key)]
    return ChromosomeMapResponse(organism_no=organism_no, not_found=not_found, chromosomes=chromosomes,
                                 genes=genes, unplaced=unplaced)
