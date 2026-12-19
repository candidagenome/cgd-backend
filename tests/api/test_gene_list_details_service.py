"""
Tests for the Gene List Workbench Genes, Interactions and Chromosome map tabs
(cgd/api/services/gene_list_details_service.py), and the gene-list options
of PatMatch (search only the list's genes) and GO Slim Mapper (genome counts).

Tests cover:
- C. albicans _B alleles carry annotations for their _A locus
- Interactions: one row per gene, partner and kind over every record, with
  experiment types, sources and PubMed IDs; partner counts by kind and both
- The Genes table: GO terms by aspect (NOT left out), phenotypes, partner
  counts, regulators and targets, domains, papers, location and identifiers
- Chromosome map: sequences with enough ORF loci or a list gene, natural order,
  loci counted once, old-assembly and _B-haplotype sequences left out; list genes without a location are unplaced
- PatMatch: a dataset's records of the list genes, either allele
- GO Slim genome counts: loci mapped through ancestors, _B and orf19 records
  not counted twice
"""
import os
import tempfile
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from fastapi import HTTPException

from cgd.api.services import gene_list_details_service as svc
from cgd.api.services import go_slim_mapper_service as slim
from cgd.api.services import patmatch_service
from cgd.api.services.gene_list_service import _Names
from cgd.schemas.gene_list_schema import GeneListRequest

ROWS = [
    (1, "CR_07890W_A", "EFG1"),
    (2, "C1_00060W_A", "TUP1"),
    (3, "C3_05230W_A", "SAP3"),
    (4, "C3_05230W_B", "SAP3"),
    (5, "orf19.610", "EFG1"),
    (6, "C2_08890W_A", None),
    (7, "C4_01000C_A", "HWP1"),
]
REQUEST = GeneListRequest(genes=["EFG1", "SAP3", "TUP1", "XYZ"], organism_no=3)


@pytest.fixture
def names(monkeypatch):
    names = _Names(ROWS)
    monkeypatch.setattr(svc.gl, "_names", lambda db, organism_no: names)
    monkeypatch.setattr(svc.gl, "resolve_list", lambda db, genes, organism_no: ([1, 3, 2], ["XYZ"]))
    return names


def test_with_twins(names):
    assert svc._with_twins(names, [1, 3]) == {1: 1, 3: 3, 4: 3}


def test_resolve_limits(names):
    with pytest.raises(HTTPException) as exc:
        svc._resolve(None, REQUEST, limit=2)
    assert exc.value.status_code == 400


# --- Interactions --------------------------------------------------------------------------------------

@pytest.fixture
def interactions(names, monkeypatch):
    records = {
        10: ("Affinity Capture-MS", "BioGRID", (1, 2)),
        11: ("Two-hybrid", "BioGRID", (1, 2)),
        12: ("Synthetic Lethality", "BioGRID", (1, 2)),
        13: ("Affinity Capture-MS", "CGD", (3, 7)),
        14: ("Two-hybrid", "BioGRID", (6, 7)),  # no list gene
    }
    monkeypatch.setattr(svc.net, "interaction_records", lambda db, organism_no: records)
    monkeypatch.setattr(svc, "_interaction_pubmeds", lambda db, nos: {10: {111}, 12: {222}, 13: {333}})
    return records


def test_list_interactions(interactions):
    result = svc.list_interactions(None, REQUEST)
    assert result.not_found == ["XYZ"]
    rows = [(r.gene, r.partner, r.kind, r.records, r.partner_in_list) for r in result.interactions]
    # list order (EFG1, SAP3, TUP1), then kind, then most records
    assert rows == [
        ("EFG1", "TUP1", "genetic", 1, True),
        ("EFG1", "TUP1", "physical", 2, True),
        ("SAP3", "HWP1", "physical", 1, False),
        ("TUP1", "EFG1", "genetic", 1, True),
        ("TUP1", "EFG1", "physical", 2, True),
    ]
    physical = result.interactions[1]
    assert physical.experiment_types == ["Affinity Capture-MS", "Two-hybrid"]
    assert physical.sources == ["BioGRID"] and physical.pubmeds == [111]
    assert result.interactions[2].sources == ["CGD"] and result.interactions[2].pubmeds == [333]
    counts = {c.gene: (c.physical, c.genetic, c.both) for c in result.genes}
    assert counts == {"EFG1": (1, 1, 1), "SAP3": (1, 0, 0), "TUP1": (1, 1, 1)}


# --- Genes table ---------------------------------------------------------------------------------------

def test_gene_table(names, monkeypatch):
    features = {
        1: SimpleNamespace(feature_no=1, feature_name="CR_07890W_A", gene_name="EFG1", feature_type="ORF",
                           headline="bHLH transcription factor"),
        2: SimpleNamespace(feature_no=2, feature_name="C1_00060W_A", gene_name="TUP1", feature_type="ORF",
                           headline="Transcriptional corepressor"),
        3: SimpleNamespace(feature_no=3, feature_name="C3_05230W_A", gene_name="SAP3", feature_type="ORF",
                           headline=None),
    }
    db = MagicMock()
    db.query.return_value.filter.side_effect = lambda *a: iter(features.values())
    monkeypatch.setattr(svc, "_locations", lambda db, ids: {1: ("Ca22chrR_C_albicans_SC5314", 100, 900, "W")})
    seen = {}

    def go_terms(db, feats):
        seen["features"] = feats
        return {1: {"go_process": {"filamentous growth", "Biofilm formation"}}, 3: {"go_component": {"cell wall"}}}

    monkeypatch.setattr(svc, "_go_terms", go_terms)
    monkeypatch.setattr(svc, "_phenotypes", lambda db, feats: {3: {"virulence: decreased"}})
    monkeypatch.setattr(svc, "_paper_counts", lambda db, feats: {1: 120})
    monkeypatch.setattr(svc, "_aliases", lambda db, ids: {1: ["CaEFG1", "EFG1"]})
    monkeypatch.setattr(svc, "_qualifiers", lambda db, ids: {1: "Verified"})
    monkeypatch.setattr(svc, "_assembly21_ids", lambda db, ids: {1: "orf19.610"})
    monkeypatch.setattr(svc.net, "_interaction_pairs", lambda db, organism_no: {
        ("physical", 1, 2): {}, ("genetic", 1, 2): {}, ("physical", 1, 7): {}})
    monkeypatch.setattr(svc.gl, "regulation_pairs", lambda db, organism_no: {
        (1, 3): {"binding"}, (2, 3): {"expression"}, (1, 6): {"binding"}, (1, 1): {"binding"}})
    monkeypatch.setattr(svc.gl, "_domain_rows", lambda db, organism_no: (
        {4: {"IPR001"}, 1: {"IPR002"}}, {"IPR001": "Peptidase A1", "IPR002": "bHLH domain"}))

    result = svc.gene_table(db, REQUEST)
    assert seen["features"] == {1: 1, 3: 3, 4: 3, 2: 2}
    efg1, sap3, tup1 = result.genes
    assert [g.systematic_name for g in result.genes] == ["CR_07890W_A", "C3_05230W_A", "C1_00060W_A"]
    assert efg1.assembly21_id == "orf19.610" and efg1.aliases == ["CaEFG1"] and efg1.qualifier == "Verified"
    assert (efg1.chromosome, efg1.start, efg1.end, efg1.strand) == ("Ca22chrR_C_albicans_SC5314", 100, 900, "+")
    assert efg1.go_process == ["Biofilm formation", "filamentous growth"]
    assert (efg1.physical_partners, efg1.genetic_partners) == (2, 1)
    assert efg1.targets == 2 and efg1.regulators == [] and efg1.papers == 120
    assert efg1.domains == ["bHLH domain"]
    # the _B allele's domain counts for its locus
    assert sap3.domains == ["Peptidase A1"] and sap3.regulators == ["EFG1", "TUP1"]
    assert sap3.phenotypes == ["virulence: decreased"] and sap3.go_component == ["cell wall"]
    assert tup1.chromosome is None and tup1.physical_partners == 1


# --- Chromosome map ------------------------------------------------------------------------------------

def test_chromosome_map(names, monkeypatch):
    placed = {1: ("Chr10", 500, 900, "C"), 2: ("Chr2", 10, 20, "W"), 4: ("Chr2B", 10, 30, "W")}
    lengths = {"Chr10": 5000, "Chr2": 3000, "Chr2B": 3000, "Chr1": 9000}
    placed.update({100 + i: ("Chr1", i, i + 5, "W") for i in range(svc.MIN_MAP_GENES)})
    rows = ROWS + [(100 + i, f"C1_{i:05d}W_A", None) for i in range(svc.MIN_MAP_GENES)]
    names = _Names(rows)
    monkeypatch.setattr(svc.gl, "_names", lambda db, organism_no: names)
    orfs = set(placed)
    # an Assembly 21 contig with orf19 records only is not drawn
    placed.update({200 + i: ("Ca21chr1", i, i + 5, "W") for i in range(svc.MIN_MAP_GENES)})
    lengths["Ca21chr1"] = 8000
    orfs |= {200 + i for i in range(svc.MIN_MAP_GENES)}
    names.by_no.update({200 + i: (f"orf19.{i}", None) for i in range(svc.MIN_MAP_GENES)})
    monkeypatch.setattr(svc, "_placed_features", lambda db, organism_no: (placed, lengths, orfs))

    result = svc.chromosome_map(None, REQUEST)
    # Chr1 has enough loci; Chr10 and Chr2 carry list genes; Chr2B (a _B allele only) is not drawn
    assert [(c.name, c.length, c.genome_genes) for c in result.chromosomes] == [
        ("Chr1", 9000, svc.MIN_MAP_GENES), ("Chr2", 3000, 1), ("Chr10", 5000, 1)]
    assert [(g.name, g.chromosome, g.start, g.end, g.strand) for g in result.genes] == [
        ("EFG1", "Chr10", 500, 900, "-"), ("TUP1", "Chr2", 10, 20, "+")]
    assert result.unplaced == ["SAP3"] and result.not_found == ["XYZ"]


# --- PatMatch: only the list's genes -------------------------------------------------------------------

@pytest.fixture
def fasta_file():
    content = (">C1_00060W_A TUP1\nATGCCCGGG\n>C1_00060W_B TUP1\nATGCCCGGA\n"
               ">CR_07890W_A EFG1\nATGAAATTT\nGGG\n>C3_05230W_A SAP3\nATGTTT\n")
    with tempfile.NamedTemporaryFile(mode="w", suffix=".fasta", delete=False) as f:
        f.write(content)
    yield f.name
    os.unlink(f.name)


def test_subset_fasta(fasta_file):
    path, kept = patmatch_service._subset_fasta(fasta_file, ["c1_00060w_a", "CR_07890W_A", " "])
    try:
        with open(path) as f:
            text = f.read()
    finally:
        os.unlink(path)
    assert kept == 3
    assert text == ">C1_00060W_A TUP1\nATGCCCGGG\n>C1_00060W_B TUP1\nATGCCCGGA\n>CR_07890W_A EFG1\nATGAAATTT\nGGG\n"


def test_patmatch_list_search(fasta_file, monkeypatch):
    from cgd.core.patmatch_config import DatasetConfig, PatternType
    config = DatasetConfig(name="orf_coding_test", display_name="Test ORFs", description="", fasta_file=fasta_file,
                           pattern_type=PatternType.DNA, organism="C. albicans", assembly="A22")
    monkeypatch.setattr(patmatch_service, "get_dataset_config", lambda key: config)
    monkeypatch.setattr(patmatch_service, "_check_binary_available", lambda: False)
    monkeypatch.setattr(patmatch_service, "_lookup_feature_details", lambda db, names: {})
    from cgd.schemas.patmatch_schema import PatmatchSearchRequest

    request = PatmatchSearchRequest(pattern="ATG", dataset="orf_coding_test", strand="watson",
                                    feature_names=["C1_00060W_A"])
    created = []
    real_subset = patmatch_service._subset_fasta

    def subset(path, genes):
        out = real_subset(path, genes)
        created.append(out[0])
        return out

    monkeypatch.setattr(patmatch_service, "_subset_fasta", subset)
    response = patmatch_service.run_patmatch_search(None, request)
    assert response.success
    assert sorted(h.sequence_name for h in response.result.hits) == ["C1_00060W_A", "C1_00060W_B"]
    assert response.result.dataset == "Test ORFs (2 sequences of the gene list)"
    assert not os.path.exists(created[0])  # the subset file is removed

    none = patmatch_service.run_patmatch_search(None, request.model_copy(update={"feature_names": ["XYZ"]}))
    assert not none.success and "None of the genes" in none.error


# --- GO Slim Mapper genome counts ----------------------------------------------------------------------

def test_genome_slim_counts(monkeypatch):
    monkeypatch.setattr(slim, "_genome_cache", {})
    monkeypatch.setattr(slim, "gene_list_names", lambda db, organism_no: _Names(ROWS))
    annotations = [(1, 101), (3, 102), (4, 102), (5, 101), (2, 103), (6, 104)]
    ancestors = [(101, 10), (102, 10), (102, 20), (103, 30)]

    db = MagicMock()
    annotation_query = MagicMock()
    annotation_query.join.return_value = annotation_query
    annotation_query.filter.return_value = annotation_query
    annotation_query.all.return_value = annotations
    path_query = MagicMock()
    path_query.filter.return_value = ancestors
    db.query.side_effect = lambda *cols: annotation_query if len(cols) == 2 and db.query.call_count == 1 \
        else path_query

    counts, total = slim._genome_slim_counts(db, 3, "p", None, {10, 20, 104})
    # loci 1, 3 (with its _B allele), 2 and 6 have annotations; orf19.610 is not a locus
    assert total == 4
    assert counts == {10: 2, 20: 1, 104: 1}
    # cached
    assert slim._genome_slim_counts(db, 3, "P", None, {10, 20, 104}) == (counts, total)
    assert db.query.call_count == 2
