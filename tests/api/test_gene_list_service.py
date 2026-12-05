"""
Tests for the Gene List Workbench service (cgd/api/services/gene_list_service.py).

Tests cover:
- Feature name lookups: C. albicans _B alleles map to their _A twin; gene names
  win over systematic names; orf19 records don't claim gene names
- PathoYeastract regulator targets: documented targets only, flagged by
  binding / expression evidence; missing species directory
- Regulator annotations by evidence kind, with CGD REGULATION rows added
- Domain search by accession or description words, most genes first
- Enrichment: the enriched term, its list genes, fold enrichment and FDR;
  a list with no known genes
"""
import json
from unittest.mock import MagicMock

import pytest

from cgd.api.services import gene_list_service as svc
from cgd.schemas.gene_list_schema import GeneListEnrichmentRequest, RegulationEvidence

ROWS = [
    (1, "CR_07890W_A", "EFG1"),
    (2, "C1_00060W_A", "TUP1"),
    (3, "C3_05230W_A", "SAP3"),
    (4, "C3_05230W_B", "SAP3"),
    (5, "orf19.610", "EFG1"),
    (6, "C2_08890W_A", None),
]


@pytest.fixture(autouse=True)
def clear_cache(monkeypatch):
    monkeypatch.setattr(svc, "_cache", {})


@pytest.fixture
def names(monkeypatch):
    names = svc._Names(ROWS)
    monkeypatch.setattr(svc, "_names", lambda db, organism_no: names)
    return names


def test_names(names):
    assert names.feature_no("C3_05230W_B") == 3  # _B allele -> _A twin
    assert names.feature_no("c2_08890w_a") == 6
    assert names.lookup("efg1") == 1  # not the orf19 record
    assert names.lookup("orf19.610") == 5
    assert names.lookup("NOPE") is None
    assert names.label(6) == "C2_08890W_A" and names.label(2) == "TUP1"


@pytest.fixture
def regulation_dir(tmp_path, monkeypatch):
    species = tmp_path / "C_albicans_SC5314"
    species.mkdir()
    (species / "_regulators.json").write_text(json.dumps(["CR_07890W_A", "C1_00060W_A"]))
    (species / "CR_07890W_A.json").write_text(json.dumps({"tf": {"targets": [
        {"orf": "C3_05230W_B", "documented": True, "binding": True, "expression": False},
        {"orf": "C2_08890W_A", "documented": True, "binding": False, "expression": True},
        {"orf": "C1_00060W_A", "documented": False, "potential": True},
    ]}}))
    (species / "C1_00060W_A.json").write_text("{not json")  # unreadable: skipped
    monkeypatch.setattr(svc, "regulation_data_dir", lambda: tmp_path)
    return tmp_path


def test_pathoyeastract_targets(regulation_dir):
    targets = svc._pathoyeastract_targets("C_albicans_SC5314")
    assert targets == {"CR_07890W_A": {"C3_05230W_B": {"binding"}, "C2_08890W_A": {"expression"}}}
    assert svc._pathoyeastract_targets("C_dubliniensis_CD36") == {}


def _db_with_regulation_rows(rows):
    db = MagicMock()
    db.query.return_value.join.return_value.filter.return_value.all.return_value = rows
    return db


@pytest.mark.parametrize("evidence, expected", [
    (RegulationEvidence.ANY, {3: {1}, 6: {1, 2}}),
    (RegulationEvidence.BINDING, {3: {1}}),
    (RegulationEvidence.EXPRESSION, {6: {1, 2}}),
])
def test_regulator_annotations(regulation_dir, names, monkeypatch, evidence, expected):
    monkeypatch.setattr(svc, "_organism_abbrev", lambda db, organism_no: "C_albicans_SC5314")
    db = _db_with_regulation_rows([(2, 6, "Indirect")])  # CGD-curated: TUP1 -> C2_08890W_A
    assert dict(svc._regulator_annotations(db, 3, evidence)) == expected


def test_search_domains(monkeypatch):
    annotations = {1: {"IPR001", "IPR002"}, 2: {"IPR001"}, 3: {"IPR003"}}
    descriptions = {"IPR001": "Agglutinin-like protein", "IPR002": "Zinc finger, C2H2",
                    "IPR003": "Agglutinin-like repeat"}
    monkeypatch.setattr(svc, "_domain_rows", lambda db, organism_no: (annotations, descriptions))
    terms = svc.search_domains(MagicMock(), 3, "agglutinin").terms
    assert [(t.term_id, t.gene_count) for t in terms] == [("IPR001", 2), ("IPR003", 1)]
    assert [t.term_id for t in svc.search_domains(MagicMock(), 3, "ipr002").terms] == ["IPR002"]
    assert len(svc.search_domains(MagicMock(), 3, "", limit=2).terms) == 2


def test_enrichment(names, monkeypatch):
    background = list(range(1, 101))
    annotations = {f: {"IPR001"} for f in (1, 2, 3)}  # every annotated gene is in the list
    annotations.update({f: {"IPR009"} for f in range(10, 60)})
    monkeypatch.setattr(svc.pe, "_get_feature_nos_for_genes", lambda db, genes, organism_no: ([1, 2, 3, 4], ["XYZ"]))
    monkeypatch.setattr(svc.pe, "build_background", lambda db, organism_no, genes: (background, "default", []))
    monkeypatch.setattr(svc, "_domain_rows", lambda db, organism_no: (annotations, {"IPR001": "Adhesin domain"}))

    request = GeneListEnrichmentRequest(genes=["EFG1", "TUP1", "SAP3", "C3_05230W_B", "XYZ"], organism_no=3)
    result = svc.domain_enrichment(MagicMock(), request)

    assert result.success and result.category == "domain"
    # SAP3's _B allele (4) is counted once, as its _A twin (3)
    assert result.query_genes_found == 3 and result.query_genes_not_found == ["XYZ"]
    assert result.background_size == 100 and result.terms_tested == 1
    [term] = result.enriched_terms
    assert (term.term_id, term.term_name, term.query_count, term.background_count) == ("IPR001", "Adhesin domain", 3, 3)
    assert term.fold_enrichment == pytest.approx(33.33)
    assert term.fdr < 0.05
    assert [g.gene_name for g in term.genes] == ["EFG1", "SAP3", "TUP1"]


def test_enrichment_no_genes(names, monkeypatch):
    monkeypatch.setattr(svc.pe, "_get_feature_nos_for_genes", lambda db, genes, organism_no: ([], ["XYZ"]))
    monkeypatch.setattr(svc, "_domain_rows", lambda db, organism_no: ({}, {}))
    result = svc.domain_enrichment(MagicMock(), GeneListEnrichmentRequest(genes=["XYZ"], organism_no=3))
    assert not result.success and result.query_genes_not_found == ["XYZ"]
