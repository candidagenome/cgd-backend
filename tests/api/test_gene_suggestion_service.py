"""
Tests for the Gene Suggestion review service.

Review sets are written to a temporary directory; the two database lookups
(current Lit Guide links and reference details) are stubbed.
"""
import io
import os
import json
from unittest.mock import MagicMock

import pytest
from openpyxl import load_workbook

from cgd.api.services.curation.gene_suggestion_service import (
    GeneSuggestionError,
    GeneSuggestionService,
)

SET_NAME = "test_set"


def _gene(feature_no, gene_name, score, species="albicans", forms=None, counts=None):
    return {
        "feature_no": feature_no, "gene_name": gene_name, "feature_name": f"C1_{feature_no:05d}C_A",
        "species": species, "score": score, "counts": counts or {"RESULTS": 2},
        "forms": forms or [gene_name], "match_types": ["gene_name"], "ambiguous": False,
        "example_section": "RESULTS", "example_text": f"... {gene_name} was induced ...",
        "curated_at_run": False,
    }


PAPERS = [
    {
        "pmid": 111, "pmcid": "PMC111", "source": "bioc", "year": 2020,
        "title": "ALS3 in Candida albicans adhesion", "species": ["albicans"], "species_source": "title",
        "species_counts": {"TITLE": {"albicans": 1}, "ABSTRACT": {}, "BODY": {"albicans": 9}},
        "reviews_topic": False,
        "genes": [_gene(1, "ALS3", 12.0), _gene(2, "EFG1", 5.0), _gene(3, "URA3", 1.2)],
    },
    {
        "pmid": 222, "pmcid": "PMC222", "source": "epmc", "year": 2023,
        "title": "Drug resistance in Candida glabrata", "species": ["glabrata"], "species_source": "title",
        "species_counts": {"TITLE": {"glabrata": 1}, "ABSTRACT": {}, "BODY": {}},
        "reviews_topic": True,
        "genes": [_gene(10, "PDR1", 8.0, species="glabrata"), _gene(11, "CDR1", 4.5, species="glabrata")],
    },
]


@pytest.fixture
def service(tmp_path):
    set_dir = tmp_path / SET_NAME
    set_dir.mkdir()
    (set_dir / "suggestions.json").write_text(json.dumps({
        "description": "test", "created": "2026-12-28", "threshold": 4, "papers": PAPERS,
    }))
    svc = GeneSuggestionService(MagicMock(), root=tmp_path)
    # EFG1 (paper 111) and PDR1 (paper 222) are already linked in the Lit Guide
    svc._linked_genes = lambda pmids: {
        111: {2: {"feature_no": 2, "feature_name": "C1_00002C_A", "gene_name": "EFG1",
                  "organism_name": "Candida albicans SC5314"}},
        222: {10: {"feature_no": 10, "feature_name": "C1_00010C_A", "gene_name": "PDR1",
                   "organism_name": "Candida glabrata CBS138"}},
    }
    svc._references = lambda pmids: {
        111: {"reference_no": 5001, "citation": "Smith (2020)", "title": "ALS3 in Candida albicans adhesion",
              "year": 2020, "abstract": "ALS3 mediates adhesion."},
    }
    return svc


def _gene_names(result):
    return {pmid_genes for p in result["papers"] for pmid_genes in (g["gene_name"] for g in p["genes"])}


class TestListSets:
    def test_lists_set_with_counts(self, service):
        sets = service.list_sets()
        assert sets == [{"name": SET_NAME, "description": "test", "created": "2026-12-28",
                         "threshold": 4, "papers": 2, "decided": 0}]

    def test_missing_root(self, tmp_path):
        assert GeneSuggestionService(MagicMock(), root=tmp_path / "nope").list_sets() == []


class TestGetPapers:
    def test_review_view_hides_linked_and_low_score(self, service):
        result = service.get_papers(SET_NAME)
        assert _gene_names(result) == {"ALS3", "CDR1"}
        assert result["total_genes"] == 2
        assert result["cutoff"] == 4
        assert result["counts"] == {"Y": 0, "N": 0, "?": 0, "undecided": 2}

    def test_newest_paper_first(self, service):
        assert [p["pmid"] for p in service.get_papers(SET_NAME)["papers"]] == [222, 111]

    def test_suggested_view_keeps_linked(self, service):
        result = service.get_papers(SET_NAME, view="suggested")
        assert _gene_names(result) == {"ALS3", "EFG1", "PDR1", "CDR1"}
        efg1 = next(g for p in result["papers"] for g in p["genes"] if g["gene_name"] == "EFG1")
        assert efg1["linked"] is True

    def test_all_view_and_min_score(self, service):
        assert "URA3" in _gene_names(service.get_papers(SET_NAME, view="all"))
        assert _gene_names(service.get_papers(SET_NAME, view="all", min_score=6)) == {"ALS3", "PDR1"}

    def test_species_filter(self, service):
        result = service.get_papers(SET_NAME, view="suggested", species="glabrata")
        assert [p["pmid"] for p in result["papers"]] == [222]

    def test_search_gene_and_title(self, service):
        assert _gene_names(service.get_papers(SET_NAME, view="all", search="ura3")) == {"URA3"}
        assert _gene_names(service.get_papers(SET_NAME, search="glabrata")) == {"CDR1"}
        assert _gene_names(service.get_papers(SET_NAME, view="all", search="111")) == {"ALS3", "EFG1", "URA3"}

    def test_reference_details_and_fallback(self, service):
        papers = {p["pmid"]: p for p in service.get_papers(SET_NAME)["papers"]}
        assert papers[111]["reference_no"] == 5001
        assert papers[111]["abstract"] == "ALS3 mediates adhesion."
        assert papers[111]["linked_genes"][0]["gene_name"] == "EFG1"
        assert papers[111]["total_genes"] == 3
        assert papers[222]["reference_no"] is None
        assert papers[222]["title"] == "Drug resistance in Candida glabrata"

    def test_pagination(self, service):
        result = service.get_papers(SET_NAME, offset=1, limit=1)
        assert result["total_papers"] == 2
        assert [p["pmid"] for p in result["papers"]] == [111]

    @pytest.mark.parametrize("kwargs", [{"view": "bogus"}, {"decision": "maybe"}])
    def test_bad_filters(self, service, kwargs):
        with pytest.raises(GeneSuggestionError):
            service.get_papers(SET_NAME, **kwargs)

    @pytest.mark.parametrize("name", ["../etc", "", "nope"])
    def test_bad_set_name(self, service, name):
        with pytest.raises(GeneSuggestionError):
            service.get_papers(name)


class TestDecisions:
    def test_mark_filter_and_clear(self, service):
        saved = service.set_decision(SET_NAME, 111, 1, "Y", "JODI")
        assert saved["decision"] == "Y" and saved["decided_by"] == "JODI"

        result = service.get_papers(SET_NAME, decision="Y")
        assert _gene_names(result) == {"ALS3"}
        assert result["counts"] == {"Y": 1, "N": 0, "?": 0, "undecided": 1}
        assert _gene_names(service.get_papers(SET_NAME, decision="undecided")) == {"CDR1"}
        assert service.list_sets()[0]["decided"] == 1

        service.set_decision(SET_NAME, 111, 1, None, "JODI")
        assert service.get_papers(SET_NAME, decision="Y")["total_genes"] == 0

    def test_batch_marks(self, service):
        marks = [{"pmid": 111, "feature_no": 3, "decision": "N"}, {"pmid": 222, "feature_no": 11, "decision": "?"}]
        assert service.set_decisions(SET_NAME, marks, "JODI") == 2
        assert service.get_papers(SET_NAME, view="all")["counts"] == {"Y": 0, "N": 1, "?": 1, "undecided": 3}

    def test_rejects_unknown_pair_and_value(self, service):
        with pytest.raises(GeneSuggestionError):
            service.set_decision(SET_NAME, 111, 10, "Y", "JODI")
        with pytest.raises(GeneSuggestionError):
            service.set_decision(SET_NAME, 111, 1, "maybe", "JODI")
        with pytest.raises(GeneSuggestionError):
            service.set_decisions(SET_NAME, [{"pmid": 999, "feature_no": 1, "decision": "Y"}], "JODI")

    def test_paper_note(self, service):
        service.set_paper_note(SET_NAME, 222, "  paper is about C. auris ", "JODI")
        assert next(p for p in service.get_papers(SET_NAME)["papers"] if p["pmid"] == 222)["note"] == \
            "paper is about C. auris"
        service.set_paper_note(SET_NAME, 222, "", "JODI")
        assert next(p for p in service.get_papers(SET_NAME)["papers"] if p["pmid"] == 222)["note"] == ""
        with pytest.raises(GeneSuggestionError):
            service.set_paper_note(SET_NAME, 999, "x", "JODI")


class TestExport:
    def test_workbook_has_marks(self, service):
        service.set_decision(SET_NAME, 111, 1, "Y", "JODI")
        service.set_paper_note(SET_NAME, 111, "good paper", "JODI")
        wb = load_workbook(io.BytesIO(service.export_workbook(SET_NAME)))
        assert wb.sheetnames == ["Suggestions", "Papers"]

        ws = wb["Suggestions"]
        header = [c.value for c in ws[1]]
        rows = [dict(zip(header, (c.value for c in row))) for row in ws.iter_rows(min_row=2)]
        assert len(rows) == 5
        als3 = next(r for r in rows if r["Gene"] == "ALS3")
        assert als3["Decision"] == "Y" and als3["Decided by"] == "JODI" and als3["Paper note"] == "good paper"
        assert next(r for r in rows if r["Gene"] == "EFG1")["Linked in Lit Guide"] == "Y"
        assert next(r for r in rows if r["Gene"] == "URA3")["Suggested (score >= 4)"] in ("", None)

        papers = wb["Papers"]
        assert [c.value for c in papers[2]][:3] == [111, "PMC111", 2020]


class TestSameNameLinked:
    """A suggestion whose name also matched a gene already linked to the paper (CYP51: ERG11 linked, CYP5
    suggested) is hidden from review: the curator has already decided what the name means."""

    @pytest.fixture
    def svc(self, service, tmp_path):
        path = tmp_path / SET_NAME / "suggestions.json"
        data = json.loads(path.read_text())
        data["papers"][1]["genes"][1]["alternatives"] = [10]     # CDR1's name also matched PDR1 (linked)
        path.write_text(json.dumps(data))
        os.utime(path, (path.stat().st_atime, path.stat().st_mtime + 5))
        return service

    def test_hidden_from_review(self, svc):
        assert _gene_names(svc.get_papers(SET_NAME)) == {"ALS3"}

    def test_flagged_in_other_views(self, svc):
        cdr1 = next(g for p in svc.get_papers(SET_NAME, view="suggested")["papers"] for g in p["genes"]
                    if g["gene_name"] == "CDR1")
        assert cdr1["same_name_linked"] == ["PDR1"]

    def test_exported(self, svc):
        ws = load_workbook(io.BytesIO(svc.export_workbook(SET_NAME)))["Suggestions"]
        header = [c.value for c in ws[1]]
        rows = [dict(zip(header, (c.value for c in row))) for row in ws.iter_rows(min_row=2)]
        assert next(r for r in rows if r["Gene"] == "CDR1")["Same name as linked gene"] == "PDR1"

    def test_other_species_not_hidden(self, svc, tmp_path):
        # PDR1 (glabrata, linked) shares a name with an albicans gene: a species question, kept for review
        path = tmp_path / SET_NAME / "suggestions.json"
        data = json.loads(path.read_text())
        data["papers"][1]["genes"][1]["species"] = "albicans"
        path.write_text(json.dumps(data))
        os.utime(path, (path.stat().st_atime, path.stat().st_mtime + 10))
        assert _gene_names(svc.get_papers(SET_NAME)) == {"ALS3", "CDR1"}
