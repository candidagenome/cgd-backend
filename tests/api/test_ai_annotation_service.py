"""Tests for AI-predicted gene annotations (cgd/api/services/ai_annotation_service.py)."""
import json
import os

import pytest

from cgd.api.services import ai_annotation_service as svc

META = {"set_id": "demo_ai", "organism_abbrev": "C_auris_B8441", "method": "DemoAI", "generated": "2026-12",
        "loaded": "2026-12-02", "gene_count": 1, "source_file": "demo.xlsx"}
RECORD = {
    "feature_name": "B9J08_000001", "accession": "KAK0000001.1", "confidence": 0.9,
    "annotation": "Putative kinase; cytoplasmic protein.",
    "claims": [{"number": 1, "type": "function", "confidence": 0.95, "statement": "Kinase domain",
                "evidence": [{"type": "motif_match", "source": "HMMER/Pfam", "source_id": "PF00069",
                              "description": "Protein kinase domain"}]}],
}


@pytest.fixture
def data_dir(tmp_path, monkeypatch):
    set_dir = tmp_path / "C_auris_B8441" / "demo_ai"
    set_dir.mkdir(parents=True)
    (set_dir / "set.json").write_text(json.dumps(META))
    (set_dir / "annotations.json").write_text(json.dumps([RECORD]))
    # a half-written reload must be ignored
    (tmp_path / "C_auris_B8441" / "demo_ai.new").mkdir()
    monkeypatch.setattr(svc.settings, "ai_annotation_data_dir", str(tmp_path))
    monkeypatch.setattr(svc, "_sets", {})
    monkeypatch.setattr(svc, "_genes", {})
    return tmp_path


def test_annotation_for_gene(data_dir):
    [ann] = svc.get_for_feature("C_auris_B8441", "b9j08_000001")
    assert ann.method == "DemoAI" and ann.generated == "2026-12" and ann.set_id == "demo_ai"
    assert ann.annotation.startswith("Putative kinase") and ann.confidence == 0.9
    assert ann.claims[0].evidence[0].source_id == "PF00069"


def test_no_annotation(data_dir):
    assert svc.get_for_feature("C_auris_B8441", "B9J08_999999") == []
    assert svc.get_for_feature("C_albicans_SC5314", "B9J08_000001") == []  # other organism
    assert svc.get_for_feature(None, "B9J08_000001") == []


def test_missing_data_dir(tmp_path, monkeypatch):
    monkeypatch.setattr(svc.settings, "ai_annotation_data_dir", str(tmp_path / "absent"))
    assert svc.get_for_feature("C_auris_B8441", "B9J08_000001") == []


def test_unreadable_set_is_skipped(data_dir):
    (data_dir / "C_auris_B8441" / "demo_ai" / "annotations.json").write_text("{not json")
    assert svc.get_for_feature("C_auris_B8441", "B9J08_000001") == []


def test_reload_on_change(data_dir):
    assert svc.get_for_feature("C_auris_B8441", "B9J08_000001")[0].confidence == 0.9
    path = data_dir / "C_auris_B8441" / "demo_ai" / "annotations.json"
    path.write_text(json.dumps([{**RECORD, "confidence": 0.5}]))
    stat = path.stat()
    os.utime(path, (stat.st_atime, stat.st_mtime + 5))
    assert svc.get_for_feature("C_auris_B8441", "B9J08_000001")[0].confidence == 0.5


def test_superseded_set_hidden_for_shared_genes(data_dir):
    newer = data_dir / "C_auris_B8441" / "demo_ai_chr7"
    newer.mkdir()
    (newer / "set.json").write_text(json.dumps({**META, "set_id": "demo_ai_chr7", "supersedes": ["demo_ai"]}))
    (newer / "annotations.json").write_text(json.dumps([
        {**RECORD, "annotation": "Putative kinase (newer run)."},
        {**RECORD, "feature_name": "B9J08_000002", "annotation": "Putative transporter."},
    ]))
    [ann] = svc.get_for_feature("C_auris_B8441", "B9J08_000001")
    assert ann.set_id == "demo_ai_chr7" and ann.annotation.endswith("(newer run).")
    assert [a.set_id for a in svc.get_for_feature("C_auris_B8441", "B9J08_000002")] == ["demo_ai_chr7"]


def test_superseded_set_kept_for_other_genes(data_dir):
    newer = data_dir / "C_auris_B8441" / "demo_ai_chr7"
    newer.mkdir()
    (newer / "set.json").write_text(json.dumps({**META, "set_id": "demo_ai_chr7", "supersedes": ["demo_ai"]}))
    (newer / "annotations.json").write_text(json.dumps([{**RECORD, "feature_name": "B9J08_000002"}]))
    assert [a.set_id for a in svc.get_for_feature("C_auris_B8441", "B9J08_000001")] == ["demo_ai"]


class FakeResult:
    def __init__(self, rows):
        self.rows = rows

    def all(self):
        return self.rows


class FakeDb:
    """Answers each execute() with the next canned rows."""

    def __init__(self, *answers):
        self.answers = list(answers)

    def execute(self, _statement):
        return FakeResult(self.answers.pop(0))


def test_list_sets(data_dir):
    [demo] = svc.list_sets(FakeDb([("C_auris_B8441", "Candida auris B8441")]))
    assert demo.set_id == "demo_ai" and demo.organism_name == "Candida auris B8441"
    assert (demo.gene_count, demo.claim_count, demo.evidence_count) == (1, 1, 1)
    assert demo.downloads[0].url == ("/download/chromosomal_feature_files/C_auris_B8441/"
                                     "C_auris_B8441_demo_ai_ai_predicted_functions.tab")


def test_list_sets_marks_superseded(data_dir):
    newer = data_dir / "C_auris_B8441" / "newer_ai"
    newer.mkdir()
    (newer / "set.json").write_text(json.dumps({**META, "set_id": "newer_ai", "loaded": "2026-12-08",
                                                "supersedes": ["demo_ai"]}))
    (newer / "annotations.json").write_text(json.dumps([RECORD]))
    sets = svc.list_sets(FakeDb([]))
    assert [s.set_id for s in sets] == ["newer_ai", "demo_ai"]
    assert sets[1].superseded_by == ["newer_ai"] and sets[0].supersedes == ["demo_ai"]


def test_list_genes(data_dir):
    [gene] = svc.list_genes(FakeDb([("B9J08_000001", "KIN1", "Putative kinase")]), "demo_ai")
    assert gene.gene_name == "KIN1" and gene.curated_description == "Putative kinase"
    assert gene.annotation.startswith("Putative kinase") and gene.claim_count == 1


def test_list_genes_cached(data_dir):
    first = svc.list_genes(FakeDb([("B9J08_000001", "KIN1", None)]), "demo_ai")
    assert svc.list_genes(FakeDb(), "demo_ai") is first  # no second query


def test_list_genes_unknown_set(data_dir):
    with pytest.raises(svc.AiAnnotationSetNotFound):
        svc.list_genes(FakeDb([]), "nope")


def test_no_sets(tmp_path, monkeypatch):
    monkeypatch.setattr(svc.settings, "ai_annotation_data_dir", str(tmp_path / "absent"))
    assert svc.list_sets(FakeDb()) == []


def test_method_url(data_dir):
    assert svc.get_for_feature("C_auris_B8441", "B9J08_000001")[0].method_url is None
    set_json = data_dir / "C_auris_B8441" / "demo_ai" / "set.json"
    set_json.write_text(json.dumps({**META, "method_url": "https://example.org/"}))
    stat = set_json.stat()
    os.utime(set_json, (stat.st_atime, stat.st_mtime + 5))  # picked up without a restart
    assert svc.get_for_feature("C_auris_B8441", "B9J08_000001")[0].method_url == "https://example.org/"
    assert svc.list_sets(FakeDb([]))[0].method_url == "https://example.org/"
