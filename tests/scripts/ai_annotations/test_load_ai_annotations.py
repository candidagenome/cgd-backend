"""Tests for the download files written by scripts/ai_annotations/load_ai_annotations.py."""
import importlib.util
from pathlib import Path

SCRIPT = Path(__file__).resolve().parents[3] / "scripts" / "ai_annotations" / "load_ai_annotations.py"
spec = importlib.util.spec_from_file_location("load_ai_annotations", SCRIPT)
loader = importlib.util.module_from_spec(spec)
spec.loader.exec_module(loader)

META = {"set_id": "demo_ai", "organism_abbrev": "C_auris_B8441", "method": "DemoAI", "generated": "2026-12",
        "loaded": "2026-12-03", "gene_count": 2}
RECORDS = [
    {"feature_name": "B9J08_000001", "accession": "KAK0000001.1", "confidence": 0.9,
     "annotation": "Putative kinase;\ncytoplasmic\tprotein.",
     "claims": [{"number": 1, "type": "function", "confidence": 0.95, "statement": "Kinase domain",
                 "evidence": [{"type": "motif_match", "source": "HMMER/Pfam", "source_id": "PF00069",
                               "description": "Protein kinase domain"},
                              {"type": "homology", "source": "BLAST", "source_id": None,
                               "description": "Similar to S. cerevisiae kinases"}]}]},
    {"feature_name": "B9J08_000002", "accession": None, "confidence": None, "annotation": "Unknown function.",
     "claims": [{"number": 1, "type": "localization", "confidence": 0.5, "statement": "Nuclear",
                 "evidence": []}]},
]


def read(path):
    lines = path.read_text().splitlines()
    notes = [line for line in lines if line.startswith("!")]
    rows = [line.split("\t") for line in lines if not line.startswith("!")]
    return notes, rows


def test_write_downloads(tmp_path):
    loader.write_downloads(tmp_path, META, RECORDS)

    notes, rows = read(tmp_path / "C_auris_B8441_demo_ai_ai_predicted_functions.tab")
    assert any("NOT curated" in n for n in notes) and any("DemoAI (2026-12)" in n for n in notes)
    assert rows[0] == ["CGD systematic name", "NCBI accession", "AI-predicted function", "Mean confidence"]
    # embedded tabs and newlines cannot break the columns
    assert rows[1] == ["B9J08_000001", "KAK0000001.1", "Putative kinase; cytoplasmic protein.", "0.9"]
    assert rows[2] == ["B9J08_000002", "", "Unknown function.", ""]

    _, rows = read(tmp_path / "C_auris_B8441_demo_ai_ai_predicted_function_evidence.tab")
    assert len(rows) == 4  # header, two evidence items, one claim without evidence
    assert all(len(row) == 9 for row in rows)
    assert rows[1][7] == "PF00069" and rows[2][7] == ""
    assert rows[3][:5] == ["B9J08_000002", "1", "localization", "0.5", "Nuclear"] and rows[3][5:] == [""] * 4
    assert not list(tmp_path.glob("*.new"))
