"""
Tests for gene co-expression (coexpression_service.py) and the Gene List
Workbench network (gene_list_network_service.py).

Tests cover:
- Co-expression: genes with matching profiles in every study score highest;
  nearly flat genes and studies with too few conditions are left out; an
  organism needs two usable studies; list pairs use genome-wide ranks
- Interaction kinds from BioGRID experiment types
- Shared-term edges need min_shared terms; large networks keep the strongest
  edges of each type
- The network: edge types, neighbors joining 2+ list genes, term nodes
"""
from unittest.mock import MagicMock

import numpy as np
import pytest

from cgd.api.services import coexpression_service as coexpression
from cgd.api.services import gene_list_network_service as net
from cgd.schemas.gene_list_schema import NetworkEdge, NetworkRequest


def _matrix(n_genes=600, conditions=(8, 8, 3), seed=1):
    """Random log-scale profiles; genes 0-2 share a pattern (2 inverted), gene 3 is flat."""
    rng = np.random.default_rng(seed)
    columns = [(f"study{s}", f"c{j}") for s, n in enumerate(conditions) for j in range(n)]
    log2 = rng.normal(0, 1, (n_genes, len(columns)))
    pattern = rng.normal(0, 2, len(columns))
    log2[0] = pattern + rng.normal(0, 0.1, len(columns))
    log2[1] = pattern + rng.normal(0, 0.1, len(columns))
    log2[2] = -pattern
    log2[3] = 0.01 * rng.normal(0, 1, len(columns))
    return 2.0 ** log2, list(range(100, 100 + n_genes)), columns


@pytest.fixture
def model():
    return coexpression.CoexpressionModel(*_matrix())


def test_model_studies(model):
    assert [s[0] for s in model.studies] == ["study0", "study1"]  # study2 has 3 conditions
    assert model.available and model.min_shared == 2
    assert not model.studies[0][2][3]  # flat gene unusable


def test_top_partners(model):
    partners = coexpression.top_partners(model, 100, 5)
    assert partners[0][0] == 101 and partners[0][1] > 3
    assert 102 not in [f for f, _ in partners]  # anti-correlated
    assert 103 not in [f for f, _ in coexpression.top_partners(model, 100, 600)]  # flat
    assert coexpression.top_partners(model, 999, 5) == []


def test_list_pairs(model):
    pairs = coexpression.list_pairs(model, [100, 101, 102, 999], top=5)
    assert list(pairs) == [(100, 101)] and pairs[(100, 101)][1] == 1


def test_one_study_is_not_enough():
    assert not coexpression.CoexpressionModel(*_matrix(conditions=(8, 3))).available


@pytest.mark.parametrize("experiment, kind", [
    ("Synthetic Lethality", "genetic"), ("Dosage Rescue", "genetic"), ("Negative Genetic", "genetic"),
    ("Phenotypic Suppression", "genetic"), ("Two-hybrid", "physical"), ("Affinity Capture-MS", "physical"),
    (None, "physical"),
])
def test_interaction_kind(experiment, kind):
    assert net.interaction_kind(experiment) == kind


def test_shared_term_edges():
    found = [("GO:1", "a", 10, [1, 2, 3]), ("GO:2", "b", 5, [1, 2])]
    edges = net._shared_term_edges(found, "shared_go")  # min_shared 2
    assert [(e.source, e.target, e.weight, e.detail) for e in edges] == [("1", "2", 2, ["b", "a"])]
    assert len(net._shared_term_edges(found, "domain")) == 3  # min_shared 1


def test_limit_edges():
    edges = [NetworkEdge(source="1", target=str(i), type="coexpression", weight=i) for i in range(30)]
    edges += [NetworkEdge(source="2", target=str(i), type="physical", weight=1) for i in range(10)]
    kept, notes = net._limit_edges(edges, 20)
    assert len(kept) == 20 and notes
    assert min(e.weight for e in kept if e.type == "coexpression") == 15
    assert net._limit_edges(edges, 100) == (edges, [])


@pytest.fixture
def sources(monkeypatch):
    names = net.gl._Names([(1, "C1_A", "EFG1"), (2, "C2_A", "TEC1"), (3, "C3_A", "HWP1"), (4, "C4_A", "NDT80"),
                           (5, "C5_A", None)])
    monkeypatch.setattr(net.gl, "_names", lambda db, organism_no: names)
    monkeypatch.setattr(net.gl, "resolve_list", lambda db, genes, organism_no: ([1, 2, 3], ["XYZ"]))
    monkeypatch.setattr(net.gl, "regulation_pairs", lambda db, organism_no: {
        (1, 3): {"binding"}, (4, 1): {"binding"}, (4, 2): {"binding"}, (2, 3): {"expression"},
    })
    monkeypatch.setattr(net, "_interaction_pairs", lambda db, organism_no: {
        ("physical", 1, 2): {"count": 3, "experiments": {"Two-hybrid"}},
        ("genetic", 3, 5): {"count": 1, "experiments": {"Synthetic Lethality"}},
    })
    monkeypatch.setattr(net, "_term_sets", lambda db, kind, organism_no: (
        {"GO:0000001": frozenset({1, 2, 3}), "GO:0000002": frozenset(range(1, 500))}, {"GO:0000001": "hyphal"}))
    monkeypatch.setattr(net.coexpression, "get_model", lambda db, organism_no: None)
    db = MagicMock()
    db.query.return_value.filter.return_value.all.return_value = [(3, "Hyphal wall protein")]
    return db


def test_network(sources):
    request = NetworkRequest(genes=["EFG1", "TEC1", "HWP1", "XYZ"], organism_no=3,
                             edge_types=["physical", "genetic", "regulation", "coexpression"])
    result = net.get_network(sources, request)
    assert result.list_size == 3 and result.not_found == ["XYZ"]
    # binding evidence only by default; the genetic edge leaves the list
    assert result.edge_counts == {"physical": 1, "regulation": 1}
    [reg] = [e for e in result.edges if e.type == "regulation"]
    assert (reg.source, reg.target, reg.directed) == ("1", "3", True)
    assert any("co-expression is not available" in n for n in result.notes)
    assert {n.id: n.headline for n in result.nodes}["3"] == "Hyphal wall protein"


def test_network_neighbors(sources):
    result = net.get_network(sources, NetworkRequest(genes=["x"], organism_no=3, edge_types=["regulation"],
                                                     neighbors=5))
    # NDT80 regulates EFG1 and TEC1; gene 5 touches only HWP1 (and by interaction, not asked)
    assert [n.name for n in result.nodes if not n.in_list] == ["NDT80"]
    assert result.edge_counts == {"regulation": 3}


def test_network_term_nodes(sources):
    result = net.get_network(sources, NetworkRequest(genes=["x"], organism_no=3, edge_types=["shared_go"],
                                                     term_nodes=True))
    [term] = [n for n in result.nodes if n.kind == "term"]  # GO:0000002 is too large to count
    assert (term.id, term.name, term.genome_genes, term.degree) == ("t:shared_go:GO:0000001", "hyphal", 3, 3)


def test_network_unknown_type(sources):
    with pytest.raises(Exception):
        net.get_network(sources, NetworkRequest(genes=["x"], organism_no=3, edge_types=["telepathy"]))
