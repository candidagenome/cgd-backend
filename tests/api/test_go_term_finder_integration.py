"""
Integration tests for GO Term Finder enrichment.

The GO-TermFinder package's own suite compares it with Perl GO::TermFinder
0.90 reference outputs. These tests run CGD's adapter end to end on a
synthetic dataset shaped like the Perl methionine-cluster example: an
ontology built from GO/GO_PATH-style rows, a 100-gene background and a
10-gene query.

Hierarchy:
  GO:0008150 biological_process (root)
  +-- GO:0006807 nitrogen compound metabolic process
  |   +-- GO:0006520 cellular amino acid metabolic process
  |       +-- GO:0000096 sulfur amino acid metabolic process
  |           +-- GO:0006555 methionine metabolic process
  +-- GO:0009987 cellular process
      +-- GO:0008152 metabolic process
"""
import pytest
from scipy.stats import hypergeom

from go_termfinder import UNANNOTATED_GO_ID

from cgd.api.services import go_term_finder_service
from cgd.api.services.go_term_finder_service import _build_ontology, _enrich_aspect, build_enrichment_graph
from cgd.schemas.go_term_finder_schema import EnrichedGoTerm, GeneHit

GOIDS = {
    "root": 8150, "nitrogen": 6807, "amino_acid": 6520, "sulfur_aa": 96,
    "methionine": 6555, "cellular": 9987, "metabolic": 8152,
}
GO_NOS = {name: i + 1 for i, name in enumerate(GOIDS)}
TERM_ROWS = [(GO_NOS[name], goid, name) for name, goid in GOIDS.items()]
PARENT_ROWS = [
    (GO_NOS["nitrogen"], GO_NOS["root"]),
    (GO_NOS["amino_acid"], GO_NOS["nitrogen"]),
    (GO_NOS["sulfur_aa"], GO_NOS["amino_acid"]),
    (GO_NOS["methionine"], GO_NOS["sulfur_aa"]),
    (GO_NOS["cellular"], GO_NOS["root"]),
    (GO_NOS["metabolic"], GO_NOS["cellular"]),
]
# GO_PATH holds every (child, ancestor) pair, not only direct parents
_parents = dict()
for child, parent in PARENT_ROWS:
    _parents.setdefault(child, []).append(parent)


def _all_ancestors(go_no):
    found = set()
    for parent in _parents.get(go_no, []):
        found |= {parent} | _all_ancestors(parent)
    return found


PARENT_ROWS = [(child, ancestor) for child in GO_NOS.values() for ancestor in _all_ancestors(child)]


def goid(name):
    return f"GO:{GOIDS[name]:07d}"


# Query: genes 1-8 methionine, 9-10 metabolic process.
# Background (100): 1-8 and 11-15 methionine (13), 16-30 amino acid, 9-10 and 31-80 metabolic (52),
# 81-100 annotated directly to the root.
DIRECT = {}
for f in range(1, 9):
    DIRECT[f] = {goid("methionine")}
for f in range(9, 11):
    DIRECT[f] = {goid("metabolic")}
for f in range(11, 16):
    DIRECT[f] = {goid("methionine")}
for f in range(16, 31):
    DIRECT[f] = {goid("amino_acid")}
for f in range(31, 81):
    DIRECT[f] = {goid("metabolic")}
for f in range(81, 101):
    DIRECT[f] = {goid("root")}
QUERY = list(range(1, 11))
BACKGROUND = list(range(1, 101))


def upper_tail(k, n, K, N):
    return float(hypergeom.sf(k - 1, N, K, n))


@pytest.fixture(scope="module")
def ontology():
    onto, _ = _build_ontology("P", TERM_ROWS, PARENT_ROWS)
    return onto


def run(ontology, query=QUERY, background=BACKGROUND, direct=DIRECT, correction="none"):
    results, n, N = _enrich_aspect(ontology, direct, query, background, correction)
    return {r.go_id: r for r in results}, n, N


class TestMethionineEnrichment:
    def test_methionine_branch_is_most_significant(self, ontology):
        res, n, N = run(ontology)
        assert (n, N) == (10, 100)
        ranked = sorted(res.values(), key=lambda r: r.p_value)
        assert ranked[0].go_id in {goid("methionine"), goid("sulfur_aa")}
        met = res[goid("methionine")]
        assert (met.query_count, met.background_count) == (8, 13)
        assert met.p_value == pytest.approx(upper_tail(8, 10, 13, 100), rel=1e-12)

    def test_ancestors_inherit_annotations(self, ontology):
        res, _, _ = run(ontology)
        # amino acid metabolism: 8 query genes; background 13 methionine + 15 amino acid
        aa = res[goid("amino_acid")]
        assert (aa.query_count, aa.background_count) == (8, 28)
        # metabolic process: query genes 9-10; background 9-10 and 31-80
        met = res[goid("metabolic")]
        assert (met.query_count, met.background_count) == (2, 52)

    def test_root_counts_direct_annotations_only(self, ontology):
        res, _, _ = run(ontology)
        # No query gene is annotated directly to the root
        assert goid("root") not in res

    def test_pvalues_within_bounds(self, ontology):
        res, _, _ = run(ontology)
        assert all(0.0 <= r.p_value <= 1.0 for r in res.values())


class TestBackground:
    def test_custom_background_changes_pvalues(self, ontology):
        default, _, _ = run(ontology)
        custom, n, N = run(ontology, background=list(range(1, 51)))
        assert N == 50
        met = custom[goid("methionine")]
        assert met.p_value == pytest.approx(upper_tail(8, 10, 13, 50), rel=1e-12)
        assert met.p_value > default[goid("methionine")].p_value

    def test_unannotated_background_genes_count(self, ontology):
        # 50 extra background genes with no annotation enlarge N only
        res, n, N = run(ontology, background=BACKGROUND + list(range(101, 151)))
        assert N == 150
        met = res[goid("methionine")]
        assert met.p_value == pytest.approx(upper_tail(8, 10, 13, 150), rel=1e-12)

    def test_unannotated_query_genes_count_in_query_size(self, ontology):
        res, n, N = run(ontology, query=QUERY + [120, 121], background=BACKGROUND + list(range(101, 151)))
        assert n == 12
        assert res[UNANNOTATED_GO_ID].query_count == 2
        met = res[goid("methionine")]
        assert met.p_value == pytest.approx(upper_tail(8, 12, 13, 150), rel=1e-12)

    def test_self_population(self, ontology):
        res, _, _ = run(ontology, query=BACKGROUND)
        assert all(r.p_value == pytest.approx(1.0) for r in res.values())


class TestCorrection:
    def test_bonferroni_factor_is_number_of_tested_terms(self, ontology):
        res, _, _ = run(ontology, correction="bonferroni")
        tests = len(res)
        for r in res.values():
            assert r.corrected_p_value == pytest.approx(min(1.0, r.p_value * tests))

    def test_simulation_correction_is_reproducible_and_bounded(self, ontology):
        first, _, _ = run(ontology, correction="simulation")
        second, _, _ = run(ontology, correction="simulation")
        for go_id, r in first.items():
            assert 0.0 < r.corrected_p_value <= 1.0
            assert r.corrected_p_value == second[go_id].corrected_p_value


def enriched_term(name, genes, p_value):
    return EnrichedGoTerm(
        go_no=GO_NOS[name], goid=goid(name), go_term=name, go_aspect="P", aspect_name="Biological Process",
        query_count=len(genes), query_total=10, background_count=20, background_total=100,
        query_frequency=0.0, background_frequency=0.0, fold_enrichment=1.0, p_value=p_value,
        genes=[GeneHit(feature_no=f, systematic_name=f"orf{f}", gene_name=f"GEN{f}") for f in genes],
    )


ENRICHED = [
    enriched_term("methionine", range(1, 9), 1e-10),
    enriched_term("sulfur_aa", range(1, 9), 1e-9),
    enriched_term("amino_acid", range(1, 9), 1e-7),
    enriched_term("nitrogen", range(1, 9), 1e-5),
    enriched_term("metabolic", [9, 10], 1e-3),
    enriched_term("cellular", [9, 10], 1e-2),
]


@pytest.fixture
def graph_for(monkeypatch):
    """build_enrichment_graph against a synthetic ontology, without a database."""
    def build(terms=ENRICHED, term_rows=TERM_ROWS, **kwargs):
        cache = _build_ontology("P", term_rows, PARENT_ROWS)
        monkeypatch.setattr(go_term_finder_service, "_get_ontology", lambda db, aspect: cache)
        monkeypatch.setattr(go_term_finder_service, "_relationship_types", lambda db, go_nos: {})
        graph = build_enrichment_graph(None, terms, **kwargs)
        return graph, {n.goid: n for n in graph.nodes}, {(e.source, e.target) for e in graph.edges}
    return build


class TestEnrichmentGraph:
    def test_draws_every_enriched_term_with_its_ancestors(self, graph_for):
        graph, nodes, edges = graph_for()
        assert (graph.total_enriched, graph.shown_enriched) == (6, 6)
        assert set(nodes) == {goid(name) for name in GOIDS}
        assert not nodes[goid("root")].is_enriched
        assert edges == {
            (goid("root"), goid("nitrogen")), (goid("nitrogen"), goid("amino_acid")),
            (goid("amino_acid"), goid("sulfur_aa")), (goid("sulfur_aa"), goid("methionine")),
            (goid("root"), goid("cellular")), (goid("cellular"), goid("metabolic")),
        }

    def test_genes_drawn_with_their_deepest_enriched_terms(self, graph_for):
        _, nodes, _ = graph_for()
        assert [g["gene_name"] for g in nodes[goid("methionine")].graph_genes] == [f"GEN{f}" for f in range(1, 9)]
        assert nodes[goid("amino_acid")].graph_genes == []
        assert len(nodes[goid("amino_acid")].genes) == 8
        assert [g["gene_name"] for g in nodes[goid("metabolic")].graph_genes] == ["GEN9", "GEN10"]
        assert nodes[goid("cellular")].graph_genes == []

    def test_term_missing_from_go_table_does_not_break_the_tree(self, graph_for):
        # Without sulfur amino acid metabolism in GO, methionine hangs from amino acid metabolism
        rows = [row for row in TERM_ROWS if row[1] != GOIDS["sulfur_aa"]]
        terms = [t for t in ENRICHED if t.goid != goid("sulfur_aa")]
        _, nodes, edges = graph_for(terms=terms, term_rows=rows)
        assert goid("sulfur_aa") not in nodes
        assert (goid("amino_acid"), goid("methionine")) in edges

    def test_max_terms_keeps_the_most_significant(self, graph_for):
        graph, nodes, _ = graph_for(max_terms=2)
        assert (graph.total_enriched, graph.shown_enriched) == (6, 2)
        assert nodes[goid("methionine")].is_enriched and nodes[goid("sulfur_aa")].is_enriched
        assert not nodes[goid("amino_acid")].is_enriched

    def test_single_gene_terms_are_not_drawn(self, graph_for):
        graph, nodes, _ = graph_for(terms=[enriched_term("metabolic", [9], 1e-3)])
        assert (graph.total_enriched, graph.nodes, graph.edges) == (0, [], [])
