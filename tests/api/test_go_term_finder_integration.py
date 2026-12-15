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

from cgd.api.services.go_term_finder_service import _build_ontology, _enrich_aspect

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
