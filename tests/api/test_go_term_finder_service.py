"""
Tests for GO Term Finder service.

Enrichment is computed by GO-TermFinder (go-termfinder-python, a port of
Perl GO::TermFinder 0.90); its own suite checks it against Perl reference
outputs. These tests cover CGD's adapter: building the ontology from
GO/GO_PATH rows, the background (population) and query handling, Perl's
counting rules (aspect root only for direct annotations, unannotated genes
as one test, terms need 2 query genes) and the correction options.
"""
import math
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest
from go_termfinder import UNANNOTATED_GO_ID
from scipy.stats import hypergeom

from cgd.api.services.go_term_finder_service import (
    _build_ontology,
    _chunk_list,
    _enrich_aspect,
    _format_goid,
    resolve_to_a22_features,
)

# biological_process (8150) -> A (1) -> B (2); biological_process -> C (3)
ROOT, A, B, C = 100, 101, 102, 103
TERM_ROWS = [(ROOT, 8150, "biological_process"), (A, 1, "term A"), (B, 2, "term B"), (C, 3, "term C"),
             (999, 9999, "obsolete term without parents")]
# GO_PATH (child, ancestor) pairs, all generations
PARENT_ROWS = [(A, ROOT), (B, A), (B, ROOT), (C, ROOT)]


def upper_tail(k, n, K, N):
    """P(X >= k) for the hypergeometric distribution."""
    return float(hypergeom.sf(k - 1, N, K, n))


@pytest.fixture
def ontology():
    onto, go_nos = _build_ontology("P", TERM_ROWS, PARENT_ROWS)
    return onto


class TestBuildOntology:
    def test_terms_parents_and_go_no_map(self):
        onto, go_nos = _build_ontology("P", TERM_ROWS, PARENT_ROWS)
        assert onto.root_id == "GO:0008150"
        assert onto.term("GO:0000002").parents == ("GO:0000001", "GO:0008150")
        assert onto.ancestors("GO:0000002") == {"GO:0000001", "GO:0008150"}
        assert go_nos == {"GO:0008150": ROOT, "GO:0000001": A, "GO:0000002": B, "GO:0000003": C}

    def test_terms_outside_the_root_are_left_out(self):
        onto, go_nos = _build_ontology("P", TERM_ROWS, PARENT_ROWS)
        assert onto.term("GO:0009999") is None
        assert "GO:0009999" not in go_nos

    def test_edges_to_other_aspects_are_ignored(self):
        onto, _ = _build_ontology("P", TERM_ROWS, PARENT_ROWS + [(B, 5000)])
        assert onto.term("GO:0000002").parents == ("GO:0000001", "GO:0008150")

    def test_missing_intermediate_term_keeps_the_ancestry(self):
        # A is missing from the GO table, but GO_PATH still links B to the root
        rows = [r for r in TERM_ROWS if r[0] != A]
        onto, go_nos = _build_ontology("P", rows, PARENT_ROWS)
        assert onto.ancestors("GO:0000002") == {"GO:0008150"}
        assert "GO:0000001" not in go_nos

    def test_missing_root_raises(self):
        with pytest.raises(ValueError):
            _build_ontology("P", [(A, 1, "term A")], [])


class TestEnrichAspect:
    # Background 1..20: 1-6 annotated to B, 7-10 to C, 11 directly to the root, 12-20 unannotated
    DIRECT = {**{f: {"GO:0000002"} for f in range(1, 7)}, **{f: {"GO:0000003"} for f in range(7, 11)},
              11: {"GO:0008150"}}
    BACKGROUND = list(range(1, 21))

    def results(self, ontology, query, correction="none"):
        results, n, N = _enrich_aspect(ontology, self.DIRECT, query, self.BACKGROUND, correction)
        return {r.go_id: r for r in results}, n, N

    def test_counts_and_pvalues(self, ontology):
        # Query: 4 genes annotated to B, 1 to C, 1 unannotated
        res, n, N = self.results(ontology, [1, 2, 3, 4, 7, 15])
        assert (n, N) == (6, 20)
        b = res["GO:0000002"]
        assert (b.query_count, b.background_count) == (4, 6)
        assert b.p_value == pytest.approx(upper_tail(4, 6, 6, 20), rel=1e-12)
        # Ancestors inherit: A has the same genes as B
        assert res["GO:0000001"].query_count == 4
        assert sorted(b.annotated_genes) == ["1", "2", "3", "4"]

    def test_terms_need_two_query_genes(self, ontology):
        res, _, _ = self.results(ontology, [1, 2, 3, 4, 7, 15])
        assert "GO:0000003" not in res  # only gene 7

    def test_root_counts_direct_annotations_only(self, ontology):
        # Genes 11 and 12: only 11 is annotated (directly) to the root
        res, _, _ = self.results(ontology, [1, 2, 11, 12])
        assert "GO:0008150" not in res
        res, _, _ = self.results(ontology, [11, 12, 13])
        assert "GO:0008150" not in res
        direct = {**self.DIRECT, 12: {"GO:0008150"}}
        results, n, N = _enrich_aspect(ontology, direct, [11, 12], self.BACKGROUND, "none")
        root = next(r for r in results if r.go_id == "GO:0008150")
        assert (root.query_count, root.background_count) == (2, 2)

    def test_unannotated_genes_are_one_test(self, ontology):
        res, _, _ = self.results(ontology, [1, 2, 15, 16])
        un = res[UNANNOTATED_GO_ID]
        assert (un.query_count, un.background_count) == (2, 9)

    def test_bonferroni_counts_every_tested_term(self, ontology):
        res, _, _ = self.results(ontology, [1, 2, 3, 15, 16], correction="bonferroni")
        tests = len(res)  # A, B and the unannotated pseudo-term
        assert tests == 3
        b = res["GO:0000002"]
        assert b.corrected_p_value == pytest.approx(min(1.0, b.p_value * tests))

    def test_no_correction_leaves_corrected_empty(self, ontology):
        res, _, _ = self.results(ontology, [1, 2, 3])
        assert res["GO:0000002"].corrected_p_value is None

    def test_simulation_is_reproducible(self, ontology):
        first, _, _ = self.results(ontology, [1, 2, 3, 4], correction="simulation")
        second, _, _ = self.results(ontology, [1, 2, 3, 4], correction="simulation")
        assert first["GO:0000002"].corrected_p_value == second["GO:0000002"].corrected_p_value
        assert 0 < first["GO:0000002"].corrected_p_value <= 1

    def test_self_population_gives_p_value_one(self, ontology):
        results, _, _ = _enrich_aspect(ontology, self.DIRECT, self.BACKGROUND, self.BACKGROUND, "none")
        assert all(r.p_value == pytest.approx(1.0) for r in results)

    def test_query_outside_background_raises(self, ontology):
        with pytest.raises(ValueError):
            _enrich_aspect(ontology, self.DIRECT, [99], self.BACKGROUND, "none")


class TestUtilityFunctions:
    """Test utility functions."""

    def test_format_goid(self):
        """Test GOID formatting."""
        assert _format_goid(8150) == "GO:0008150"
        assert _format_goid(1) == "GO:0000001"
        assert _format_goid(1234567) == "GO:1234567"

    def test_chunk_list(self):
        """Test list chunking for Oracle IN clause limit."""
        # Test basic chunking
        lst = list(range(10))
        chunks = _chunk_list(lst, 3)
        assert len(chunks) == 4  # [0,1,2], [3,4,5], [6,7,8], [9]
        assert chunks[0] == [0, 1, 2]
        assert chunks[-1] == [9]

        # Test empty list
        assert _chunk_list([]) == []

        # Test list smaller than chunk size
        assert _chunk_list([1, 2], 5) == [[1, 2]]

    def test_chunk_list_default_size(self):
        """Test default chunk size of 900 (for Oracle's 1000 limit)."""
        lst = list(range(1000))
        chunks = _chunk_list(lst)
        assert len(chunks) == 2  # 900 + 100
        assert len(chunks[0]) == 900
        assert len(chunks[1]) == 100


class TestStatisticalValidation:
    """
    Validate statistical calculations against known values.

    These tests use specific values from the Perl GO::TermFinder test suite.
    """

    def test_factorial_log_calculation(self):
        """
        Validate log factorial calculation.

        From Perl tests: Computes factorials for values 0-10.
        """
        factorials = [
            math.factorial(i) for i in range(11)
        ]

        expected = [1, 1, 2, 6, 24, 120, 720, 5040, 40320, 362880, 3628800]
        assert factorials == expected

    def test_ncr_calculation(self):
        """
        Test n choose r (binomial coefficient) calculation.

        From Perl tests: logNCr(10, 6) equals log(210).
        """
        n, r = 10, 6
        ncr = math.comb(n, r)
        assert ncr == 210, f"10C6 should be 210, got {ncr}"

    def test_specific_pvalue_calculation(self):
        """
        Test specific p-value from Perl test suite.

        Parameters from Perl test: x=3, n=5, M=4, N=10
        """
        k = 3   # Observed successes
        n = 5   # Sample size
        K = 4   # Population successes
        N = 10  # Population size

        p_value = hypergeom.sf(k - 1, N, K, n)

        # From Perl test, expected with 8 decimal precision
        # P(X >= 3) = 66/252 = 0.26190476...
        expected = 0.26190476

        assert abs(p_value - expected) < 1e-6, \
            f"Expected ~{expected}, got {p_value}"


class TestResolveToA22Features:
    """
    Gene names shared by an Assembly 22 gene, its Assembly 21 orf19 feature
    and allele features must all resolve to the Assembly 22 gene.
    """

    A22 = SimpleNamespace(feature_no=136819, feature_name='C1_13700W_A', gene_name='ACT1')
    A21 = SimpleNamespace(feature_no=1571, feature_name='orf19.5007', gene_name='ACT1')
    ALLELE = SimpleNamespace(feature_no=64759, feature_name='orf19.12474', gene_name='ACT1')
    OTHER = SimpleNamespace(feature_no=906, feature_name='CR_07890W_A', gene_name='EFG1')

    @staticmethod
    def _db_returning(features):
        db = MagicMock()
        db.query.return_value.filter.return_value.all.return_value = features
        return db

    def test_allele_and_a21_matches_resolve_to_a22(self):
        """Whichever ACT1 feature won the name match, the result is the A22 gene."""
        found_map = {'ACT1': self.ALLELE, 'ORF19.5007': self.A21, 'C1_13700W_A': self.A22}
        db = self._db_returning([self.A22])
        a21_map = {self.A21.feature_no: self.A22.feature_no, self.ALLELE.feature_no: self.A22.feature_no}

        with patch('cgd.api.services.go_term_finder_service.get_a21_to_a22_map', return_value=a21_map):
            resolved = resolve_to_a22_features(db, found_map)

        assert {name: f.feature_no for name, f in resolved.items()} == {
            'ACT1': self.A22.feature_no,
            'ORF19.5007': self.A22.feature_no,
            'C1_13700W_A': self.A22.feature_no,
        }

    def test_current_features_unchanged(self):
        """Features with no Assembly 21 relationship are returned as-is."""
        found_map = {'EFG1': self.OTHER}
        db = MagicMock()

        with patch('cgd.api.services.go_term_finder_service.get_a21_to_a22_map', return_value={}):
            resolved = resolve_to_a22_features(db, found_map)

        assert resolved == found_map
        db.query.assert_not_called()

    def test_missing_a22_feature_keeps_original(self):
        """If the mapped A22 feature row is missing, keep the matched feature."""
        found_map = {'ACT1': self.A21}
        db = self._db_returning([])

        with patch('cgd.api.services.go_term_finder_service.get_a21_to_a22_map',
                   return_value={self.A21.feature_no: self.A22.feature_no}):
            resolved = resolve_to_a22_features(db, found_map)

        assert resolved['ACT1'] is self.A21
