"""
Gene Suggestion Review Service - curator review of gene-paper links found by text mining.

A review set is a directory under <cgd_data_dir>/gene_suggestions holding
suggestions.json, written by scripts/reports/gene_fulltext_test.py --review-dir:
papers with every CGD gene matched in their full text, its score, mention
counts by section and an example sentence.

Curators mark each paper-gene pair Y (real link), N (noise) or ? (not sure).
Marks and per-paper notes are saved to decisions.json beside the set and can
be exported as a spreadsheet. Nothing here writes to the curated tables; the
Lit Guide is still where links are added.
"""

import fcntl
import io
import json
import logging
import re
from datetime import datetime
from pathlib import Path
from typing import Optional

from openpyxl import Workbook
from openpyxl.styles import Font
from sqlalchemy.orm import Session

from cgd.core.settings import settings
from cgd.models.models import (
    Abstract,
    Feature,
    FeatRelationship,
    Organism,
    Reference,
    RefProperty,
    RefpropFeat,
)

logger = logging.getLogger(__name__)

SUGGESTIONS_FILE = "suggestions.json"
DECISIONS_FILE = "decisions.json"
DECISIONS = ("Y", "N", "?")
VIEWS = ("review", "suggested", "all")
SET_NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]*$")
SECTION_LABELS = {
    "TITLE": "Title", "ABSTRACT": "Abstract", "RESULTS": "Results", "FIG": "Figures",
    "TABLE": "Tables", "DISCUSS": "Discussion", "INTRO": "Intro", "METHODS": "Methods",
    "SUPPL": "Suppl", "OTHER": "Other",
}
# Lit Guide links held as refprop_feat rows under these property types
LINK_PROPERTY_TYPES = ("literature_topic", "curation_status")
A21_RELATIONSHIP = "Assembly 21 Primary Allele"

_suggestions_cache: dict[Path, tuple[float, dict]] = {}


class GeneSuggestionError(Exception):
    """Raised for a missing review set or an invalid request."""


def _review_root() -> Path:
    if settings.gene_suggestion_data_dir:
        return Path(settings.gene_suggestion_data_dir)
    return Path(settings.cgd_data_dir) / "gene_suggestions"


def _chunks(items: list, size: int = 500):
    for i in range(0, len(items), size):
        yield items[i:i + size]


def _now() -> str:
    return datetime.now().isoformat(timespec="seconds")


class GeneSuggestionService:
    """Serve review sets and record curator decisions."""

    def __init__(self, db: Session, root: Optional[Path] = None):
        self.db = db
        self.root = root or _review_root()

    # ------------------------------------------------------------ files

    def _set_dir(self, set_name: str) -> Path:
        if not SET_NAME_RE.match(set_name or ""):
            raise GeneSuggestionError(f"Invalid review set name: {set_name!r}")
        path = self.root / set_name
        if not (path / SUGGESTIONS_FILE).is_file():
            raise GeneSuggestionError(f"Review set not found: {set_name}")
        return path

    def _load_suggestions(self, set_dir: Path) -> dict:
        path = set_dir / SUGGESTIONS_FILE
        mtime = path.stat().st_mtime
        cached = _suggestions_cache.get(path)
        if cached and cached[0] == mtime:
            return cached[1]
        data = json.loads(path.read_text())
        _suggestions_cache[path] = (mtime, data)
        return data

    @staticmethod
    def _load_decisions(set_dir: Path) -> dict:
        path = set_dir / DECISIONS_FILE
        if not path.is_file():
            return {"genes": {}, "papers": {}}
        data = json.loads(path.read_text())
        data.setdefault("genes", {})
        data.setdefault("papers", {})
        return data

    def _update_decisions(self, set_dir: Path, change) -> dict:
        """Apply change(decisions) under an exclusive lock and save atomically."""
        with open(set_dir / "decisions.lock", "a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            try:
                decisions = self._load_decisions(set_dir)
                change(decisions)
                tmp = set_dir / (DECISIONS_FILE + ".tmp")
                tmp.write_text(json.dumps(decisions, indent=1, sort_keys=True))
                tmp.replace(set_dir / DECISIONS_FILE)
                return decisions
            finally:
                fcntl.flock(lock, fcntl.LOCK_UN)

    @staticmethod
    def _gene_key(pmid: int, feature_no: int) -> str:
        return f"{pmid}:{feature_no}"

    @staticmethod
    def _find_gene(data: dict, pmid: int, feature_no: int) -> Optional[dict]:
        for paper in data["papers"]:
            if paper["pmid"] == pmid:
                for gene in paper["genes"]:
                    if gene["feature_no"] == feature_no:
                        return gene
        return None

    # ------------------------------------------------------------ database

    def _linked_genes(self, pmids: list[int]) -> dict[int, dict[int, dict]]:
        """Genes each paper is linked to in the Lit Guide now: pmid -> {feature_no: info}.

        Review sets use the Assembly 22 feature for A21/A22 twins, so links made
        to an A21 feature are reported under its A22 parent as well.
        """
        linked: dict[int, dict[int, dict]] = {pmid: {} for pmid in pmids}
        rows = []
        for chunk in _chunks(pmids):
            rows += (
                self.db.query(
                    Reference.pubmed, Feature.feature_no, Feature.feature_name, Feature.gene_name,
                    Organism.organism_name,
                )
                .join(RefProperty, RefProperty.reference_no == Reference.reference_no)
                .join(RefpropFeat, RefpropFeat.ref_property_no == RefProperty.ref_property_no)
                .join(Feature, Feature.feature_no == RefpropFeat.feature_no)
                .join(Organism, Organism.organism_no == Feature.organism_no)
                .filter(Reference.pubmed.in_(chunk))
                .filter(RefProperty.property_type.in_(LINK_PROPERTY_TYPES))
                .distinct()
                .all()
            )
        feature_nos = list({r.feature_no for r in rows})
        a22_parent = {}
        for chunk in _chunks(feature_nos):
            for child, parent in (
                self.db.query(FeatRelationship.child_feature_no, FeatRelationship.parent_feature_no)
                .filter(FeatRelationship.child_feature_no.in_(chunk))
                .filter(FeatRelationship.relationship_type == A21_RELATIONSHIP)
                .filter(FeatRelationship.rank == 3)
                .all()
            ):
                a22_parent[child] = parent
        for r in rows:
            info = {"feature_no": r.feature_no, "feature_name": r.feature_name,
                    "gene_name": r.gene_name, "organism_name": r.organism_name}
            linked[int(r.pubmed)][r.feature_no] = info
            if r.feature_no in a22_parent:
                linked[int(r.pubmed)].setdefault(a22_parent[r.feature_no], info)
        return linked

    def _references(self, pmids: list[int]) -> dict[int, dict]:
        refs = {}
        for chunk in _chunks(pmids):
            for ref, abstract in (
                self.db.query(Reference, Abstract.abstract)
                .outerjoin(Abstract, Abstract.reference_no == Reference.reference_no)
                .filter(Reference.pubmed.in_(chunk))
                .all()
            ):
                refs[int(ref.pubmed)] = {
                    "reference_no": ref.reference_no, "citation": ref.citation, "title": ref.title,
                    "year": ref.year, "abstract": abstract,
                }
        return refs

    @staticmethod
    def _same_name_linked(gene: dict, paper_linked: dict[int, dict]) -> list[dict]:
        """Linked genes of the same species that this gene's name also matched (CYP51: ERG11 linked, CYP5
        suggested). The same name in another species (MET2 albicans vs glabrata) is a species question
        for the curator, so it does not count."""
        return [paper_linked[f] for f in gene.get("alternatives", []) if f in paper_linked
                and gene["species"] in (paper_linked[f]["organism_name"] or "").lower()]

    # ------------------------------------------------------------ API

    def list_sets(self) -> list[dict]:
        sets = []
        if not self.root.is_dir():
            return sets
        for set_dir in sorted(self.root.iterdir()):
            if not (set_dir / SUGGESTIONS_FILE).is_file() or not SET_NAME_RE.match(set_dir.name):
                continue
            try:
                data = self._load_suggestions(set_dir)
                decisions = self._load_decisions(set_dir)
            except (OSError, ValueError) as exc:
                logger.warning("Skipping review set %s: %s", set_dir, exc)
                continue
            sets.append({
                "name": set_dir.name,
                "description": data.get("description", ""),
                "created": data.get("created"),
                "threshold": data.get("threshold"),
                "papers": len(data["papers"]),
                "decided": len(decisions["genes"]),
            })
        return sets

    def get_papers(
        self,
        set_name: str,
        view: str = "review",
        min_score: Optional[float] = None,
        decision: str = "any",
        species: Optional[str] = None,
        search: Optional[str] = None,
        offset: int = 0,
        limit: int = 20,
    ) -> dict:
        """Papers with the genes that pass the filters, newest first.

        view: 'review' = score >= cut-off and not yet linked in the Lit Guide, and no other
              gene its name matched is linked either (the curator settled what the name means);
              'suggested' = score >= cut-off; 'all' = every match.
        decision: 'any', 'undecided', 'Y', 'N' or '?'.
        """
        if view not in VIEWS:
            raise GeneSuggestionError(f"view must be one of {', '.join(VIEWS)}")
        if decision not in ("any", "undecided") + DECISIONS:
            raise GeneSuggestionError("decision must be any, undecided, Y, N or ?")
        set_dir = self._set_dir(set_name)
        data = self._load_suggestions(set_dir)
        decisions = self._load_decisions(set_dir)
        threshold = data.get("threshold") or 0
        cutoff = min_score if min_score is not None else (threshold if view != "all" else 0)
        needle = (search or "").strip().lower()

        papers = data["papers"]
        if species:
            papers = [p for p in papers if species in p["species"]]
        linked = self._linked_genes([p["pmid"] for p in papers])

        counts = {"Y": 0, "N": 0, "?": 0, "undecided": 0}
        selected = []
        for paper in papers:
            paper_linked = linked.get(paper["pmid"], {})
            title_hit = needle and needle in (paper["title"] or "").lower()
            genes = []
            for gene in paper["genes"]:
                if gene["score"] < cutoff:
                    continue
                same_name_linked = self._same_name_linked(gene, paper_linked)
                if view == "review" and (gene["feature_no"] in paper_linked or same_name_linked):
                    continue
                if needle and not title_hit and not (
                    needle in gene["gene_name"].lower() or needle in gene["feature_name"].lower()
                    or str(paper["pmid"]) == needle
                ):
                    continue
                mark = decisions["genes"].get(self._gene_key(paper["pmid"], gene["feature_no"]))
                current = mark["decision"] if mark else "undecided"
                counts[current] += 1
                if decision != "any" and current != decision:
                    continue
                genes.append({
                    **gene,
                    "linked": gene["feature_no"] in paper_linked,
                    "same_name_linked": [g["gene_name"] or g["feature_name"] for g in same_name_linked],
                    "decision": mark["decision"] if mark else None,
                    "decided_by": mark["curator"] if mark else None,
                    "decided_on": mark["date"] if mark else None,
                })
            if genes:
                selected.append((paper, genes))

        selected.sort(key=lambda pg: (-(pg[0]["year"] or 0), -pg[0]["pmid"]))
        page = selected[offset:offset + limit]
        refs = self._references([p["pmid"] for p, _ in page])
        out = []
        for paper, genes in page:
            ref = refs.get(paper["pmid"], {})
            note = decisions["papers"].get(str(paper["pmid"]))
            out.append({
                "pmid": paper["pmid"], "pmcid": paper["pmcid"],
                "year": ref.get("year") or paper["year"],
                "title": ref.get("title") or paper["title"],
                "citation": ref.get("citation"), "abstract": ref.get("abstract"),
                "reference_no": ref.get("reference_no"),
                "species": paper["species"], "species_source": paper["species_source"],
                "species_counts": paper["species_counts"], "reviews_topic": paper["reviews_topic"],
                "note": note["note"] if note else "",
                "linked_genes": sorted(linked.get(paper["pmid"], {}).values(),
                                       key=lambda g: (g["gene_name"] or g["feature_name"]).upper()),
                "total_genes": len(paper["genes"]),
                "genes": genes,
            })
        return {
            "set": {"name": set_name, "description": data.get("description", ""),
                    "created": data.get("created"), "threshold": threshold},
            "cutoff": cutoff,
            "total_papers": len(selected),
            "total_genes": sum(len(g) for _, g in selected),
            "counts": counts,
            "offset": offset,
            "limit": limit,
            "papers": out,
        }

    def set_decision(self, set_name: str, pmid: int, feature_no: int, decision: Optional[str],
                     curator: str) -> dict:
        """Mark a paper-gene pair Y, N or ?; an empty decision clears the mark."""
        if decision and decision not in DECISIONS:
            raise GeneSuggestionError("decision must be Y, N, ? or empty")
        set_dir = self._set_dir(set_name)
        if not self._find_gene(self._load_suggestions(set_dir), pmid, feature_no):
            raise GeneSuggestionError(f"Gene {feature_no} is not suggested for PMID {pmid}")
        key = self._gene_key(pmid, feature_no)
        mark = {"decision": decision, "curator": curator, "date": _now()} if decision else None

        def change(decisions):
            if mark:
                decisions["genes"][key] = mark
            else:
                decisions["genes"].pop(key, None)

        self._update_decisions(set_dir, change)
        return {"pmid": pmid, "feature_no": feature_no, "decision": decision,
                "decided_by": curator if mark else None, "decided_on": mark["date"] if mark else None}

    def set_decisions(self, set_name: str, marks: list[dict], curator: str) -> int:
        """Save several marks at once (e.g. 'mark the rest N'). Returns how many were saved."""
        set_dir = self._set_dir(set_name)
        data = self._load_suggestions(set_dir)
        now = _now()
        updates = {}
        for m in marks:
            if m.get("decision") and m["decision"] not in DECISIONS:
                raise GeneSuggestionError("decision must be Y, N, ? or empty")
            if not self._find_gene(data, m["pmid"], m["feature_no"]):
                raise GeneSuggestionError(f"Gene {m['feature_no']} is not suggested for PMID {m['pmid']}")
            updates[self._gene_key(m["pmid"], m["feature_no"])] = (
                {"decision": m["decision"], "curator": curator, "date": now} if m.get("decision") else None)

        def change(decisions):
            for key, mark in updates.items():
                if mark:
                    decisions["genes"][key] = mark
                else:
                    decisions["genes"].pop(key, None)

        self._update_decisions(set_dir, change)
        return len(updates)

    def set_paper_note(self, set_name: str, pmid: int, note: str, curator: str) -> dict:
        set_dir = self._set_dir(set_name)
        if not any(p["pmid"] == pmid for p in self._load_suggestions(set_dir)["papers"]):
            raise GeneSuggestionError(f"PMID {pmid} is not in review set {set_name}")
        note = (note or "").strip()

        def change(decisions):
            if note:
                decisions["papers"][str(pmid)] = {"note": note, "curator": curator, "date": _now()}
            else:
                decisions["papers"].pop(str(pmid), None)

        self._update_decisions(set_dir, change)
        return {"pmid": pmid, "note": note}

    def export_workbook(self, set_name: str) -> bytes:
        """The whole set with curator marks, as an xlsx workbook."""
        set_dir = self._set_dir(set_name)
        data = self._load_suggestions(set_dir)
        decisions = self._load_decisions(set_dir)
        threshold = data.get("threshold") or 0
        pmids = [p["pmid"] for p in data["papers"]]
        linked = self._linked_genes(pmids)
        refs = self._references(pmids)

        wb = Workbook()
        bold = Font(bold=True)
        ws = wb.active
        ws.title = "Suggestions"
        sections = list(SECTION_LABELS)
        ws.append(["PMID", "PMCID", "Year", "Title", "Paper species", "Species from", "Gene",
                   "Systematic name", "Gene species", "Score", f"Suggested (score >= {threshold})",
                   "Linked in Lit Guide", "Same name as linked gene", "Decision", "Decided by", "Decided on",
                   "Paper note"]
                  + [SECTION_LABELS[s] for s in sections]
                  + ["Matched as", "Match type", "Ambiguous", "Example section", "Example text"])
        for paper in data["papers"]:
            note = decisions["papers"].get(str(paper["pmid"]), {}).get("note", "")
            title = refs.get(paper["pmid"], {}).get("title") or paper["title"]
            for gene in paper["genes"]:
                mark = decisions["genes"].get(self._gene_key(paper["pmid"], gene["feature_no"]), {})
                ws.append([paper["pmid"], paper["pmcid"], paper["year"], title, ", ".join(paper["species"]),
                           paper["species_source"], gene["gene_name"], gene["feature_name"], gene["species"],
                           gene["score"], "Y" if gene["score"] >= threshold else "",
                           "Y" if gene["feature_no"] in linked.get(paper["pmid"], {}) else "",
                           ", ".join(g["gene_name"] or g["feature_name"] for g in self._same_name_linked(
                               gene, linked.get(paper["pmid"], {}))),
                           mark.get("decision", ""), mark.get("curator", ""), mark.get("date", ""), note]
                          + [gene["counts"].get(s, 0) for s in sections]
                          + [", ".join(gene["forms"]), ", ".join(gene["match_types"]),
                             "Y" if gene["ambiguous"] else "", gene["example_section"], gene["example_text"]])
        ws.freeze_panes = "A2"
        ws.auto_filter.ref = ws.dimensions
        for cell in ws[1]:
            cell.font = bold

        ws = wb.create_sheet("Papers")
        ws.append(["PMID", "PMCID", "Year", "Title", "Paper species", "Species from", "Genes matched",
                   f"Suggested (score >= {threshold})", "Marked Y", "Marked N", "Marked ?", "Paper note"])
        for paper in data["papers"]:
            marks = [decisions["genes"].get(self._gene_key(paper["pmid"], g["feature_no"]), {}).get("decision")
                     for g in paper["genes"]]
            ws.append([paper["pmid"], paper["pmcid"], paper["year"],
                       refs.get(paper["pmid"], {}).get("title") or paper["title"],
                       ", ".join(paper["species"]), paper["species_source"], len(paper["genes"]),
                       sum(1 for g in paper["genes"] if g["score"] >= threshold),
                       marks.count("Y"), marks.count("N"), marks.count("?"),
                       decisions["papers"].get(str(paper["pmid"]), {}).get("note", "")])
        ws.freeze_panes = "A2"
        for cell in ws[1]:
            cell.font = bold

        buf = io.BytesIO()
        wb.save(buf)
        return buf.getvalue()
