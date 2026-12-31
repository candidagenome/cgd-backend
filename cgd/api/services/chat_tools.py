"""
Read-only CGD lookups for the chat assistant.

Each tool calls the same service function as the matching public API endpoint
and condenses its response to the few fields a language model needs, with
CGD page links it can cite. Responses are per organism, like the locus pages;
an optional organism argument ("auris", "C. glabrata") keeps one species.
"""
from __future__ import annotations

import html
import json
import logging
import math
import os
import re
import time
from collections import Counter, OrderedDict, defaultdict
from typing import Any, Callable, Optional
from urllib.parse import quote

from sqlalchemy import and_, func, or_, select
from sqlalchemy.orm import Session, aliased

from cgd.api.services import (
    genome_version_service, go_service, locus_service, pangenome_service, regulation_service, search_service,
)
from cgd.core.settings import settings
from cgd.models.models import (Alias, Dbxref, DbxrefFeat, ExptExptprop, ExptProperty, FeatLocation, Feature, Go,
                               GoAnnotation, GoPath, GoQualifier, GoRef, Organism, PhenoAnnotation, Phenotype,
                               RefProperty, Reference, RefpropFeat)

logger = logging.getLogger(__name__)

MAX_RESULT_CHARS = 4000
TOOL_CACHE_SECONDS = 3600
# Gene lists also go to the page as tables (the model only sees a trimmed list): shorter lists stay in the
# answer text, longer ones are cut (the Workbench link still opens the whole list where it can)
MIN_TABLE_ROWS = 5
MAX_TABLE_ROWS = 500
# Most genes a description search ranks (the page's table shows the first MAX_TABLE_ROWS)
FIND_GENES_MAX = 3000
# Endings dropped from description-search keywords, longest first
WORD_ENDINGS = ("ances", "ences", "ance", "ence", "ants", "ents", "ions", "ing", "ant", "ent", "ion", "ed", "es",
                "s")
# Longest list sent to the Gene List Workbench in its URL (?genes=...)
MAX_WORKBENCH_URL_GENES = 300
# When the page shows a list as a table, the model gets only its first genes (so it summarizes instead of
# retyping the list, which the user already sees) and this note
TABLE_MODEL_ROWS = 8
# Words of a question that are not about the genes ("required for", "which genes"): left out of description searches
QUESTION_WORDS = {"list", "all", "during", "also", "both", "those", "these", "show", "give",
                  "the", "and", "for", "with", "that", "are", "which", "what", "genes", "gene", "required", "needed",
                  "involved", "candida", "albicans", "auris", "glabrata", "role", "roles", "play", "plays", "have",
                  "has", "from", "into"}
# Longest gene description in a gene list the model gets (whole clauses only)
MODEL_DESCRIPTION_CHARS = 300
# A GO list answer's example bullets: how many, and the length of their descriptions (whole clauses)
EXAMPLE_GENES = 3
EXAMPLE_DESCRIPTION_CHARS = 160
# A regulation answer's example bullets: how many, and the line before them
REGULATION_EXAMPLES = 5
REGULATION_EXAMPLES_INTRO = "Examples (documented regulators with the most papers):"
# Evidence codes from mutant phenotypes or genetic interactions: the gene was shown to matter for the process
MUTANT_EVIDENCE = {"IMP", "IGI"}
# Words of GO term names too general to show a description is about the term
GENERIC_TERM_WORDS = {"growth", "formation", "process", "response", "cellular", "regulation", "positive",
                      "negative", "activity", "involved", "organism", "establishment", "maintenance", "single",
                      "species", "protein", "complex", "metabolic", "biosynthetic", "catabolic", "development",
                      "binding", "structural", "molecular", "function", "component", "other", "multi"}
# Papers cited for a gene's description that the model gets (newest first)
DESCRIPTION_REFERENCES = 4
REF_NUMBER_RE = re.compile(r'href="#ref(\d+)"')
# A gene's main GO processes: its best-supported biological process terms, leaving out any term that is an
# ancestor of another of its terms ("cell adhesion" when "cell-cell adhesion" is there)
MAIN_GO_PROCESSES = 3
MAIN_GO_LABEL = "**Main GO processes:**"
TABLE_NOTE = ("The user already sees the full gene list as a table below your answer, so the genes here are only "
              "the first few. Do not list or tabulate the genes: summarize in a few sentences, give the total, and "
              "name at most five notable genes.")


class TTLCache:
    """Small in-process cache with expiry and a size cap (each gunicorn worker has its own)."""

    def __init__(self, max_items: int = 500):
        self.max_items = max_items
        self._items: OrderedDict = OrderedDict()

    def get(self, key):
        item = self._items.get(key)
        if item is None:
            return None
        expires, value = item
        if expires < time.time():
            del self._items[key]
            return None
        self._items.move_to_end(key)
        return value

    def set(self, key, value, ttl: float) -> None:
        if ttl <= 0:
            return
        self._items[key] = (time.time() + ttl, value)
        self._items.move_to_end(key)
        while len(self._items) > self.max_items:
            self._items.popitem(last=False)


tool_cache = TTLCache()
# Strain-level organism rows that carry the genes (organism table), by species word
SPECIES_ORGANISM_NO = {"albicans": 3, "glabrata": 5, "parapsilosis": 7, "dubliniensis": 9, "auris": 11,
                       "tropicalis": 12}


def _pick_organisms(results: dict, organism: Optional[str]) -> dict:
    """Keep the organisms whose name contains every word of ``organism`` ("C. auris" -> "Candida auris B8441")."""
    if not organism:
        return results
    words = [w.strip(".").lower() for w in organism.replace("_", " ").split()]
    words = [w for w in words if w and w not in ("c", "candida")]
    return {name: data for name, data in results.items() if all(w in name.lower() for w in words)}


HTML_TAG_RE = re.compile(r"<[^>]+>")


def _plain(text: Optional[str]) -> str:
    """A CGD description as plain text: its inline HTML (<i>ERG11</i>) and entities removed."""
    return html.unescape(HTML_TAG_RE.sub("", text or ""))


def _brief(text: Optional[str], limit: int = MODEL_DESCRIPTION_CHARS) -> str:
    """
    A description for the model, cut only between clauses: a clause cut mid-way ("...; required for") invites the
    model to finish it with a claim CGD does not make.
    """
    text = _plain(text)
    if len(text) <= limit:
        return text
    cut = text.rfind("; ", 0, limit)
    return text[:cut] if cut > 0 else text[:limit].rsplit(" ", 1)[0]


def _fit_genes(result: dict, keep: int = 5) -> dict:
    """
    Drop genes from the end of a result's model list until it fits MAX_RESULT_CHARS with the table note
    (keeping ``keep``), so the cut never falls inside a description.
    """
    budget = MAX_RESULT_CHARS - len(json.dumps({"note": TABLE_NOTE}))
    while len(result["genes"]) > keep and len(json.dumps(result, default=str)) > budget:
        result["genes"].pop()
    return result


def _as_dict(response) -> dict:
    return response.model_dump() if hasattr(response, "model_dump") else response


def _per_gene(db: Session, fetch, gene: str, organism: Optional[str]) -> tuple[dict, str]:
    """
    A per-gene lookup's results for the organisms asked about, and the name they were found under: a name the
    detail lookups do not know (an alias such as FKS1 for GSC1) is resolved through the gene summary, which does.
    """
    results = _pick_organisms(_as_dict(fetch(db, gene))["results"], organism)
    if results:
        return results, gene
    try:
        found = _pick_organisms(_as_dict(locus_service.get_locus_by_organism(db, gene))["results"], organism)
    except Exception:  # an unknown name: no results either way
        return {}, gene
    org = next((o for o in found if o.startswith("Candida albicans")), next(iter(found), None))
    name = (found.get(org) or {}).get("feature_name") if org else None
    if not name or name.upper() == gene.upper():
        return {}, gene
    return _pick_organisms(_as_dict(fetch(db, name))["results"], organism), name


def _not_found(gene: str, organism: Optional[str]) -> dict:
    where = f" in {organism}" if organism else ""
    return {"found": False, "message": f"No CGD locus named {gene}{where}."}


def _locus_link(data: dict, fallback: str) -> str:
    return f"/locus/{data.get('feature_name') or fallback}"


def _gene_details(db: Session, organism_no: Optional[int], feature_names: list[str]) -> dict[str, tuple]:
    """Systematic name -> (feature_name, gene_name, description) for one organism's genes."""
    names = sorted({f.upper() for f in feature_names if f})
    if not organism_no or not names:
        return {}
    found = {}
    for i in range(0, len(names), 900):  # Oracle allows at most 1000 items in an IN list
        rows = (db.query(Feature.feature_no, Feature.feature_name, Feature.gene_name, Feature.headline)
                .filter(Feature.organism_no == organism_no,
                        func.upper(Feature.feature_name).in_(names[i:i + 900])).all())
        found.update({r.feature_name.upper(): (r.feature_name, r.gene_name, r.headline) for r in rows})
    return found


def _gene_table(db: Session, title: str, organism: Optional[str], genes: list[dict],
                columns: Optional[list[tuple[str, str]]] = None, workbench: Optional[str] = None) -> Optional[dict]:
    """
    A gene list for the page to show as a table: gene (linked to its locus page), systematic name and
    description, plus the list's own ``columns`` as (field, header). Each gene is a dict with
    ``feature_name`` (None for a gene not in CGD), optionally ``gene`` and ``description``, and the extra fields.
    Short lists are still returned (their links let the answer's gene names become links); the page shows
    only lists of MIN_TABLE_ROWS or more as tables.
    """
    if not genes:
        return None
    organism_no = _organism_no(organism)
    shown = genes[:MAX_TABLE_ROWS]
    details = _gene_details(db, organism_no, [g["feature_name"] for g in shown
                                              if g.get("feature_name") and not g.get("description")])
    rows = []
    for g in shown:
        fn = g.get("feature_name")
        feature_name, gene_name, headline = details.get((fn or "").upper(), (fn, g.get("gene"), None))
        row = {"gene": gene_name or feature_name or g.get("gene"), "systematic_name": feature_name,
               "description": _plain(g.get("description") or headline),
               "link": f"/locus/{feature_name}" if feature_name else None}
        row.update({field: g.get(field) for field, _ in columns or []})
        row.update({k: v for k, v in g.items() if k.endswith("_links")})  # e.g. pmid_links for the page
        rows.append(row)
    in_cgd = [r["systematic_name"] for r in rows if r["systematic_name"]]
    if workbench is None and organism_no and in_cgd and len(genes) <= MAX_WORKBENCH_URL_GENES:
        workbench = f"/gene-list-workbench?genes={quote(','.join(in_cgd), safe=',')}&organism={organism_no}"
    headers = [("gene", "Gene"), ("systematic_name", "Systematic name"), ("description", "Description")]
    return {
        "title": title,
        "organism": organism,
        "total": len(genes),
        "columns": [{"field": field, "header": header} for field, header in headers + list(columns or [])],
        "rows": rows,
        "workbench": workbench if organism_no else None,
    }


def _with_tables(result: dict, tables: list[Optional[dict]]) -> dict:
    """Attach the page tables to a lookup result (run_tool takes them off before the model sees it)."""
    tables = [t for t in tables if t]
    if any(t["total"] >= MIN_TABLE_ROWS for t in tables):
        result = {"note": TABLE_NOTE, **result}  # first, so trimming a long result keeps it
    if tables:
        result["_tables"] = tables
    return result


def _for_model(items: list, full_limit: int) -> list:
    """The part of a gene list the model sees: a few genes when the page shows the whole list as a table."""
    return items[:TABLE_MODEL_ROWS if len(items) >= MIN_TABLE_ROWS else full_limit]


def _role(up: bool, down: bool, words: tuple[str, str] = ("activator", "repressor")) -> str:
    return " and ".join(w for w, on in zip(words, (up, down)) if on)


def _evidence(binding: bool, expression: bool) -> str:
    return ", ".join(e for e, on in (("DNA binding", binding), ("expression", expression)) if on)


def search_cgd(db: Session, query: str, organism: Optional[str] = None, limit: int = 8) -> dict:
    """Search genes, GO terms, phenotypes and references; ``organism`` keeps genes of one species."""
    response = _as_dict(search_service.quick_search(db, query, limit=50 if organism else limit))
    out: dict[str, Any] = {"query": query, "total_results": response.get("total_results")}
    for category, hits in (response.get("results_by_category") or {}).items():
        if organism and any(h.get("organism") for h in hits):
            hits = [h for h in hits if _pick_organisms({h.get("organism") or "": 1}, organism)]
        rows = []
        for h in hits[:limit]:
            fields = {"name": h.get("name"), "organism": h.get("organism"),
                      "description": _plain(h.get("description"))[:200], "link": h.get("link")}
            rows.append({k: v for k, v in fields.items() if v})
        out[category] = rows
    return out


def _organism_no(organism: Optional[str]) -> Optional[int]:
    text = (organism or "albicans").lower()
    return next((no for word, no in SPECIES_ORGANISM_NO.items() if word in text), None)


def _stem(word: str) -> str:
    """Drop a common English ending so a keyword matches its other forms: resistance -> resist (resistant)."""
    for suffix in WORD_ENDINGS:
        if word.endswith(suffix) and len(word) - len(suffix) >= 4:
            return word[:-len(suffix)]
    return word


def asked_keywords(keywords: str, question: str) -> str:
    """
    The description-search words that the question itself uses (in any word form), so the same question always
    searches the same words; all of them when the question uses none (e.g. a follow-up like "and in C. glabrata?").
    """
    asked = question.lower()
    words = re.findall(r"[A-Za-z0-9][A-Za-z0-9-]*", keywords)
    kept = [w for w in words if _stem(w.lower()) in asked]
    return " ".join(kept) if kept else keywords


def _matching_clauses(text: Optional[str], stems: list[str], limit: int) -> str:
    """
    A description cut for an example bullet: its first clause, then the clauses holding a search word, so the bullet
    shows why the gene matched (MDR1: "... efflux pump; ... confers fluconazole resistance", not its substrate).
    """
    clauses = _plain(text).split("; ")
    picked = clauses[:1] + [c for c in clauses[1:] if any(w in c.lower() for w in stems)]
    if len(picked) == 1:  # no later clause has a search word
        return _brief(text, limit)
    while len(picked) > 1 and len("; ".join(picked)) > limit:
        picked.pop()
    return _brief("; ".join(picked), limit)


def _paper_counts(db: Session, feature_nos: list[int]) -> dict[int, int]:
    """Feature number -> how many papers CGD's literature guide links to the gene."""
    counts = {}
    for i in range(0, len(feature_nos), 900):  # Oracle allows at most 1000 items in an IN list
        rows = (db.query(RefpropFeat.feature_no, func.count(func.distinct(RefProperty.reference_no)))
                .join(RefProperty, RefProperty.ref_property_no == RefpropFeat.ref_property_no)
                .filter(RefpropFeat.feature_no.in_(feature_nos[i:i + 900]))
                .group_by(RefpropFeat.feature_no).all())
        counts.update(dict(rows))
    return counts


def _term_evidence(db: Session, goid: str, feature_nos: list[int]) -> dict[int, dict]:
    """
    Feature number -> the support for its annotations to a GO term or the term's descendants: evidence codes,
    qualifiers ("contributes to") and papers (reference_no -> PubMed ID). References qualified NOT are left out,
    as on the GO term page.
    """
    go_no = db.query(Go.go_no).filter(Go.goid == int(goid.split(":")[-1])).scalar()
    if go_no is None:
        return {}
    terms = (GoAnnotation.go_no == go_no) | GoAnnotation.go_no.in_(
        select(GoPath.child_go_no).where(GoPath.ancestor_go_no == go_no))
    by_ref: dict[int, dict] = {}
    for i in range(0, len(feature_nos), 900):  # Oracle allows at most 1000 items in an IN list
        rows = (db.query(GoAnnotation.feature_no, GoAnnotation.go_evidence, GoRef.go_ref_no, GoRef.reference_no,
                         Reference.pubmed, Reference.dbxref_id, GoQualifier.qualifier)
                .join(GoRef, GoRef.go_annotation_no == GoAnnotation.go_annotation_no)
                .join(Reference, Reference.reference_no == GoRef.reference_no)
                .outerjoin(GoQualifier, GoQualifier.go_ref_no == GoRef.go_ref_no)
                .filter(terms, GoAnnotation.feature_no.in_(feature_nos[i:i + 900])).all())
        for r in rows:
            ref = by_ref.setdefault(r.go_ref_no, {"feature_no": r.feature_no, "evidence": r.go_evidence,
                                                  "reference_no": r.reference_no, "pubmed": r.pubmed,
                                                  "dbxref_id": r.dbxref_id,
                                                  "qualifiers": set()})
            if r.qualifier:
                ref["qualifiers"].add(r.qualifier)
    support: dict[int, dict] = {}
    for ref in by_ref.values():
        if any(q.upper() == "NOT" for q in ref["qualifiers"]):
            continue
        entry = support.setdefault(ref["feature_no"], {"evidence": set(), "qualifiers": set(), "papers": {},
                                                       "pages": {}})
        entry["evidence"].add(ref["evidence"])
        entry["qualifiers"].update(ref["qualifiers"])
        entry["papers"][ref["reference_no"]] = ref["pubmed"]
        entry["pages"][ref["reference_no"]] = ref["dbxref_id"]
    return support


def _pmid_links(support: dict) -> list[dict]:
    """A gene's papers for a GO term as links to their CGD reference pages, by PubMed ID."""
    pages = support.get("pages", {})
    return sorted(({"label": f"PMID {pmid}", "link": f"/reference/{pages[no]}"}
                   for no, pmid in support.get("papers", {}).items() if pmid and pages.get(no)),
                  key=lambda x: int(x["label"].split()[1]))


def _pmids(papers: dict) -> str:
    """A gene's papers for a GO term as text: "PMID 1, PMID 2" (papers without a PubMed ID counted)."""
    ids = sorted({p for p in papers.values() if p})
    others = sum(1 for p in papers.values() if not p)
    text = ", ".join(f"PMID {p}" for p in ids)
    if others:
        text += f"{', ' if text else ''}{others} other{'s' if others > 1 else ''}"
    return text


def _have(n: int) -> str:
    return "has" if n == 1 else "have"


def _term_words(term: str) -> list[str]:
    """The distinctive words of a GO term name ("hyphal growth" -> hyphal), for finding genes whose description
    mentions it."""
    words = re.findall(r"[a-z0-9]+", term.lower())
    return list(dict.fromkeys(w for w in words if len(w) >= 5 and w not in GENERIC_TERM_WORDS))


# Descriptions that call a gene a transcription factor or name a transcription factor family (as SQL LIKE patterns,
# lowercase, and as a regular expression)
TF_LIKE_PATTERNS = ("%transcription factor%", "%transcriptional activator%", "%transcriptional repressor%",
                    "%transcriptional regulator%", "%transcription activator%", "%transcription repressor%",
                    "%transcription regulator%", "%bzip%", "%bhlh%", "%zinc finger%", "%zinc cluster%",
                    "%zn(ii)2cys6%", "%zn(2)-cys(6)%", "%zn[2]-cys[6]%", "%zn2cys6%")
TF_DESCRIPTION_RE = re.compile(r"transcription(?:al)? (?:factor|activator|repressor|regulator)|\bbZIP\b|\bbHLH\b|"
                               r"zinc (?:finger|cluster)|Zn\(II\)2Cys6|Zn\(2\)-Cys\(6\)|Zn\[2\]-Cys\[6\]|Zn2Cys6",
                               re.IGNORECASE)
TF_WHICH = "genes whose CGD description calls them transcription factors or names a transcription factor family"


SHORT_WORD = 3  # keywords this short ("als", "sap") match whole words only, not inside "antifungals"


def _headline_mentions(word: str):
    """SQL condition: a gene description contains the keyword (a short one as a whole word)."""
    if len(word) > SHORT_WORD:
        return func.lower(Feature.headline).like(f"%{word}%")
    return func.regexp_like(func.lower(Feature.headline), f"(^|[^a-z0-9]){re.escape(word)}([^a-z0-9]|$)")


def _mentions(word: str, text: Optional[str]) -> bool:
    """The same test in Python."""
    text = (text or "").lower()
    if len(word) > SHORT_WORD:
        return word in text
    return bool(re.search(rf"(?<![a-z0-9]){re.escape(word)}(?![a-z0-9])", text))


def find_genes(db: Session, keywords: str, organism: Optional[str] = None, limit: int = 15,
               transcription_factors: bool = False) -> dict:
    """
    Genes of one species whose description contains the keywords (default C. albicans): those matching more
    keywords first, then the most-studied (most papers in CGD's literature guide). With transcription_factors (set
    by the server for "which transcription factors ..." questions), only the transcription factors among them.
    """
    organism_no = _organism_no(organism)
    if organism_no is None:
        return {"error": f"Unknown organism {organism}; use albicans, auris, glabrata, parapsilosis, "
                         f"dubliniensis or tropicalis."}
    words = [w for w in re.findall(r"[a-z0-9][a-z0-9-]*", keywords.lower())
             if len(w) > 2 and w not in QUESTION_WORDS][:5]
    if not words:
        return {"error": "Give at least one keyword of three or more letters."}
    # Words naming a GO term ("hyphal growth"): its curated gene list answers better than a text search
    goid = (db.query(Go.goid).filter(func.lower(Go.go_term) == " ".join(words))
            .order_by(Go.go_aspect.desc()).limit(1).scalar())  # P(rocess) before F(unction) and C(omponent)
    if goid:
        result = genes_with_go_term(db, f"GO:{goid:07d}", organism)
        if not result.get("error") and result.get("gene_count"):  # none annotated in this species: search text
            result["search"] = (f"The keywords name the GO term {result.get('term')}, so these are the genes "
                                "curators annotated to it, not a text search of descriptions.")
            return result
    stems = list(dict.fromkeys(_stem(w) for w in words))
    matching = (db.query(Feature.feature_no, Feature.feature_name, Feature.gene_name, Feature.headline)
                .filter(Feature.organism_no == organism_no, Feature.feature_type == "ORF",
                        ~func.upper(Feature.feature_name).like("ORF19.%"),
                        ~func.upper(Feature.feature_name).like("ORF21.%"),
                        or_(*[_headline_mentions(w) for w in stems])))
    if transcription_factors:
        all_matches = matching.count()
        matching = matching.filter(or_(*[func.lower(Feature.headline).like(p) for p in TF_LIKE_PATTERNS]))
    rows = matching.limit(FIND_GENES_MAX).all()
    total = matching.count() if len(rows) == FIND_GENES_MAX else len(rows)
    papers = _paper_counts(db, [r.feature_no for r in rows])
    ranked = sorted(rows, key=lambda r: (-sum(_mentions(w, r.headline) for w in stems),
                                         -papers.get(r.feature_no, 0), r.gene_name is None, r.gene_name or "",
                                         r.feature_name))
    organism_name = db.query(Organism.organism_name).filter(Organism.organism_no == organism_no).scalar()
    species = " ".join((organism_name or "").split()[:2])
    title = f"{'Transcription factors' if transcription_factors else 'Genes'} whose description mentions " \
            f"{' or '.join(words)}"
    if total > len(rows):
        title += f" (the first {FIND_GENES_MAX:,} of {total:,} matches)"
    table = _gene_table(db, title, organism_name,
                        [{"feature_name": r.feature_name, "gene": r.gene_name, "description": r.headline or ""}
                         for r in ranked])
    opening = f"*{species}* has {total:,} genes whose CGD descriptions mention {' or '.join(words)}"
    if transcription_factors:
        opening = (f"*{species}* has {total:,} transcription factor{'' if total == 1 else 's'} among the "
                   f"{all_matches:,} genes whose CGD descriptions mention {' or '.join(words)}: {TF_WHICH}.")
    elif len(stems) > 1:
        # Any one word matches broadly ("resistance" alone: oxidative stress resistance): say how many have them all
        every = (sum(all(_mentions(w, r.headline) for w in stems) for r in rows) if total == len(rows)
                 else matching.filter(and_(*[_headline_mentions(w) for w in stems])).count())
        them = "both" if len(stems) == 2 else "all of them"
        opening += (f"; {every:,} {'mentions' if every == 1 else 'mention'} {them}." if every
                    else f"; none mentions {them}.")
    else:
        opening += "."
    intro = "Examples, those matching the most words and with the most CGD papers first:"
    if table:
        # The answer's example bullets, written here so they match the top of the table and CGD's wording
        table.update({"opening": opening, "examples_intro": intro, "examples": [
            f"- [{r.gene_name or r.feature_name}](/locus/{r.feature_name})"
            + (f" ({r.feature_name})" if r.gene_name else "")
            + (f" - {_matching_clauses(r.headline, stems, EXAMPLE_DESCRIPTION_CHARS)}" if r.headline else "")
            for r in ranked[:EXAMPLE_GENES]]})
    return _with_tables(_fit_genes({
        "organism": organism_name,
        "keywords": words,
        "search": f"A text search of CGD gene descriptions for {' or '.join(words)} (other word forms included), "
                  "not curated phenotype or GO annotations: a gene's description may mention a word without the "
                  "gene being involved.",
        "matching_genes": total,
        "opening": opening,
        "order": "Genes matching more of the words come first, then the most-studied (most papers in CGD).",
        "examples_intro": intro,
        "genes": [{"gene": r.gene_name or r.feature_name, "systematic_name": r.feature_name,
                   "description": _brief(r.headline), "link": f"/locus/{r.feature_name}",
                   "keywords_matched": sum(w in (r.headline or "").lower() for w in stems),
                   "papers": papers.get(r.feature_no, 0)}
                  for r in _for_model(ranked, limit)],
    }), [table])


def _old_assembly_name(feature_name: Optional[str]) -> bool:
    """An Assembly 19/21 feature name (orf19.3524), left out of gene lists as in the description search: such a
    feature can still carry annotations after being merged into a current gene."""
    return bool(feature_name) and feature_name.lower().startswith(("orf19.", "orf21."))


def genes_with_go_term(db: Session, goid: str, organism: Optional[str] = None, limit: int = 40) -> dict:
    """
    Genes of one species annotated to a GO term or its descendants (default C. albicans): those with the most
    papers for the term first, then the most-studied (most papers in CGD's literature guide).
    """
    organism_no = _organism_no(organism)
    if organism_no is None:
        return {"error": f"Unknown organism {organism}."}
    d = _as_dict(go_service.get_go_term_genes(db, goid, organism_no))
    genes = [g for g in d.get("genes") or [] if not _old_assembly_name(g.get("feature_name"))]
    term_id = d.get("goid") or goid
    papers = _paper_counts(db, [g["feature_no"] for g in genes])
    support = _term_evidence(db, term_id, [g["feature_no"] for g in genes])
    term_papers = {no: len(s["papers"]) for no, s in support.items()}
    details = _gene_details(db, organism_no, [g["feature_name"] for g in genes])
    term = d.get("go_term") or term_id
    words = _term_words(term)

    def description(g):
        return (details.get(g["feature_name"].upper()) or (None, None, ""))[2] or ""

    def relevance(g):
        """Description mentions the term, then mutant evidence, then papers for the term, then all papers."""
        text = _plain(description(g)).lower()
        return (not any(re.search(rf"\b{re.escape(_stem(w))}", text) for w in words),
                not support.get(g["feature_no"], {}).get("evidence", set()) & MUTANT_EVIDENCE,
                -term_papers.get(g["feature_no"], 0), -papers.get(g["feature_no"], 0),
                g.get("gene_name") is None, g.get("gene_name") or "", g["feature_name"])

    genes = sorted(genes, key=relevance)
    ranks = [relevance(g) for g in genes]
    mention_count = sum(1 for r in ranks if not r[0])
    mutant_count = sum(1 for r in ranks if not r[1])
    children = " or its child terms" if (d.get("term_count") or 1) > 1 else ""
    organism_name = db.query(Organism.organism_name).filter(Organism.organism_no == organism_no).scalar()
    species = " ".join((organism_name or "").split()[:2])
    aspect = db.query(Go.go_aspect).filter(Go.goid == int(term_id.split(":")[-1])).scalar()
    kind = {"P": "GO process", "F": "GO function", "C": "GO component"}.get(aspect, "GO term")

    def evidence(g):
        return ", ".join(sorted(support.get(g["feature_no"], {}).get("evidence", ())))

    rows = [{"feature_name": g["feature_name"], "gene": g.get("gene_name"), "description": description(g),
             "go_evidence": evidence(g),
             "qualifier": ", ".join(sorted(support.get(g["feature_no"], {}).get("qualifiers", ()))),
             "pmids": _pmids(support.get(g["feature_no"], {}).get("papers", {})),
             "pmid_links": _pmid_links(support.get(g["feature_no"], {}))}
            for g in genes]
    # Qualifiers ("contributes to") are rare on process annotations: a column only when some gene has one
    qualifier = [("qualifier", "Qualifier")] if any(r["qualifier"] for r in rows) else []
    columns = [("go_evidence", "Evidence")] + qualifier
    table = _gene_table(db, f"Genes annotated to {term} ({term_id}){children}", organism_name, rows,
                        columns + [("pmids", "References")],
                        workbench=f"/gene-list-workbench?go={quote(term_id, safe=':')}&organism={organism_no}")
    if table:
        # The answer's example bullets, written here so they match the top of the table and CGD's wording
        table["examples"] = [
            f"- [{g.get('gene_name') or g['feature_name']}](/locus/{g['feature_name']})"
            + (f" ({g['feature_name']})" if g.get("gene_name") else "")
            + (f" - {_brief(description(g), EXAMPLE_DESCRIPTION_CHARS)}" if description(g) else "")
            for g in genes[:EXAMPLE_GENES]]
    intro = (f"Examples, ranked by relevance (description mentions {' or '.join(words)}, then mutant evidence and "
             f"CGD papers for this term):" if words
             else "Examples, ranked by mutant evidence and CGD papers for this term:")
    # The GO term page's headline count is manually curated genes: give it too when computational ones add more
    curated_genes = _as_dict(go_service.get_go_term_genes(db, term_id, organism_no,
                                                          include_computational=False)).get("genes") or []
    curated = len([g for g in curated_genes if not _old_assembly_name(g.get("feature_name"))])
    curated_note = f", {curated:,} of them manually curated" if curated < len(genes) else ""
    # What the list is made of, in the server's words (the model rewrote "mention hyphal" as "mention hyphal growth"
    # and added "supporting a role"); the answer gives it after the opening's caveat
    quoted = " or ".join(f'"{w}"' for w in words)
    mutants = f"{mutant_count:,} {_have(mutant_count)} mutant evidence (IMP or IGI)."
    composition = (f"In {mention_count:,} of them, the CGD description mentions {quoted}; {mutants}"
                   if words and mention_count else f"Of these, {mutants}")
    opening = (f"*{species}* has {len(genes):,} genes annotated to the {kind} "
               f"[{term} ({term_id})](/go/{term_id}){children}{curated_note}. {composition}")
    if table:
        table.update({"opening": opening, "examples_intro": intro})
    return _with_tables(_fit_genes({
        "goid": d.get("goid"), "term": d.get("go_term"), "organism_no": organism_no,
        "gene_count": len(genes), "includes_descendant_terms": d.get("term_count"),
        "opening": opening,
        "order": "Genes whose descriptions mention the term come first, then those with mutant evidence (IMP, IGI), "
                 "then those with the most papers for this term, then the most-studied (most papers in CGD).",
        "examples_intro": intro,
        "genes": [{"gene": g.get("gene_name") or g["feature_name"], "systematic_name": g["feature_name"],
                   "description": _brief(description(g)), "link": f"/locus/{g['feature_name']}",
                   "evidence": evidence(g), "papers_for_term": term_papers.get(g["feature_no"], 0),
                   "papers": papers.get(g["feature_no"], 0)}
                  for g in _for_model(genes, limit)],
        "link": f"/go/{term_id}",
    }), [table])


def get_gene(db: Session, gene: str, organism: Optional[str] = None) -> dict:
    """Names, description, aliases, orthologs, location, sequence lengths and sequence links of a gene."""
    results = _pick_organisms(_as_dict(locus_service.get_locus_by_organism(db, gene))["results"], organism)
    if not results:
        return _not_found(gene, organism)
    out = {}
    for org, d in results.items():
        aliases = [a["alias_name"] for a in d.get("aliases") or []
                   if a.get("alias_type") not in ("Other strain feature name",)
                   and not a["alias_name"].lower().startswith(("orf19.", "orf6."))]
        sgd = d.get("sgd_ortholog") or {}
        out[org] = {
            "gene_name": d.get("gene_name"),
            "systematic_name": d.get("feature_name"),
            "cgdid": d.get("dbxref_id"),
            "feature_type": d.get("feature_type"),
            "qualifier": d.get("feature_qualifier"),
            "name_description": d.get("name_description"),
            "description": _plain(d.get("headline")),
            "aliases": aliases[:12],
            "s_cerevisiae_ortholog": sgd.get("gene_name") or sgd.get("feature_name") if sgd else None,
            "candida_orthologs": [
                {"organism": o.get("organism_name"), "name": o.get("gene_name") or o.get("feature_name")}
                for o in (d.get("candida_orthologs") or [])[:8]
            ],
            "link": _locus_link(d, gene),
            **_description_references(d),
        }
    _add_location_and_sequences(db, gene, out)
    return out


# Feature types listed as nearby genes (not CDSs, introns, exons, repeats or the chromosome itself)
NEARBY_GENE_TYPES = ("ORF", "tRNA", "snoRNA", "snRNA", "ncRNA", "rRNA", "pseudogene", "blocked_reading_frame")
MAX_NEARBY_BP = 50000


def _bp_label(bp: int) -> str:
    """650 bp, 1.1 kb, 10 kb."""
    return f"{bp:,} bp" if bp < 1000 else f"{bp / 1000:.1f}".removesuffix(".0") + " kb"


def genes_near(db: Session, gene: str, distance_bp: int = 10000, organism: Optional[str] = None) -> dict:
    """
    The genes within ``distance_bp`` of a gene on its chromosome (C. albicans first when the name is in several
    species): each with its coordinates, strand and distance (0 when it overlaps), nearest first, and a genome
    browser link for the window.
    """
    distance_bp = max(0, min(int(distance_bp), MAX_NEARBY_BP))
    data = get_gene(db, gene, organism)
    if not isinstance(data, dict) or data.get("error") or not data:
        return _not_found(gene, organism)
    org = next((o for o in data if o.startswith("Candida albicans")), next(iter(data)))
    entry = data[org]
    where, name = entry.get("location"), entry.get("systematic_name")
    if not where or not name:
        return {"error": f"CGD has no chromosome location for {gene}."}
    feature = (db.query(Feature.feature_no, FeatLocation.root_seq_no)
               .join(FeatLocation, FeatLocation.feature_no == Feature.feature_no)
               .filter(Feature.feature_name == name, FeatLocation.is_loc_current == "Y").first())
    if not feature:
        return {"error": f"CGD has no chromosome location for {gene}."}
    start, stop = where["start"], where["stop"]
    low, high = max(1, start - distance_bp), stop + distance_bp
    left = func.least(FeatLocation.start_coord, FeatLocation.stop_coord)
    right = func.greatest(FeatLocation.start_coord, FeatLocation.stop_coord)
    rows = (db.query(Feature.feature_name, Feature.gene_name, Feature.headline, FeatLocation.start_coord,
                     FeatLocation.stop_coord, FeatLocation.strand)
            .join(FeatLocation, FeatLocation.feature_no == Feature.feature_no)
            .filter(FeatLocation.root_seq_no == feature.root_seq_no, FeatLocation.is_loc_current == "Y",
                    Feature.feature_type.in_(NEARBY_GENE_TYPES), Feature.feature_no != feature.feature_no,
                    left <= high, right >= low)
            .all())
    genes = []
    for r in rows:
        r_low, r_high = min(r.start_coord, r.stop_coord), max(r.start_coord, r.stop_coord)
        gap = 0 if r_low <= stop and r_high >= start else (r_low - stop if r_low > stop else start - r_high)
        before = r_high < start
        side = ("overlapping" if gap == 0 else
                ("upstream" if before == (where["strand"] == "Watson") else "downstream"))
        genes.append({"feature_name": r.feature_name, "gene": r.gene_name, "description": r.headline,
                      "coordinates": f"{r_low:,}-{r_high:,}",
                      "strand": "Watson" if r.strand == "W" else "Crick",
                      "distance": "overlapping" if gap == 0 else f"{_bp_label(gap)} {side}",
                      "gap": gap})
    genes.sort(key=lambda g: g["gap"])
    browser = entry.get("genome_browser")
    if browser:
        browser = re.sub(r"(loc=[^&%]+%3A)\d+\.\.\d+", rf"\g<1>{low}..{high}", browser)
    label = entry.get("gene_name") or name
    table = _gene_table(db, f"Genes within {_bp_label(distance_bp)} of {label}", org, genes,
                        columns=[("distance", "Distance"), ("coordinates", "Coordinates")])  # strand: in the answer
    if table:  # the distance, which the question asks about, next to the gene rather than past the descriptions
        distance = next(c for c in table["columns"] if c["field"] == "distance")
        table["columns"].remove(distance)
        table["columns"].insert(1, distance)
    return {"gene": label, "systematic_name": name, "organism": org, "link": entry.get("link"),
            "location": where, "distance": _bp_label(distance_bp), "window": {"start": low, "stop": high},
            "genome_browser": browser, "total": len(genes), "genes": genes, "table": table}


def gene_sequence(db: Session, gene: str, kind: str = "protein", organism: Optional[str] = None) -> Optional[dict]:
    """A gene's current genomic or protein sequence (residues) from the same data as its Sequence tab."""
    try:
        details = _as_dict(locus_service.get_locus_sequence_details(db, gene))["results"]
    except Exception as exc:  # no sequence
        logger.warning("chat: no sequence for %s: %s", gene, exc)
        return None
    org = next((o for o in details if organism and organism.lower() in o.lower()),
               next((o for o in details if o.startswith("Candida albicans")), next(iter(details), None)))
    d = details.get(org) or {}
    seq = next((x for x in d.get("sequences") or [] if x.get("is_current") and x.get("seq_type") == kind
                and x.get("residues")), None)
    if not seq:
        return None
    return {"organism": org, "systematic_name": d.get("feature_name"), "residues": seq["residues"].rstrip("*")}


def _chromosome_name(name: str) -> str:
    """A chromosome as people write it: Ca22chrRA_C_albicans_SC5314 -> chromosome R, Chr1_C_auris -> chromosome 1."""
    short = name.split("_C_")[0]
    match = re.fullmatch(r"Ca22chr(\w)A", short) or re.fullmatch(r"Chr(\w+)", short)
    return f"chromosome {match.group(1)}" if match else short


def _add_location_and_sequences(db: Session, gene: str, out: dict) -> None:
    """
    Each species' chromosome, coordinates (as the genome browser shows them), strand, coding and protein lengths,
    and links to the genome browser, the Sequence tab and FASTA downloads. One species (C. albicans first) also
    gets a written Location and Sequences line for the answer.
    """
    try:
        details = _as_dict(locus_service.get_locus_sequence_details(db, gene))["results"]
    except Exception as exc:  # the gene answer stands without it
        logger.warning("chat: no sequence details for %s: %s", gene, exc)
        return
    written = False
    for org in sorted(out, key=lambda o: not o.startswith("Candida albicans")):
        d, entry = details.get(org) or {}, out[org]
        browser = d.get("jbrowse_info") or {}
        name = d.get("feature_name") or entry.get("systematic_name")
        if not (browser.get("chromosome") and name):
            continue
        start, stop = browser["start_coord"], browser["stop_coord"]
        strand = "Crick" if start > stop else "Watson"
        lengths = {}
        for seq in d.get("sequences") or []:
            if seq.get("is_current") and seq.get("seq_type") in ("genomic", "protein"):
                residues = (seq.get("residues") or "").rstrip("*")
                lengths[seq["seq_type"]] = len(residues) if residues else seq.get("seq_length")
        fasta = {kind: f"/api/sequence/fasta/{name}?type={kind}" for kind in ("genomic", "coding", "protein")}
        entry.update({
            "location": {"chromosome": _chromosome_name(browser["chromosome"]), "start": min(start, stop),
                         "stop": max(start, stop), "strand": strand},
            "genome_browser": browser.get("full_url"),
            "lengths": {"genomic_bp": lengths.get("genomic"), "protein_aa": lengths.get("protein")},
            "sequence_page": f"/locus/{name}?tab=sequence", "fasta": fasta,
        })
        if not written:
            written = True
            where = entry["location"]
            browser_link = f", [genome browser]({browser['full_url']})" if browser.get("full_url") else ""
            label = (f"{entry['gene_name']} ({name})" if entry.get("gene_name") and entry["gene_name"] != name
                     else name)
            entry["location_line"] = (f"**Location of {label}:** {where['chromosome']}, "
                                      f"{where['start']:,}-{where['stop']:,} ({strand} strand){browser_link}.")
            # The coding length is the protein's codons plus the stop codon (HWP1: 634 aa -> 1,905 bp)
            sizes = [f"{lengths['genomic']:,} bp (genomic)" if lengths.get("genomic") else "",
                     f"{(lengths['protein'] + 1) * 3:,} bp (coding)" if lengths.get("protein") else "",
                     f"{lengths['protein']:,} aa (protein)" if lengths.get("protein") else ""]
            entry["sequence_line"] = (f"**Sequences of {label}:** "
                                      f"{', '.join(x for x in sizes if x) or 'see the Sequence tab'}; "
                                      f"FASTA: [genomic]({fasta['genomic']}) · [coding]({fasta['coding']}) · "
                                      f"[protein]({fasta['protein']}); [Sequence tab](/locus/{name}?tab=sequence).")


def _description_references(d: dict) -> dict:
    """
    The papers CGD cites for a gene's description (the numbered citations after its headline): the newest and
    the oldest first, so the first two span the gene's history, then the rest newest first. They support the
    description as a whole; CGD does not record which paper backs which phrase.
    """
    cited = d.get("cited_references") or []
    numbers = dict.fromkeys(int(n) for n in REF_NUMBER_RE.findall(d.get("headline_with_refs") or ""))
    refs = [cited[n - 1] for n in numbers if 0 < n <= len(cited)]
    # The oldest is the first CGD cites of that year (ALS3: its own 1998 paper, not the ALS2/ALS4 one cited later)
    oldest = min(refs, key=lambda r: r.get("year") or 0) if refs else None
    refs.sort(key=lambda r: r.get("year") or 0, reverse=True)
    if len(refs) > 2:
        refs.remove(oldest)
        refs.insert(1, oldest)
    return {
        "orf19_name": d.get("assembly_21_identifier"),
        "description_reference_count": len(refs),
        "description_references": [
            {"label": _short_citation(r.get("citation")) + (f", PMID {r['pubmed']}" if r.get("pubmed") else ""),
             "link": f"/reference/{r['dbxref_id']}"}
            for r in refs if r.get("dbxref_id")
        ][:DESCRIPTION_REFERENCES],
        "literature_page": f"{_locus_link(d, '')}?tab=literature",
    }


def get_go_annotations(db: Session, gene: str, organism: Optional[str] = None,
                       aspect: Optional[str] = None) -> dict:
    """GO annotations grouped by aspect, one line per term with its evidence codes."""
    results, gene = _per_gene(db, locus_service.get_locus_go_details, gene, organism)
    if not results:
        return _not_found(gene, organism)
    aspect_names = {"P": "biological_process", "F": "molecular_function", "C": "cellular_component"}
    wanted = (aspect or "").upper()[:1]
    out = {}
    for org, d in results.items():
        terms: dict[str, dict] = {}
        for ann in d.get("annotations") or []:
            term = ann["term"]
            if wanted and term.get("aspect") != wanted:
                continue
            t = terms.setdefault(term["goid"], {"goid": term["goid"], "term": term["display_name"],
                                                "aspect": aspect_names.get(term.get("aspect"), term.get("aspect")),
                                                "evidence": set(), "references": 0,
                                                "link": term.get("link") or f"/go/{term['goid']}"})
            t["evidence"].add((ann.get("evidence") or {}).get("code"))
            t["references"] += len(ann.get("references") or [])
        grouped = defaultdict(list)
        # Best-supported terms first: they are the gene's main GO terms and survive a cut at MAX_RESULT_CHARS
        for t in sorted(terms.values(), key=lambda t: (-t["references"], t["term"].lower())):
            t["evidence"] = sorted(e for e in t["evidence"] if e)
            grouped[t.pop("aspect")].append(t)
        main = _main_go_processes(db, grouped.get("biological_process") or [])
        out[org] = {"gene_link": f"/locus/{gene}", "go_page": f"/locus/{gene}?tab=go",
                    **({"main_go_processes": main} if main else {}), **dict(grouped)}
    # A gene in several species gets one Main GO line, for C. albicans (or the first species with one), so the
    # answer's line is always the server's: with one per species the model wrote its own
    with_main = [org for org, v in out.items() if v.get("main_go_processes")]
    keep = next((org for org in with_main if org.startswith("Candida albicans")), with_main[0] if with_main else None)
    for org in with_main:
        if org != keep:
            del out[org]["main_go_processes"]
    return out


def _main_go_processes(db: Optional[Session], processes: list[dict]) -> Optional[str]:
    """
    The line naming a gene's main GO processes, ready to show: its MAIN_GO_PROCESSES best-supported biological
    process terms (``processes`` is in that order), without terms that are ancestors of its other terms.
    """
    ancestors = _go_ancestors(db, {t["goid"] for t in processes})
    main = [t for t in processes if t["goid"] not in ancestors][:MAIN_GO_PROCESSES]
    if not main:
        return None
    return f"{MAIN_GO_LABEL} " + ", ".join(f"[{t['term']}]({t['link']})" for t in main) + "."


def _go_ancestors(db: Optional[Session], goids: set[str]) -> set[str]:
    """The GO IDs among ``goids`` that are ancestors of others among them (CGD's go_path holds every pair)."""
    numbers = [int(g.split(":")[1]) for g in goids if g.startswith("GO:")][:999]
    if db is None or len(numbers) < 2:
        return set()
    child, ancestor = aliased(Go), aliased(Go)
    try:
        rows = (db.query(ancestor.goid)
                .join(GoPath, GoPath.ancestor_go_no == ancestor.go_no)
                .join(child, GoPath.child_go_no == child.go_no)
                .filter(child.goid.in_(numbers), ancestor.goid.in_(numbers), child.go_no != ancestor.go_no)
                .distinct())
        return {f"GO:{goid:07d}" for (goid,) in rows}
    except Exception:
        logger.exception("GO ancestors lookup failed")
        return set()


def get_phenotypes(db: Session, gene: str, organism: Optional[str] = None) -> dict:
    """Mutant phenotypes: observable, qualifier and mutant type, with how many annotations support each."""
    results, gene = _per_gene(db, locus_service.get_locus_phenotype_details, gene, organism)
    if not results:
        return _not_found(gene, organism)
    out = {}
    for org, d in results.items():
        counts: Counter = Counter()
        conditions: dict = defaultdict(set)
        chemicals: dict = defaultdict(set)  # the chemical tested, e.g. fluconazole for "resistance to chemicals"
        for ann in d.get("annotations") or []:
            key = (ann["phenotype"]["display_name"], ann.get("qualifier"), ann.get("mutant_type"))
            counts[key] += 1
            for detail in ann.get("details") or []:
                if detail.get("property_type") in ("Condition", "virulence_model") and detail.get("property_value"):
                    conditions[key].add(detail["property_value"])
                chemical = detail.get("property_value")
                if detail.get("property_type") in ("chebi_ontology", "Chemical_pending") and chemical:
                    chemicals[key].add(chemical)
            chemicals[key].update(c["property_value"] for c in ann.get("chemicals") or [] if c.get("property_value"))
        out[org] = {
            "phenotype_page": f"/locus/{gene}?tab=phenotype",
            "annotation_count": sum(counts.values()),
            "phenotypes": [
                {"observable": obs, "qualifier": qual, "mutant_type": mut, "annotations": n,
                 **({"chemicals": sorted(chemicals[(obs, qual, mut)])[:8]} if chemicals[(obs, qual, mut)] else {}),
                 "conditions": sorted(conditions[(obs, qual, mut)])[:4]}
                for (obs, qual, mut), n in counts.most_common(30)
            ],
        }
    return out


def get_references(db: Session, gene: str, organism: Optional[str] = None, limit: int = 10,
                   topic: Optional[str] = None, year: Optional[int] = None) -> dict:
    """
    How many papers CGD links to the gene, the literature topics, and the most recent papers (each with its CGD
    literature topics and the other genes it covers); with ``topic``, only the papers CGD tags with that topic.
    """
    results, gene = _per_gene(db, locus_service.get_locus_references, gene, organism)
    if not results:
        return _not_found(gene, organism)
    out = {}
    for org, d in results.items():
        refs = sorted(d.get("references") or [], key=lambda r: r.get("year") or 0, reverse=True)
        topics = Counter()
        for group in d.get("topic_groups") or []:
            for entry in group.get("topics") or []:
                topics[entry["topic_name"]] += entry.get("count") or 0
        tagged = [r for r in refs if topic and any(t.lower() == topic.lower() for t in r.get("topics") or [])]
        shown = tagged if topic else refs
        if year:
            shown = [r for r in shown if r.get("year") == year]
        out[org] = {
            "literature_page": f"/locus/{gene}?tab=literature",
            "reference_count": len(refs),
            **({"year": year, "year_paper_count": len(shown)} if year else {}),
            "top_topics": dict(topics.most_common(10)),
            "topic_names": sorted(topics),
            **({"topic": topic, "topic_paper_count": len(tagged)} if topic else {}),
            "recent_papers": [
                {"citation": r.get("citation"), "pmid": r.get("pubmed"),
                 "link": f"/reference/{r['dbxref_id']}" if r.get("dbxref_id") else None,
                 "topics": sorted(r.get("topics") or [])[:8], "other_genes": (r.get("other_genes") or [])[:15]}
                for r in shown[:max(1, min(limit, 25))]
            ],
        }
    return out


def literature_topic_in(question: str, topics: list[str]) -> Optional[str]:
    """The CGD literature topic a question names ("Biofilms" for "... associated with biofilms"), longest first."""
    asked = question.lower()
    named = [t for t in topics if t and re.search(rf"\b{re.escape(_stem(t.lower()).rstrip('s'))}", asked)]
    return max(named, key=len) if named else None


# A gene's GO annotations written for an answer to "what GO annotations ...": terms shown per aspect
GO_BLOCK_TERMS = 8
GO_ASPECTS = (("biological_process", "Process", "process"), ("molecular_function", "Function", "function"),
              ("cellular_component", "Component", "component"))


def gene_go_papers(db: Session, systematic_name: str) -> dict[str, list[tuple]]:
    """A gene's GO terms (GO:nnnnnnn) -> the papers behind each annotation: (PubMed ID, reference ID, evidence)."""
    rows = (db.query(Go.goid, GoAnnotation.go_evidence, Reference.pubmed, Reference.dbxref_id, GoQualifier.qualifier)
            .join(GoAnnotation, GoAnnotation.go_no == Go.go_no)
            .join(Feature, Feature.feature_no == GoAnnotation.feature_no)
            .join(GoRef, GoRef.go_annotation_no == GoAnnotation.go_annotation_no)
            .join(Reference, Reference.reference_no == GoRef.reference_no)
            .outerjoin(GoQualifier, GoQualifier.go_ref_no == GoRef.go_ref_no)
            .filter(func.upper(Feature.feature_name) == systematic_name.upper()).all())
    papers: dict[str, list[tuple]] = defaultdict(list)
    for goid, evidence, pmid, dbxref_id, qualifier in rows:
        if (qualifier or "").upper() == "NOT":
            continue
        entry = (pmid, dbxref_id, evidence)
        key = f"GO:{goid:07d}"
        if entry not in papers[key]:
            papers[key].append(entry)
    return papers


def go_block(db: Session, gene: str, organism: Optional[str] = None, with_papers: bool = False) -> Optional[str]:
    """
    A gene's GO term counts per aspect, its GO tab, and each aspect's best-supported terms (linked, with evidence
    codes): C. albicans (or the species asked about) when the gene is in several species.
    """
    try:
        found = get_go_annotations(db, gene, organism)
    except Exception as exc:  # the gene answer stands without it
        logger.warning("chat: no GO block for %s: %s", gene, exc)
        return None
    if not isinstance(found, dict) or found.get("error") or not found:
        return None
    org = next((o for o in found if o.startswith("Candida albicans")), next(iter(found)))
    d = found[org]
    counts = [(len(d.get(key) or []), word) for key, _, word in GO_ASPECTS]
    if not any(count for count, _ in counts):
        return None
    lines = [f"**GO annotations of {gene.upper()}:** "
             + ", ".join(f"{count} {word} term{'' if count == 1 else 's'}" for count, word in counts)
             + f"; all are on its [GO tab]({d.get('go_page') or f'/locus/{gene}?tab=go'})."]
    papers = {}
    if with_papers:
        name = (get_gene(db, gene, organism).get(org) or {}).get("systematic_name")
        papers = gene_go_papers(db, name) if name else {}
    for key, label, _ in GO_ASPECTS:
        terms = d.get(key) or []
        if not terms:
            continue
        more = len(terms) - GO_BLOCK_TERMS
        if not with_papers:
            shown = [f"[{t['term']}]({t['link']})" + (f" ({', '.join(t['evidence'])})" if t.get("evidence") else "")
                     for t in terms[:GO_BLOCK_TERMS]]
            lines.append(f"- **{label}:** " + ", ".join(shown) + (f", and {more} more" if more > 0 else ""))
            continue
        # One line per term: its evidence codes and the papers behind it (as on the GO tab)
        lines.append(f"\n**{label}:**")  # a heading line: the chat page shows no nested lists
        for t in terms[:GO_BLOCK_TERMS]:
            refs = papers.get(t.get("goid") or "", [])
            cited = ", ".join(f"[PMID {pmid}](/reference/{ref})" if ref else f"PMID {pmid}"
                              for pmid, ref, _ in refs[:4] if pmid)
            extra = f" and {len(refs) - 4} more" if len(refs) > 4 else ""
            codes = f" ({', '.join(t['evidence'])})" if t.get("evidence") else ""
            lines.append(f"- [{t['term']}]({t['link']}){codes}" + (f": {cited}{extra}" if cited else ""))
        if more > 0:
            lines.append(f"- and {more} more terms on the GO tab")
    return "\n".join(lines)


DRUG_TOPIC = "Sensitivity/response to drugs/other treatments"
DRUG_WORDS = (r"\b(?:drugs?|antifungals?|azoles?|echinocandins?|fluconazole|voriconazole|itraconazole|caspofungin|"
              r"micafungin|amphotericin|flucytosine|resistan\w*|susceptib\w*)\b")


def literature_topics_for_term(db: Session, term: str, top: int = 12) -> dict:
    """The CGD literature topics tagged most often on papers whose title mentions a term (e.g. fluconazole)."""
    term = (term or "").strip().lower()
    if len(term) < 3:
        return {"error": "Give a term of three or more letters."}
    titled = func.lower(Reference.title).like(f"%{term}%")
    total = db.query(func.count(Reference.reference_no)).filter(titled).scalar() or 0
    rows = (db.query(RefProperty.property_value, func.count(func.distinct(Reference.reference_no)))
            .join(Reference, Reference.reference_no == RefProperty.reference_no)
            .filter(titled, RefProperty.property_type == "literature_topic")
            .group_by(RefProperty.property_value)
            .order_by(func.count(func.distinct(Reference.reference_no)).desc()).limit(top).all())
    return {"term": term, "papers": total, "topics": [{"topic": t, "papers": n} for t, n in rows]}


def papers_block(db: Session, gene: str, organism: Optional[str] = None, count: int = 5,
                 topic: Optional[list[str]] = None) -> Optional[str]:
    """
    A gene's paper count, literature page and most recent papers, written for an answer to "what papers ...":
    C. albicans (or the species asked about) when the gene is in several species. With ``topic`` words (from "BCR1
    and biofilm formation"), only papers whose title has one of them (word stems), searched among the newest 25.
    """
    found = get_references(db, gene, organism, limit=25 if topic else count)
    if not isinstance(found, dict) or found.get("error") or not found:
        return None
    org = next((o for o in found if o.startswith("Candida albicans")), next(iter(found)))
    d = found[org]
    if not d.get("reference_count"):
        return None
    name = gene.upper()
    papers = d["recent_papers"]
    lead = "The most recent:"
    names = d.get("topic_names") or list(d.get("top_topics") or {})
    tag = literature_topic_in(" ".join(topic), names) if topic else None
    if topic and not tag and DRUG_TOPIC in names and re.search(DRUG_WORDS, " ".join(topic), re.IGNORECASE):
        tag = DRUG_TOPIC  # "drug resistance", "antifungal": CGD's drug literature topic
    if tag:
        # A CGD literature topic named in the question: the papers curators tagged with it, with their other genes
        tagged = get_references(db, gene, organism, limit=25, topic=tag)[org]
        papers = tagged["recent_papers"]
        if not papers:
            return None
        others = Counter(g for p in papers for g in p.get("other_genes") or [])
        lines = [f"CGD links {d['reference_count']:,} papers to {name}; {tagged['topic_paper_count']:,} are tagged "
                 f"with the literature topic \"{tag}\" (all are on its [literature page]({d['literature_page']})):"]
        for paper in papers[:max(count, 10)]:
            match = re.match(r"(.+?) \((\d{4})\) (.*)", paper.get("citation") or "")
            label = f"{match.group(1)} {match.group(2)}" if match else (paper.get("citation") or "")
            label += f", PMID {paper['pmid']}" if paper.get("pmid") else ""
            title = f" - {match.group(3)}" if match and match.group(3) else ""
            genes = paper.get("other_genes") or []
            more = f"; other genes: {', '.join(genes[:8])}{' ...' if len(genes) > 8 else ''}" if genes else ""
            lines.append((f"- [{label}]({paper['link']}){title}" if paper.get("link") else f"- {label}{title}") + more)
        if others:
            common = ", ".join(f"{g} ({n})" for g, n in others.most_common(10))
            lines.append(f"Other genes in these papers, by number of papers: {common}.")
        return "\n".join(lines)
    if topic:
        stems = [_stem(w.lower()) for w in topic]
        papers = [p for p in papers if any(st in (p.get("citation") or "").lower() for st in stems)][:count]
        if not papers:
            return None
        lead = f"The most recent with {' or '.join(topic)} in the title:"
    lines = [f"CGD links {d['reference_count']:,} papers to {name}; all are on its "
             f"[literature page]({d['literature_page']}). {lead}"]
    for paper in papers[:count]:
        match = re.match(r"(.+?) \((\d{4})\) (.*)", paper.get("citation") or "")
        label = f"{match.group(1)} {match.group(2)}" if match else (paper.get("citation") or "")
        label += f", PMID {paper['pmid']}" if paper.get("pmid") else ""
        title = f" - {match.group(3)}" if match and match.group(3) else ""
        lines.append(f"- [{label}]({paper['link']}){title}" if paper.get("link") else f"- {label}{title}")
    return "\n".join(lines)


def get_coexpressed_genes(db: Session, gene: str, organism: Optional[str] = None, top: int = 25) -> dict:
    """
    Genes most co-expressed with a gene across CGD's RNA-seq studies (SPELL-like score, as in the Gene List
    Workbench's co-expression source), best first, with a table.
    """
    from cgd.api.services import gene_list_network_service  # heavy imports, only when asked
    organism_no = _organism_no(organism)
    if organism_no is None:
        return {"error": f"Unknown organism {organism}."}
    try:
        found = gene_list_network_service.coexpressed_genes(db, gene, organism_no, max(5, min(top, 50)))
    except Exception as exc:  # no model for the species, gene without expression data, unknown gene
        detail = getattr(exc, "detail", None) or str(exc) or "no co-expression data"
        return {"gene": gene, "message": f"No co-expression result: {detail}."}
    data = _as_dict(found)
    genes = data.get("genes") or []
    query, partners = (genes[0] if genes else {}), genes[1:]
    organism_name = db.query(Organism.organism_name).filter(Organism.organism_no == organism_no).scalar()
    species = " ".join((organism_name or "").split()[:2])
    label = query.get("gene_name") or query.get("feature_name") or gene.upper()
    opening = (f"*{species}* has {len(partners)} genes listed as most co-expressed with {label} across CGD's RNA-seq "
               "studies (a SPELL-like score combining the gene's correlation in each study; it is not specific to one "
               "condition).")
    rows = [{"feature_name": p.get("feature_name"), "gene": p.get("gene_name"),
             "score": round(p.get("score") or 0, 2)} for p in partners]
    table = _gene_table(db, f"Genes co-expressed with {label}", organism_name, rows, [("score", "Score")],
                        workbench=f"/gene-list-workbench?coexpressed={quote(label)}&organism={organism_no}")
    if table:
        details = {r["systematic_name"]: r for r in table["rows"]}
        table.update({"opening": opening, "examples_intro": "The most co-expressed, highest score first:",
                      "examples": [f"- [{r['gene']}]({r['link']})"
                                   + (f" ({r['systematic_name']})" if r["gene"] != r["systematic_name"] else "")
                                   + f" - score {r['score']}" + (f"; {_brief(r['description'], 120)}"
                                                                 if r.get("description") else "")
                                   for r in list(details.values())[:EXAMPLE_GENES] if r.get("link")]})
    return _with_tables({"gene": label, "organism": organism_name, "opening": opening,
                         "partners": [{"gene": p.get("gene_name") or p.get("feature_name"),
                                       "systematic_name": p.get("feature_name"),
                                       "score": round(p.get("score") or 0, 2)} for p in partners[:15]]}, [table])


def get_conserved_synteny(db: Session, gene: str, flanking: int = 10) -> dict:
    """
    Conserved synteny around a gene (the Synteny Browser's data): of the genes flanking it in its species, how many
    have orthologs next to the gene's ortholog in each other species, and which.
    """
    from cgd.api.services import synteny_service  # heavy imports, only when asked
    try:
        data = _as_dict(synteny_service.get_synteny_data(db, gene, max(3, min(flanking, 15))))
    except Exception as exc:  # unknown gene or no location
        detail = getattr(exc, "detail", None) or str(exc) or "no synteny data"
        return {"gene": gene, "message": f"No synteny result: {detail}."}
    regions = data.get("synteny_regions") or {}
    # The asked gene's own CGD species (C. albicans first); the service's "reference" region is the SGD one
    candida = [o for o, r in regions.items() if o.startswith("Candida")
               and any(g.get("is_query") and gene.upper() in (str(g.get("gene_name")).upper(),
                                                              str(g.get("feature_name")).upper())
                       for g in r.get("genes") or [])]
    ref_org = (next((o for o in candida if o.startswith("Candida albicans")), None) or (candida[0] if candida else None)
               or next((o for o in regions if o.startswith("Candida albicans")), None)
               or next((o for o, r in regions.items() if r.get("is_reference")), None) or next(iter(regions), None))
    if not ref_org:
        return {"gene": gene, "message": "No synteny result."}
    ref = regions[ref_org]
    query = next((g for g in ref.get("genes") or [] if g.get("is_query")), {})
    label = query.get("gene_name") or query.get("feature_name") or gene.upper()
    neighbors = {g["ortholog_id"]: g.get("gene_name") or g["feature_name"] for g in ref.get("genes") or []
                 if g.get("ortholog_id") and not g.get("is_query")}
    species = []
    for org, region in regions.items():
        if org == ref_org:
            continue
        genes = region.get("genes") or []
        ortholog = next((g.get("gene_name") or g.get("feature_name") for g in genes if g.get("is_query")), None)
        shared = [g.get("gene_name") or g["feature_name"] for g in genes
                  if g.get("ortholog_id") in neighbors and not g.get("is_query")]
        species.append({"organism": org, "ortholog": ortholog, "conserved": len(shared), "neighbors": shared})
    species.sort(key=lambda x: -x["conserved"])
    return {"gene": label, "organism": ref_org, "flanking_genes": len(neighbors), "species": species,
            "synteny_browser": f"/synteny-browser?gene={quote(label)}"}


def synteny_block(found: dict) -> Optional[str]:
    """The conserved-synteny answer for one gene, written from get_conserved_synteny."""
    if not found.get("species") or not found.get("flanking_genes"):
        return None
    ref = " ".join(found["organism"].split()[:2])
    lines = [f"Of the {found['flanking_genes']} genes flanking {found['gene']} in *{ref}* (with orthologs in CGD's "
             f"ortholog data), this many lie next to {found['gene']}'s ortholog in each species "
             f"([Synteny Browser]({found['synteny_browser']})):"]
    for sp in found["species"]:
        name = " ".join(sp["organism"].split()[:2]) if sp["organism"].startswith(("Candida", "Saccharomyces")) \
            else sp["organism"]
        if not sp.get("ortholog"):
            lines.append(f"- *{name}*: no ortholog of {found['gene']} placed")
            continue
        shown = ", ".join(sp["neighbors"][:8]) + (" ..." if len(sp["neighbors"]) > 8 else "")
        lines.append(f"- *{name}* ({sp['ortholog']}): {sp['conserved']} of {found['flanking_genes']}"
                     + (f" - {shown}" if shown else ""))
    return "\n".join(lines)


def get_interactions(db: Session, gene: str, organism: Optional[str] = None) -> dict:
    """Curated physical and genetic interactions (BioGRID and CGD)."""
    results, gene = _per_gene(db, locus_service.get_locus_interaction_details, gene, organism)
    if not results:
        return _not_found(gene, organism)
    out = {}
    tables = []
    for org, d in results.items():
        interactions = d.get("interactions") or []
        # The gene itself is one of the interactors of each of its interactions
        seen = Counter(p["feature_name"] for it in interactions for p in it.get("interactors") or [])
        own = {f for f, n in seen.items() if n == len(interactions)} if len(seen) > 1 else set()
        partners: dict = {}
        for it in interactions:
            for partner in it.get("interactors") or []:
                if partner["feature_name"] in own:
                    continue
                entry = partners.setdefault(partner["feature_name"], {
                    "feature_name": partner["feature_name"], "gene": partner.get("gene_name"), "types": set()})
                if it.get("experiment_type"):
                    entry["types"].add(it["experiment_type"])
        ordered = sorted(partners.values(), key=lambda p: (p["gene"] is None, p["gene"] or "", p["feature_name"]))
        for p in ordered:
            p["types"] = ", ".join(sorted(p["types"]))
        out[org] = {
            "interaction_page": f"/locus/{gene}?tab=interactions",
            "curated_interaction_count": len(interactions),
            "partners": [{"gene": p["gene"] or p["feature_name"], "types": p["types"]}
                         for p in _for_model(ordered, 40)],
            "string_predicted_partners": len(d.get("string_interactions") or []),
        }
        tables.append(_gene_table(db, f"Interaction partners of {gene.upper()}", org, ordered,
                                  [("types", "Experiment types")]))
    return _with_tables(out, tables)


def get_regulation(db: Session, gene: str, organism: Optional[str] = None) -> dict:
    """Transcription factors that regulate the gene (PathoYeastract), and its targets if it is a TF."""
    results, gene = _per_gene(db, regulation_service.get_regulation_details, gene, organism)
    if not results:
        return _not_found(gene, organism)
    out = {}
    tables = []
    name = gene.upper()
    for org, d in results.items():
        if not d.get("has_data"):
            out[org] = {"has_data": False}
            continue
        regulators = sorted(d.get("regulators") or [], key=lambda r: -(r.get("reference_count") or 0))
        targets = d.get("tf_targets") or {}
        documented = [r for r in regulators if r.get("documented")]
        regulator_table = _gene_table(db, f"Transcription factors that regulate {name}", org, [
            {"feature_name": r["tf"].get("feature_name"), "gene": r["tf"].get("display_name"),
             "role": _role(r.get("activator"), r.get("repressor")),
             "evidence": _evidence(r.get("binding_evidence"), r.get("expression_evidence")),
             "references": r.get("reference_count")} for r in documented],
            [("role", "Regulation"), ("evidence", "Evidence"), ("references", "Papers")])
        tables.append(regulator_table)
        organism_no = _organism_no(org)
        target_genes = [t for t in targets.get("targets") or [] if t.get("documented")]
        tables.append(_gene_table(db, f"Genes regulated by {name}", org, [
            {"feature_name": t["gene"].get("feature_name"), "gene": t["gene"].get("display_name"),
             "role": _role(t.get("activated"), t.get("repressed"), ("activated", "repressed")),
             "evidence": _evidence(t.get("binding"), t.get("expression"))} for t in target_genes],
            [("role", "Regulation"), ("evidence", "Evidence")],
            workbench=f"/gene-list-workbench?regulator={quote(name)}&organism={organism_no}" if organism_no else None))
        predicted = len(regulators) - len(documented)
        itself = any((r["tf"].get("display_name") or "").upper() == name for r in documented)
        species = " ".join(org.split()[:2])
        opening = (f"In *{species}*, CGD documents {len(documented):,} transcription factors that regulate {name}"
                   + (f", including {name} itself" if itself else "")
                   + (f"; {predicted:,} more {'is' if predicted == 1 else 'are'} only predicted from binding motifs "
                      "and not in this list" if predicted else "") + ".")
        if regulator_table and documented:
            # The answer's example bullets: direction and evidence kept apart, as in the table
            regulator_table.update({
                "opening": opening, "examples_intro": REGULATION_EXAMPLES_INTRO,
                "examples": [_regulator_bullet(r) for r in regulator_table["rows"][:REGULATION_EXAMPLES]]})
        out[org] = {
            "regulation_page": f"/locus/{gene}?tab=regulation",
            "opening": opening if documented else None,
            "examples_intro": REGULATION_EXAMPLES_INTRO if documented else None,
            "direction_note": "Activator and repressor come from expression experiments, often under one condition: "
                              "say a direction is what an experiment found, not a fixed role.",
            "documented_regulators": [
                {"tf": r["tf"].get("display_name") or r["tf"].get("name"),
                 "binding_evidence": r.get("binding_evidence"), "expression_evidence": r.get("expression_evidence"),
                 "activator": r.get("activator"), "repressor": r.get("repressor"),
                 "references": r.get("reference_count")}
                for r in _for_model(documented, 25)
            ],
            # Counts match the tables: documented regulators and targets (with experimental evidence); the
            # rest are only predicted from TF binding motifs in the promoter
            "documented_regulator_count": len(documented),
            "predicted_only_regulator_count": len(regulators) - len(documented),
            "is_transcription_factor": bool(targets.get("targets")),
            "documented_target_count": len(target_genes),
            "source": (d.get("source") or {}).get("name"),
        }
    return _with_tables(out, tables)


def _regulator_bullet(row: dict) -> str:
    """One regulator as an example bullet: "- [BRG1](/locus/C1_05140W_A) (C1_05140W_A) - activator; evidence: ..."."""
    gene = f"[{row['gene']}]({row['link']})" if row.get("link") else str(row["gene"])
    systematic = row.get("systematic_name")
    name = f" ({systematic})" if systematic and systematic != row["gene"] else ""
    facts = [row.get("role") or "direction not recorded"]
    if row.get("evidence"):
        facts.append(f"evidence: {row['evidence']}")
    if row.get("references"):
        facts.append(f"{row['references']} paper{'s' if row['references'] != 1 else ''}")
    return f"- {gene}{name} - {'; '.join(facts)}"


def get_orthologs(db: Session, gene: str, organism: Optional[str] = None) -> dict:
    """Orthologs in other Candida species and in S. cerevisiae (CGOB ortholog cluster)."""
    results, gene = _per_gene(db, locus_service.get_locus_homology_details, gene, organism)
    if not results:
        return _not_found(gene, organism)
    out = {}
    for org, d in results.items():
        cluster = d.get("ortholog_cluster") or {}
        out[org] = {
            "homology_page": f"/locus/{gene}?tab=homology",
            "orthologs": [
                {"organism": o.get("organism_name"), "id": o.get("sequence_id"), "source": o.get("source"),
                 "status": o.get("status")}
                for o in cluster.get("orthologs") or [] if not o.get("is_query")
            ][:30],
            "method": cluster.get("method"),
        }
    return out


def get_go_term(db: Session, goid: str) -> dict:
    """A GO term's name, definition and how many CGD genes are annotated to it."""
    d = _as_dict(go_service.get_go_term_info(db, goid, page=1, limit=1))
    term = d.get("term") or {}
    return {
        "goid": term.get("goid") or goid,
        "name": term.get("go_term"),
        "aspect": term.get("aspect_name"),
        "definition": (term.get("go_definition") or "")[:500],
        "synonyms": (term.get("synonyms") or [])[:8],
        "annotated_genes": d.get("total_genes"),
        "link": f"/go/{term.get('goid') or goid}",
    }


def _short_citation(citation: Optional[str]) -> str:
    """'Wang Q et al. (2025) Genome analysis...' -> 'Wang et al. 2025'."""
    m = re.match(r"\s*([A-Z][\w'-]+).*?\((\d{4})\)", citation or "")
    if not m:
        return citation or ""
    if re.fullmatch(r"[A-Z]{2,}", m.group(1)):  # an organisation, not an author: "CGD (2010)" -> "CGD 2010"
        return f"{m.group(1)} {m.group(2)}"
    return f"{m.group(1)} et al. {m.group(2)}"


def orthologs_in(db: Session, feature_names: list[str], species: str) -> tuple[Optional[str], dict[str, str]]:
    """
    The target species' full name and, for each given systematic name, its ortholog there (gene name, else
    systematic name) from CGD's ortholog data (CGOB groups first), as on the gene pages' homology tab.
    """
    from cgd.api.services import interolog_service  # heavy imports, only when a conservation question needs them
    organism_no = _organism_no(species)
    target = db.query(Organism.organism_name).filter(Organism.organism_no == organism_no).scalar()
    names = [n for n in feature_names if n]
    if not target or not names:
        return target, {}
    nos = set()
    for i in range(0, len(names), 900):  # Oracle allows at most 1000 items in an IN list
        nos |= {no for (no,) in db.query(Feature.feature_no).filter(Feature.feature_name.in_(names[i:i + 900]))}
    found = {}
    for feature in interolog_service._load_with_homology(db, nos).values():
        ortholog, _ = interolog_service._ortholog_in(feature, target)
        if ortholog is not None:
            found[feature.feature_name] = ortholog.gene_name or ortholog.feature_name
    return target, found


# Antifungal drugs among the chemicals of CGD's phenotype annotations
ANTIFUNGALS = {"fluconazole", "voriconazole", "itraconazole", "posaconazole", "isavuconazole", "ketoconazole",
               "miconazole", "clotrimazole", "econazole", "caspofungin", "micafungin", "anidulafungin", "rezafungin",
               "amphotericin b", "nystatin", "flucytosine", "terbinafine", "manogepix", "fosmanogepix",
               "ibrexafungerp", "olorofim", "ciclopirox"}


def phenotypes_of_genes(db: Session, feature_names: list[str], observable: str,
                        qualifier: Optional[str] = None) -> dict[str, dict]:
    """
    The curated mutant phenotypes of the given genes for one observable (changed only, not "normal", unless a
    qualifier is asked for): systematic name -> gene name, description, organism and its annotations as
    (qualifier, mutant type, chemical or None).
    """
    names = [n for n in feature_names if n][:1000]
    out: dict[str, dict] = {}
    for i in range(0, len(names), 900):  # Oracle allows at most 1000 items in an IN list
        query = (db.query(Feature.feature_name, Feature.gene_name, Feature.headline, Feature.organism_no,
                          Phenotype.qualifier, Phenotype.mutant_type, ExptProperty.property_value)
                 .join(PhenoAnnotation, PhenoAnnotation.feature_no == Feature.feature_no)
                 .join(Phenotype, Phenotype.phenotype_no == PhenoAnnotation.phenotype_no)
                 .outerjoin(ExptExptprop, ExptExptprop.experiment_no == PhenoAnnotation.experiment_no)
                 .outerjoin(ExptProperty, and_(ExptProperty.expt_property_no == ExptExptprop.expt_property_no,
                                               ExptProperty.property_type.in_(("chebi_ontology", "Chemical_pending"))))
                 .filter(Feature.feature_name.in_(names[i:i + 900]),
                         func.lower(Phenotype.observable) == observable.lower()))
        if qualifier:
            query = query.filter(func.lower(Phenotype.qualifier) == qualifier.lower())
        else:
            query = query.filter(or_(Phenotype.qualifier.is_(None), func.lower(Phenotype.qualifier) != "normal"))
        for name, gene, headline, organism_no, qual, mutant, chemical in query.all():
            entry = out.setdefault(name, {"gene": gene, "description": headline or "", "organism_no": organism_no,
                                          "annotations": set()})
            entry["annotations"].add(((qual or "").lower(), (mutant or "").lower(), chemical))
    return out


def organism_label(db: Session, organism_no: Optional[int]) -> Optional[str]:
    """An organism's full name ("Candida albicans SC5314")."""
    if organism_no is None:
        return None
    return db.query(Organism.organism_name).filter(Organism.organism_no == organism_no).scalar()


def references_by_pmid(db: Session, pmids: list[int]) -> dict[int, tuple[str, str]]:
    """PubMed ID -> (CGD reference ID, short citation with PMID) for papers in CGD's reference table."""
    ids = sorted({int(p) for p in pmids if str(p).isdigit()})
    if not ids:
        return {}
    rows = db.query(Reference.pubmed, Reference.dbxref_id, Reference.citation).filter(
        Reference.pubmed.in_(ids[:900])).all()
    return {r.pubmed: (r.dbxref_id, f"{_short_citation(r.citation)}, PMID {r.pubmed}") for r in rows}


PREPRINT_RE = re.compile(r"\b(?:bioRxiv|medRxiv|Research Square|Res Sq|preprints?)\b", re.IGNORECASE)
TRIAGE_TOPIC = "high priority"


def reference_status(db: Session, dbxref_ids: list[str]) -> dict[str, set[str]]:
    """
    CGD reference ID -> {"preprint"} when its citation is a preprint server's and/or {"triage"} when it has a
    curation status (High Priority: triaged) and no literature topics yet (not curated).
    """
    ids = sorted({i for i in dbxref_ids if i})[:900]
    if not ids:
        return {}
    refs = {r.reference_no: r for r in db.query(Reference.reference_no, Reference.dbxref_id, Reference.citation)
            .filter(Reference.dbxref_id.in_(ids)).all()}
    topics, statuses = defaultdict(set), defaultdict(set)
    if refs:
        for no, kind, value in (db.query(RefProperty.reference_no, RefProperty.property_type,
                                         RefProperty.property_value)
                                .filter(RefProperty.reference_no.in_(list(refs)),
                                        RefProperty.property_type.in_(("literature_topic", "curation_status")))
                                .all()):
            (topics if kind == "literature_topic" else statuses)[no].add((value or "").strip().lower())
    out = {}
    for no, r in refs.items():
        status = set()
        if PREPRINT_RE.search(r.citation or ""):
            status.add("preprint")
        if statuses[no] and not topics[no] - {TRIAGE_TOPIC}:
            status.add("triage")
        if status:
            out[r.dbxref_id] = status
    return out


def reference_topics(db: Session, dbxref_ids: list[str]) -> dict[str, list[str]]:
    """CGD reference ID -> its literature topics only (a locus page's paper topics also list curation statuses such
    as 'Basic, lit guide, GO, Pheno curation done')."""
    ids = sorted({i for i in dbxref_ids if i})[:900]
    if not ids:
        return {}
    rows = (db.query(Reference.dbxref_id, RefProperty.property_value)
            .join(RefProperty, RefProperty.reference_no == Reference.reference_no)
            .filter(Reference.dbxref_id.in_(ids), RefProperty.property_type == "literature_topic").all())
    out = defaultdict(set)
    for ref_id, value in rows:
        if value and value.strip().lower() != TRIAGE_TOPIC:
            out[ref_id].add(value.strip())
    return {k: sorted(v) for k, v in out.items()}


# SGD's opening essentiality clause ("SOK2/YMR016C is an essential gene in reference strain S288C;"), which can
# contradict the deletion phenotypes after it ("null mutants are viable")
SGD_ESSENTIAL_CLAUSE_RE = re.compile(r"^\s*(?:\S+ is an? )?(?:non-?)?essential gene in (?:the )?reference strain "
                                     r"S288C\s*[;.,]\s*", re.IGNORECASE)


def _sgd_phenotypes(paragraph: str) -> str:
    """SGD's phenotype summary without its opening essentiality clause."""
    text = SGD_ESSENTIAL_CLAUSE_RE.sub("", paragraph.strip())
    return text[:1].upper() + text[1:]


def sgd_gene_summary(identifier: str) -> Optional[dict]:
    """
    An S. cerevisiae gene from SGD (live, through CGD's cached SGD proxy): name, systematic name, SGDID, qualifier,
    SGD's description and phenotype summary, with CGD's /sc/locus page and SGD's own page. None when SGD has no such
    gene or cannot be reached.
    """
    from cgd.api.services import sgd_proxy_service
    try:
        data = json.loads(sgd_proxy_service.get_locus_data(identifier))
    except Exception as exc:  # SGD down or no such gene: the answer goes on without it
        logger.warning("chat: no SGD summary for %s: %s", identifier, exc)
        return None
    if not isinstance(data, dict) or not data.get("format_name"):
        return None
    systematic = data["format_name"]
    return {"gene": data.get("display_name") or systematic, "systematic_name": systematic,
            "sgdid": data.get("sgdid"), "qualifier": data.get("qualifier"),
            "description": (data.get("description") or "").strip(),
            "name_description": data.get("name_description"),
            "phenotypes": _sgd_phenotypes((data.get("phenotype_overview") or {}).get("paragraph") or ""),
            "link": f"/sc/locus/{systematic}",
            "sgd_link": f"https://www.yeastgenome.org/locus/{data.get('sgdid') or systematic}"}


def genes_without_sgd_ortholog(db: Session, organism: Optional[str] = None) -> dict:
    """ORFs of a species (haplotype A for C. albicans) with no S. cerevisiae ortholog in CGD's ortholog data (no SGD
    Gene ID cross-reference), most-studied first."""
    organism_no = _organism_no(organism)
    orfs = db.query(Feature.feature_no, Feature.feature_name, Feature.gene_name, Feature.headline).filter(
        Feature.organism_no == organism_no, Feature.feature_type == "ORF",
        ~func.upper(Feature.feature_name).like("ORF19.%"), ~func.upper(Feature.feature_name).like("ORF21.%"),
        ~Feature.feature_name.like("%\\_B", escape="\\"))
    with_sgd = (db.query(DbxrefFeat.feature_no).join(Dbxref, Dbxref.dbxref_no == DbxrefFeat.dbxref_no)
                .filter(Dbxref.source == "SGD"))
    total = orfs.count()
    rows = orfs.filter(~Feature.feature_no.in_(with_sgd)).all()
    papers = _paper_counts(db, [r.feature_no for r in rows])
    rows.sort(key=lambda r: (-papers.get(r.feature_no, 0), r.gene_name is None, r.gene_name or r.feature_name))
    organism_name = db.query(Organism.organism_name).filter(Organism.organism_no == organism_no).scalar()
    return {"organism": organism_name, "total_orfs": total,
            "genes": [{"feature_name": r.feature_name, "gene": r.gene_name, "description": r.headline or ""}
                      for r in rows]}


def genes_with_go_terms_named(db: Session, terms: tuple[str, ...], organism: Optional[str] = None) -> dict:
    """
    Genes annotated to any of the GO terms named (exact names), each with the terms it has: for questions a single
    GO term does not cover (iron acquisition: import, transport, high-affinity permease complex ...).
    """
    organism_no = _organism_no(organism)
    rows = (db.query(Feature.feature_name, Feature.gene_name, Feature.headline, Go.goid, Go.go_term)
            .join(GoAnnotation, GoAnnotation.feature_no == Feature.feature_no)
            .join(Go, Go.go_no == GoAnnotation.go_no)
            .filter(Feature.organism_no == organism_no, func.lower(Go.go_term).in_([t.lower() for t in terms]),
                    ~func.upper(Feature.feature_name).like("ORF19.%"))
            .distinct().all())
    genes: dict = {}
    found_terms: dict = {}
    for fn, gn, headline, goid, term in rows:
        g = genes.setdefault(fn, {"feature_name": fn, "gene": gn, "description": headline or "", "terms": []})
        if term not in g["terms"]:
            g["terms"].append(term)
        found_terms[term] = f"GO:{int(goid):07d}"
    ranked = sorted(genes.values(), key=lambda g: (-len(g["terms"]), g["gene"] is None, g["gene"] or g["feature_name"]))
    organism_name = db.query(Organism.organism_name).filter(Organism.organism_no == organism_no).scalar()
    for g in ranked:
        g["go_terms"] = "; ".join(g["terms"])
    return {"organism": organism_name, "genes": ranked, "terms": found_terms}


def phenotype_experiment_types(db: Session, observable: str, mutant_type: str = "null",
                               organism: Optional[str] = None) -> list[tuple[str, int]]:
    """For a phenotype (e.g. inviable null mutants), the experiment types recorded and how many genes each covers."""
    organism_no = _organism_no(organism)
    rows = (db.query(Phenotype.experiment_type, func.count(func.distinct(PhenoAnnotation.feature_no)))
            .join(PhenoAnnotation, PhenoAnnotation.phenotype_no == Phenotype.phenotype_no)
            .join(Feature, Feature.feature_no == PhenoAnnotation.feature_no)
            .filter(Feature.organism_no == organism_no, func.lower(Phenotype.observable) == observable.lower(),
                    func.lower(Phenotype.mutant_type) == mutant_type.lower())
            .group_by(Phenotype.experiment_type)
            .order_by(func.count(func.distinct(PhenoAnnotation.feature_no)).desc()).all())
    return [(kind or "not recorded", n) for kind, n in rows]


def protein_domains(db: Session, gene: str, organism: Optional[str] = None) -> dict:
    """A gene's protein length and InterPro domains (accession and name), from the same protein data as its Protein
    tab and the Gene List Workbench's domain enrichment (C. albicans unless another species is asked)."""
    from cgd.api.services import gene_list_service  # heavy imports, only for a domain question
    data = get_gene(db, gene, organism)
    if not isinstance(data, dict) or data.get("error") or not data:
        return _not_found(gene, organism)
    org = next((o for o in data if o.startswith("Candida albicans")), next(iter(data)))
    entry = data[org]
    name = entry.get("systematic_name")
    feature_no = db.query(Feature.feature_no).filter(Feature.feature_name == name).scalar() if name else None
    organism_no = db.query(Feature.organism_no).filter(Feature.feature_no == feature_no).scalar() if feature_no \
        else None
    if not feature_no or not organism_no:
        return _not_found(gene, organism)
    annotations, descriptions = gene_list_service._domain_rows(db, organism_no)
    accessions = sorted(annotations.get(feature_no) or [])
    label = entry.get("gene_name") or name
    return {"gene": label, "systematic_name": name, "organism": org,
            "protein_length": (entry.get("lengths") or {}).get("protein_aa"),
            "protein_tab": f"/locus/{name}?tab=protein",
            "domains": [{"accession": a, "name": descriptions.get(a, a),
                         "link": f"https://www.ebi.ac.uk/interpro/entry/InterPro/{a}/"} for a in accessions]}


def reference_labels(db: Session, dbxref_ids: list[str]) -> dict[str, str]:
    """CGD reference ID -> its short citation and PMID ("Morio et al. 2010, PMID 23216650")."""
    ids = sorted({i for i in dbxref_ids if i})
    if not ids:
        return {}
    rows = db.query(Reference.dbxref_id, Reference.citation, Reference.pubmed).filter(
        Reference.dbxref_id.in_(ids[:900])).all()
    return {r.dbxref_id: _short_citation(r.citation) + (f", PMID {r.pubmed}" if r.pubmed else "") for r in rows}


def _study_summary(st: dict, counts: dict) -> str:
    """
    One sentence per study with its numbers and its own definitions, so the model cannot pair one study's
    counts with another study's core-gene rule (definitions differ between studies).
    """
    isolates = st.get("isolate_count") or 0
    ref = st.get("reference_strain") or "reference"
    definition = st.get("core_definition")
    source = ", ".join(x for x in (_short_citation(st.get("citation")), f"{isolates:,} isolates") if x)
    head = f"{st.get('species')} ({source})"
    parts = []
    if st.get("section") == "pangenome":
        if counts.get("genes"):
            parts.append(f"{counts['genes']:,} genes in total")
        if counts.get("core") is not None:
            parts.append(f"{counts['core']:,} core genes" + (f", defined as {definition}" if definition else ""))
        if counts.get("accessory") is not None:
            parts.append(f"{counts['accessory']:,} accessory genes")
        if counts.get("not_in_reference"):
            parts.append(f"{counts['not_in_reference']:,} genes not in the {ref} reference genome")
        return f"{head} pangenome: " + "; ".join(parts) + "."
    if counts.get("with_stop_codons"):
        parts.append(f"{counts['with_stop_codons']:,} {ref} genes have a premature stop codon in at least one "
                     "isolate")
    if counts.get("duplicated") is not None:
        parts.append(f"copy number of {counts.get('genes', 0):,} genes or gene families; "
                     f"{counts['duplicated']:,} are duplicated in at least one isolate")
        if definition and counts.get("core") is not None:
            parts.append(f"{counts['core']:,} meet the study's presence rule ({definition})")
    return f"{head} strain variation: " + ("; ".join(parts) or "see the study page") + "."


def get_pangenome_studies(db: Session, organism: Optional[str] = None) -> dict:
    """Pangenome and strain-variation studies loaded in CGD: one summary sentence per study, title and page link."""
    all_studies = _as_dict(pangenome_service.list_studies(db)).get("studies") or []
    studies = all_studies
    if organism:
        studies = [st for st in studies if _pick_organisms({st.get("species") or "": 1}, organism)]
    if not studies:
        species = sorted({st.get("species") for st in all_studies if st.get("species")})
        return {"studies": [], "message": f"CGD has no pangenome or strain-variation study for {organism}. "
                                          f"Species with studies: {', '.join(species)}."}
    # The summary carries every number with its own definition (a strain-variation "core" is only that study's
    # presence rule), so the counts are not repeated as separate fields the model could mix up between studies
    out = []
    for st in studies:
        page = "/pangenome" if st.get("section") == "pangenome" else "/strain-variation"
        counts = {k: v for k, v in (st.get("counts") or {}).items() if v not in (None, 0)}
        out.append({"summary": _study_summary(st, counts), "title": st.get("title"),
                    "link": f"{page}/{st['study_id']}"})
    return {
        "note": "Each study defines core genes in its own way. Report a study's numbers and definition as given "
                "in its summary; do not convert them to percentages or combine studies.",
        "studies": out, "pangenome_page": "/pangenome", "strain_variation_page": "/strain-variation",
    }


def get_genome_versions(db: Session, organism: Optional[str] = None, limit: int = 6) -> dict:
    """Genome version history of one species' reference strain (default C. albicans): the latest releases plus
    every new sequence release (version ending m01-r01), where assembly changes are recorded."""
    sources = _as_dict(genome_version_service.get_genome_version_config(db)).get("seq_sources") or []
    wanted = (organism or "albicans").lower()
    source = next((src for src in sources
                   if any(w in src["seq_source"].lower() for w in wanted.replace(".", " ").split() if len(w) > 3)),
                  None)
    if source is None:
        return {"error": f"No genome version history for {organism}.",
                "available": [src.get("display_name") for src in sources]}
    d = _as_dict(genome_version_service.get_genome_version_history(db, source["seq_source"], page=1, page_size=100))
    versions = d.get("versions") or []
    latest = versions[:max(1, min(limit, 15))]
    sequence_releases = [v for v in versions[len(latest):] if (v.get("genome_version") or "").endswith("m01-r01")]

    def row(v):
        return {"version": v.get("genome_version"), "current": v.get("is_current"),
                "date": str(v.get("date_created") or "")[:10], "description": v.get("description")}

    return {
        "strain": d.get("strain_display_name"), "total_versions": d.get("total_count"),
        "latest": [row(v) for v in latest],
        "earlier_sequence_releases": [row(v) for v in sequence_releases],
        "link": "/genome-version-history",
    }


HELP_STOPWORDS = frozenset(
    "a an and are as at be by can cgd do does for from how i in is it of on or the this to use what when where "
    "which who why with you your candida".split())
WORD_RE = re.compile(r"[a-z0-9]+")
_help_cache: dict = {"key": None, "sections": [], "idf": {}}


def _words(text: str) -> list[str]:
    return [w for w in WORD_RE.findall(text.lower()) if len(w) > 1 and w not in HELP_STOPWORDS]


def _help_sections() -> tuple[list[dict], dict]:
    """The help index written by the frontend build, reloaded when the file changes."""
    path = settings.help_index_path
    try:
        key = (path, os.path.getmtime(path))
    except OSError:
        return [], {}
    if _help_cache["key"] != key:
        with open(path, encoding="utf-8") as fh:
            sections = json.load(fh).get("sections", [])
        doc_freq: Counter = Counter()
        for sec in sections:
            sec["_title_words"] = set(_words(f"{sec.get('title', '')} {sec.get('section', '')}"))
            sec["_words"] = Counter(_words(sec.get("text", "")))
            doc_freq.update(set(sec["_words"]) | sec["_title_words"])
        n = len(sections) or 1
        _help_cache.update(key=key, sections=sections,
                           idf={w: math.log(1 + n / df) for w, df in doc_freq.items()})
    return _help_cache["sections"], _help_cache["idf"]


# CGD tool pages the help index does not cover (it indexes their help pages)
TOOL_PAGES = {"/go-term-finder": "GO Term Finder", "/go-slim-mapper": "GO Slim Mapper", "/blast": "BLAST",
              "/patmatch": "PatMatch", "/gene-list-workbench": "Gene List Workbench", "/webprimer": "WebPrimer",
              "/restriction-mapper": "Restriction Mapper", "/seq-tools": "Gene/Sequence Resources",
              "/batch-download": "Batch Download", "/crispr": "CRISPR Guide RNA Designer",
              "/synteny-browser": "Synteny Browser", "/ortholog-converter": "Ortholog Converter",
              "/download": "Download Data"}


def existing_systematic_names(db: Session, names: list[str]) -> set[str]:
    """The given systematic names (lowercase) that are real CGD features or their aliases (orf19 names)."""
    wanted = sorted({n.upper() for n in names if n})[:200]
    if not wanted:
        return set()
    found = {n.lower() for (n,) in db.query(Feature.feature_name).filter(func.upper(Feature.feature_name).in_(wanted))}
    found |= {n.lower() for (n,) in db.query(Alias.alias_name).filter(func.upper(Alias.alias_name).in_(wanted))}
    return found


def site_pages() -> dict[str, str]:
    """Path -> title of every CGD page in the help index (help pages and tool pages such as /ortholog-converter)."""
    sections, _ = _help_sections()
    pages: dict[str, str] = dict(TOOL_PAGES)
    for sec in sections:
        if sec.get("path") and sec.get("title"):
            if sec["path"] not in TOOL_PAGES:
                pages.setdefault(sec["path"], re.sub(r"^CGD Help:\s*", "", sec["title"]))
    return pages


# Mutant phenotypes: words in a question that give the direction of the change, and the qualifiers they mean
PHENOTYPE_QUALIFIERS = (("absent", r"\b(?:absent|abolish\w*|loss|lost|lack\w*|no)\b"),
                        ("decreased", r"\b(?:decreas\w*|reduc\w*|less|lower\w*|attenuat\w*|impair\w*|"
                                      r"defect\w*|weaker|sensitiv\w*)\b"),
                        ("increased", r"\b(?:increas\w*|enhanc\w*|more|higher|hyper\w*|elevat\w*)\b"),
                        ("abnormal", r"\b(?:abnormal\w*|alter\w*|aberrant)\b"))
MUTANT_TYPES = ("null", "overexpression", "reduction of function", "conditional", "gain of function",
                "repressible", "dominant negative", "misexpression", "activation", "unspecified")


def phenotype_terms(db: Session, question: str, organism: Optional[str] = None) -> Optional[dict]:
    """
    The phenotype a question asks about, as genes_with_phenotype arguments: the longest observable named in it
    (all its words, in any form), a direction (decreased, increased, absent, abnormal) and the mutant type
    (null unless the question names another). None when the question names no observable.
    """
    organism_no = _organism_no(organism)
    if organism_no is None:
        return None
    observables = [o for (o,) in db.query(func.lower(Phenotype.observable)).distinct()
                   .join(PhenoAnnotation, PhenoAnnotation.phenotype_no == Phenotype.phenotype_no)
                   .join(Feature, Feature.feature_no == PhenoAnnotation.feature_no)
                   .filter(Feature.organism_no == organism_no).all() if o]
    asked = question.lower()
    chemical = chemical_in(db, question) if re.search(r"resist|sensitiv|susceptib|toleran", asked) else None
    if chemical:
        # "decrease resistance to fluconazole", "sensitive to caspofungin": resistance to chemicals + the chemical
        sensitive = re.search(r"\b(?:hyper)?sensitiv\w*|\bsusceptib\w*", asked)
        qualifier = "decreased" if sensitive else next(
            (q for q, pattern in PHENOTYPE_QUALIFIERS if re.search(pattern, asked)), None)
        mutant = next((m for m in MUTANT_TYPES[1:] if m in asked), "null")
        return {"observable": "resistance to chemicals", "chemical": chemical, "qualifier": qualifier,
                "mutant_type": mutant, **({"organism": organism} if organism else {})}
    named = [o for o in observables
             if all(_stem(w) in asked for w in re.findall(r"[a-z0-9]+", o) if len(w) > 2)
             and re.findall(r"[a-z0-9]{3,}", o)]
    if not named:
        return None
    observable = max(named, key=lambda o: (len(re.findall(r"[a-z0-9]{3,}", o)), len(o)))
    qualifier = next((q for q, pattern in PHENOTYPE_QUALIFIERS if re.search(pattern, asked)), None)
    mutant = next((m for m in MUTANT_TYPES[1:] if m in asked), "null")
    return {"observable": observable, "qualifier": qualifier, "mutant_type": mutant,
            **({"organism": organism} if organism else {})}


CHEMICAL_PROPERTY_TYPES = ("chebi_ontology", "Chemical_pending")
_chemical_names: dict = {}


def chemical_names(db: Session) -> set[str]:
    """The chemicals CGD's phenotype annotations name (fluconazole, caspofungin, ...), lower case; cached."""
    if not _chemical_names or time.time() - _chemical_names["at"] > 3600:
        values = [v for (v,) in db.query(ExptProperty.property_value).distinct()
                  .filter(ExptProperty.property_type.in_(CHEMICAL_PROPERTY_TYPES)).all() if v and len(v) > 2]
        _chemical_names.update({"names": {v.lower() for v in values},
                                "shown": {v.lower(): v for v in values}, "at": time.time()})
    return _chemical_names["names"]


def chemical_label(db: Session, chemical: str) -> str:
    """A chemical as CGD's annotations write it ("amphotericin B", not the lower-case form used for matching)."""
    chemical_names(db)
    return _chemical_names.get("shown", {}).get(chemical.lower(), chemical)


def chemical_in(db: Session, text: str) -> Optional[str]:
    """The longest chemical from CGD's phenotype annotations named in ``text`` (as whole words)."""
    lowered = text.lower()
    found = [c for c in chemical_names(db) if re.search(rf"(?<![\w-]){re.escape(c)}(?![\w-])", lowered)]
    return max(found, key=len) if found else None


def genes_with_phenotype(db: Session, observable: str, qualifier: Optional[str] = None,
                         mutant_type: str = "null", organism: Optional[str] = None, limit: int = 15,
                         chemical: Optional[str] = None) -> dict:
    """
    Genes of one species with a curated mutant phenotype (default C. albicans null mutants): e.g. observable
    'virulence', qualifier 'decreased'; for drugs, observable 'resistance to chemicals' and the ``chemical``
    (fluconazole). Most annotations first, then the most-studied.
    """
    organism_no = _organism_no(organism)
    if organism_no is None:
        return {"error": f"Unknown organism {organism}."}
    observable = (observable or "").strip().lower()
    mutant_type = (mutant_type or "null").strip().lower()
    if not observable:
        return {"error": "Give an observable, e.g. virulence, hyphal growth or resistance to chemicals."}
    # The model's mutant wording ("deletion", "knockout") is CGD's "null"
    if mutant_type in ("deletion", "deletions", "knockout", "knock-out", "null mutant", "homozygous null"):
        mutant_type = "null"
    # "resistance to fluconazole", "fluconazole resistance", "sensitivity to caspofungin": CGD records the drug as
    # the chemical of "resistance to chemicals" (sensitivity is decreased resistance)
    named = (re.fullmatch(r"(?:resistance|sensitivity|susceptibility|tolerance) to (.+)", observable)
             or re.fullmatch(r"(.+?) (?:resistance|sensitivity|susceptibility|tolerance)", observable))
    known = named.group(1) in chemical_names(db) if named else False
    if named and named.group(1) not in ("chemicals", "chemical") and (known or chemical):
        if known:
            chemical = chemical or named.group(1)
        if re.search(r"sensitiv|susceptib", observable) and not qualifier:
            qualifier = "decreased"
        observable = "resistance to chemicals"
    elif chemical and observable not in ("resistance to chemicals",):
        observable = "resistance to chemicals"
    chemical = (chemical or "").strip().lower() or None
    query = (db.query(PhenoAnnotation.feature_no, func.count(func.distinct(PhenoAnnotation.pheno_annotation_no)))
             .join(Phenotype, Phenotype.phenotype_no == PhenoAnnotation.phenotype_no)
             .join(Feature, Feature.feature_no == PhenoAnnotation.feature_no)
             .filter(Feature.organism_no == organism_no, func.lower(Phenotype.observable) == observable,
                     func.lower(Phenotype.mutant_type) == mutant_type))
    if chemical:
        query = (query.join(ExptExptprop, ExptExptprop.experiment_no == PhenoAnnotation.experiment_no)
                 .join(ExptProperty, ExptProperty.expt_property_no == ExptExptprop.expt_property_no)
                 .filter(ExptProperty.property_type.in_(CHEMICAL_PROPERTY_TYPES),
                         func.lower(ExptProperty.property_value) == chemical))
    if qualifier:
        query = query.filter(func.lower(Phenotype.qualifier) == qualifier.strip().lower())
    else:
        # No direction asked: mutants that show a change, not those reported normal (no effect)
        query = query.filter(or_(Phenotype.qualifier.is_(None), func.lower(Phenotype.qualifier) != "normal"))
    counts = dict(query.group_by(PhenoAnnotation.feature_no).all())
    organism_name = db.query(Organism.organism_name).filter(Organism.organism_no == organism_no).scalar()
    species = " ".join((organism_name or "").split()[:2])
    shown_observable = f"resistance to {chemical_label(db, chemical)}" if chemical else observable
    if observable in ("inviable", "viable") and not qualifier:
        change = f"are {observable}"  # no direction: "null mutants are inviable"
    else:
        change = (f"{qualifier.lower()} {shown_observable}" if qualifier
                  else f"altered {shown_observable} (decreased, increased, absent or abnormal)")
    if not counts:
        return {"organism": organism_name, "gene_count": 0,
                "message": f"No {species} {mutant_type} mutants with {change} in CGD's phenotype annotations."}
    nos = list(counts)
    features = {}
    for i in range(0, len(nos), 900):  # Oracle allows at most 1000 items in an IN list
        chunk = (db.query(Feature.feature_no, Feature.feature_name, Feature.gene_name, Feature.headline)
                 .filter(Feature.feature_no.in_(nos[i:i + 900])).all())
        features.update({f.feature_no: f for f in chunk})
    papers = _paper_counts(db, list(features))
    ranked = sorted(features.values(), key=lambda f: (-counts[f.feature_no], -papers.get(f.feature_no, 0),
                                                      f.gene_name is None, f.gene_name or "", f.feature_name))
    total = len(counts)
    mutants = f"{mutant_type} mutant" if total == 1 else f"{mutant_type} mutants"
    verb = "" if change.startswith("are ") else "show "
    opening = (f"*{species}* has {total:,} genes whose {mutants} {verb}{change} in CGD's curated phenotype "
               f"annotations.")
    intro = "Examples, those with the most phenotype annotations and CGD papers first:"
    title = f"Genes whose {mutant_type} mutants {'' if change.startswith('are ') else 'show '}{change}"
    table = _gene_table(db, title, organism_name,
                        [{"feature_name": f.feature_name, "gene": f.gene_name, "description": f.headline or "",
                          "annotations": counts[f.feature_no]} for f in ranked],
                        [("annotations", "Annotations")])
    if table:
        table.update({"opening": opening, "examples_intro": intro, "examples": [
            f"- [{f.gene_name or f.feature_name}](/locus/{f.feature_name})"
            + (f" ({f.feature_name})" if f.gene_name else "")
            + (f" - {_brief(f.headline, EXAMPLE_DESCRIPTION_CHARS)}" if f.headline else "")
            for f in ranked[:EXAMPLE_GENES]]})
    return _with_tables(_fit_genes({
        "organism": organism_name, "observable": observable, "qualifier": qualifier, "mutant_type": mutant_type,
        **({"chemical": chemical} if chemical else {}), "gene_count": total, "opening": opening,
        "examples_intro": intro,
        "search": "Curated mutant phenotype annotations; a gene may have other phenotypes for the same observable "
                  "under other conditions.",
        "genes": [{"gene": f.gene_name or f.feature_name, "systematic_name": f.feature_name,
                   "description": _brief(f.headline), "link": f"/locus/{f.feature_name}",
                   "annotations": counts[f.feature_no], "papers": papers.get(f.feature_no, 0)}
                  for f in _for_model(ranked, limit)],
    }), [table])


def search_help(db: Session, query: str, limit: int = 4) -> dict:
    """Search the text of CGD's help and information pages (how to use CGD, its tools, downloads, policies)."""
    sections, idf = _help_sections()
    if not sections:
        return {"error": "The help page index is not available on this server."}
    words = _words(query)
    if not words:
        return {"error": "Give a few words describing what you are looking for."}
    scored = []
    for sec in sections:
        score = 0.0
        for w in set(words):
            tf = sec["_words"].get(w, 0)
            score += idf.get(w, 0) * (3 * (w in sec["_title_words"]) + (tf and 1 + math.log(tf)))
        if score:
            scored.append((score, sec))
    scored.sort(key=lambda x: -x[0])
    results = []
    seen = set()
    for score, sec in scored:
        link = f"{sec['path']}#{sec['anchor']}" if sec.get("anchor") else sec["path"]
        if link in seen:
            continue
        seen.add(link)
        results.append({"page": sec.get("title"), "section": sec.get("section") or None, "link": link,
                        "text": sec.get("text", "")[:900]})
        if len(results) >= max(1, min(limit, 6)):
            break
    if not results:
        return {"query": query, "results": [], "message": "No help page matches."}
    return {"query": query, "results": results}


# Parameter and tool descriptions are sent with every model call, so they are kept short
GENE_ARG = {"type": "string", "description": "Gene or systematic name, e.g. ALS3"}
ORGANISM_ARG = {"type": "string", "description": "Species, e.g. auris; omit for all"}
SPECIES_ARG = {"type": "string", "description": "Species, e.g. auris; default albicans"}

TOOLS: dict[str, tuple[Callable, dict]] = {
    "search_cgd": (search_cgd, {
        "description": "Search CGD genes, GO terms, phenotypes and papers; also for unrecognized gene names.",
        "parameters": {"type": "object", "properties": {"query": {"type": "string"}, "organism": ORGANISM_ARG},
                       "required": ["query"]},
    }),
    "find_genes": (find_genes, {
        "description": "Genes of one species whose description has these words, best matches first. Use "
                       "specific words (e.g. 'azole resistance transporter', 'adhesin'); reword if unrelated.",
        "parameters": {"type": "object", "properties": {
            "keywords": {"type": "string", "description": "Up to five words"}, "organism": SPECIES_ARG},
            "required": ["keywords"]},
    }),
    "genes_with_go_term": (genes_with_go_term, {
        "description": "Genes of one species annotated to a GO term or its child terms (GO ID from search_cgd).",
        "parameters": {"type": "object", "properties": {
            "goid": {"type": "string", "description": "e.g. GO:0042493"}, "organism": SPECIES_ARG},
            "required": ["goid"]},
    }),
    "get_coexpressed_genes": (get_coexpressed_genes, {
        "description": "Genes most co-expressed with a gene across CGD's RNA-seq studies (SPELL-like score). "
                       "For 'which genes are co-expressed with X' questions.",
        "parameters": {"type": "object", "properties": {"gene": GENE_ARG, "organism": ORGANISM_ARG},
                       "required": ["gene"]},
    }),
    "get_conserved_synteny": (get_conserved_synteny, {
        "description": "Conserved synteny around a gene: which of its neighboring genes have orthologs next to its "
                       "ortholog in each other CGD species (the Synteny Browser's data).",
        "parameters": {"type": "object", "properties": {"gene": GENE_ARG}, "required": ["gene"]},
    }),
    "literature_topics_for_term": (literature_topics_for_term, {
        "description": "CGD literature topics tagged most often on papers whose title mentions a term (a chemical, "
                       "process or condition, e.g. fluconazole).",
        "parameters": {"type": "object", "properties": {"term": {"type": "string"}}, "required": ["term"]},
    }),
    "genes_with_phenotype": (genes_with_phenotype, {
        "description": "Genes whose mutants show a phenotype in CGD's curated phenotype data, e.g. observable "
                       "'virulence' qualifier 'decreased' (default null mutants). For 'which genes, when deleted "
                       "or mutated, ...' questions.",
        "parameters": {"type": "object", "properties": {
            "observable": {"type": "string", "description": "e.g. virulence, hyphal growth, biofilm formation"},
            "qualifier": {"type": "string", "description": "decreased, increased, absent or abnormal"},
            "mutant_type": {"type": "string", "description": "null (default), overexpression, conditional..."},
            "chemical": {"type": "string", "description": "for observable 'resistance to chemicals': the drug or "
                                                          "chemical tested, e.g. fluconazole"},
            "organism": SPECIES_ARG},
            "required": ["observable"]},
    }),
    "search_help": (search_help, {
        "description": "CGD help pages: using CGD and its tools (BLAST, GO Term Finder, JBrowse...), downloads, "
                       "species and strains, nomenclature, citing CGD. For any 'how do I' question about CGD.",
        "parameters": {"type": "object", "properties": {
            "query": {"type": "string", "description": "A few keywords"}},
            "required": ["query"]},
    }),
    "get_pangenome_studies": (get_pangenome_studies, {
        "description": "Pangenome and strain-variation studies (C. auris, C. glabrata, C. parapsilosis): "
                       "isolates, core/accessory genes, copy number, stop codons. Quote each study's summary.",
        "parameters": {"type": "object", "properties": {"organism": ORGANISM_ARG}},
    }),
    "get_genome_versions": (get_genome_versions, {
        "description": "Genome assembly and annotation versions of a species: names, dates, what changed.",
        "parameters": {"type": "object", "properties": {"organism": SPECIES_ARG}},
    }),
    "get_gene": (get_gene, {
        "description": "Gene summary: names, description, aliases, orthologs, chromosome location and "
                       "coordinates, sequence lengths and FASTA links.",
        "parameters": {"type": "object", "properties": {"gene": GENE_ARG, "organism": ORGANISM_ARG},
                       "required": ["gene"]},
    }),
    "get_go_annotations": (get_go_annotations, {
        "description": "GO annotations of a gene with evidence codes.",
        "parameters": {"type": "object", "properties": {
            "gene": GENE_ARG, "organism": ORGANISM_ARG,
            "aspect": {"type": "string", "enum": ["process", "function", "component"]}},
            "required": ["gene"]},
    }),
    "get_phenotypes": (get_phenotypes, {
        "description": "Mutant phenotypes of a gene.",
        "parameters": {"type": "object", "properties": {"gene": GENE_ARG, "organism": ORGANISM_ARG},
                       "required": ["gene"]},
    }),
    "get_references": (get_references, {
        "description": "Papers about a gene: count, topics, recent citations.",
        "parameters": {"type": "object", "properties": {
            "gene": GENE_ARG, "organism": ORGANISM_ARG,
            "limit": {"type": "integer", "description": "Recent papers to list (max 25)"}},
            "required": ["gene"]},
    }),
    "get_interactions": (get_interactions, {
        "description": "Physical and genetic interaction partners of a gene.",
        "parameters": {"type": "object", "properties": {"gene": GENE_ARG, "organism": ORGANISM_ARG},
                       "required": ["gene"]},
    }),
    "get_regulation": (get_regulation, {
        "description": "Transcription factors regulating a gene, and its targets if it is a TF.",
        "parameters": {"type": "object", "properties": {"gene": GENE_ARG, "organism": ORGANISM_ARG},
                       "required": ["gene"]},
    }),
    "get_orthologs": (get_orthologs, {
        "description": "Orthologs in other Candida species and S. cerevisiae.",
        "parameters": {"type": "object", "properties": {"gene": GENE_ARG, "organism": ORGANISM_ARG},
                       "required": ["gene"]},
    }),
    "get_go_term": (get_go_term, {
        "description": "A GO term's name, definition and annotated gene count.",
        "parameters": {"type": "object", "properties": {"goid": {"type": "string", "description": "e.g. GO:0044010"}},
                       "required": ["goid"]},
    }),
}


# Per-gene lookups: (label after the gene name, result field holding the matching locus-page tab)
GENE_SOURCES = {
    "get_gene": ("gene summary", "link"), "get_go_annotations": ("GO annotations", "go_page"),
    "get_phenotypes": ("phenotypes", "phenotype_page"), "get_references": ("references", "literature_page"),
    "get_interactions": ("interactions", "interaction_page"), "get_regulation": ("regulation", "regulation_page"),
    "get_orthologs": ("orthologs", "homology_page"),
}
SEARCH_SOURCES = {"search_cgd": "CGD search", "find_genes": "gene description search",
                  "search_help": "CGD help pages"}


def _species(organism: str) -> str:
    """'Candida albicans SC5314' -> 'C. albicans'."""
    words = organism.split()
    return f"{words[0][0]}. {words[1]}" if len(words) > 1 else organism


def sources(name: str, arguments: dict, result: str) -> list[dict]:
    """
    The CGD pages behind one lookup, as {label, link} for the answer's source line (link None for searches).
    Built from the lookup's own result, so every link is one the lookup returned.
    """
    try:
        data = json.loads(result)
    except ValueError:  # a result cut at MAX_RESULT_CHARS: its page links are still in the text
        if name in SEARCH_SOURCES:  # a search is a source whatever its result's length
            query = arguments.get("query") or arguments.get("keywords") or ""
            return [{"label": f"{SEARCH_SOURCES[name]}: {query}" if query else SEARCH_SOURCES[name], "link": None}]
        if name not in GENE_SOURCES:
            return []
        label, field = GENE_SOURCES[name]
        gene = str(arguments.get("gene", "")).upper()
        links = dict.fromkeys(re.findall(rf'"{field}": "(/[^"]+)"', result))
        return [{"label": f"{gene} {label}", "link": link} for link in links]
    if not isinstance(data, dict) or data.get("error") or data.get("found") is False:
        return []
    if name == "find_genes" and data.get("goid"):  # a description search answered by a GO term's gene list
        name = "genes_with_go_term"
    if name in SEARCH_SOURCES:
        query = arguments.get("query") or arguments.get("keywords") or ""
        return [{"label": f"{SEARCH_SOURCES[name]}: {query}" if query else SEARCH_SOURCES[name], "link": None}]
    if name in GENE_SOURCES:
        label, field = GENE_SOURCES[name]
        per_organism = {org: d for org, d in data.items() if isinstance(d, dict) and d.get(field)}
        out = []
        for org, d in per_organism.items():
            gene = d.get("gene_name") or d.get("systematic_name") or str(arguments.get("gene", "")).upper()
            species = f"{_species(org)} " if len(per_organism) > 1 else ""
            text = f"{species}{gene} {label}"
            if name == "get_references":
                text += f" ({d.get('reference_count', 0):,} papers)"
            out.append({"label": text, "link": d[field]})
            if name == "get_gene" and d.get("description_reference_count"):
                n = d["description_reference_count"]
                out.append({"label": f"{species}{gene} description references ({n} paper{'s' if n != 1 else ''})",
                            "link": d.get("literature_page")})
        return out
    goid = data.get("goid") or arguments.get("goid") or ""
    pages = {
        "get_go_term": (f"GO term {goid}", data.get("link")),
        "genes_with_go_term": (f"genes annotated to {goid}", data.get("link")),
        "get_coexpressed_genes": (f"co-expressed genes: {data.get('gene') or ''}", None),
        "get_conserved_synteny": (f"{data.get('gene') or ''} synteny", data.get("synteny_browser")),
        "genes_with_phenotype": (" ".join(["genes whose mutants show", data.get("qualifier") or "",
                                           data.get("observable") or ""]).replace("  ", " "), None),
        "get_pangenome_studies": ("pangenome studies", data.get("pangenome_page")),
        "get_genome_versions": ("genome version history", data.get("link")),
    }
    if name == "genes_with_phenotype" and not data.get("gene_count"):  # nothing found: not a source
        return []
    return [{"label": pages[name][0], "link": pages[name][1]}] if name in pages else []


def tool_schemas() -> list[dict]:
    """Tool definitions in the OpenAI-compatible function-calling format."""
    return [{"type": "function", "function": {"name": name, **spec}} for name, (_, spec) in TOOLS.items()]


def run_tool(db: Session, name: str, arguments: dict) -> str:
    """Run one tool and return its result as JSON text, trimmed to MAX_RESULT_CHARS."""
    return run_tool_with_tables(db, name, arguments)[0]


# Arguments the server adds to a lookup that the model is not offered
SERVER_ARGUMENTS = {"find_genes": {"transcription_factors"}}


def run_tool_with_tables(db: Session, name: str, arguments: dict) -> tuple[str, list[dict]]:
    """Run one tool: its result as JSON text for the model, and the gene tables it made for the page."""
    if name not in TOOLS:
        return json.dumps({"error": f"Unknown tool {name}"}), []
    func, spec = TOOLS[name]
    allowed = set(spec["parameters"]["properties"]) | SERVER_ARGUMENTS.get(name, set())
    kwargs = {k: v for k, v in (arguments or {}).items() if k in allowed and v not in (None, "")}
    cache_key = (name, json.dumps(kwargs, sort_keys=True, default=str).lower())
    cached = tool_cache.get(cache_key)
    if cached is not None:
        return cached
    try:
        result = func(db, **kwargs)
    except TypeError as exc:
        return json.dumps({"error": f"Bad arguments for {name}: {exc}"}), []
    except Exception as exc:  # a failed lookup must not end the conversation
        logger.exception("chat tool %s failed", name)
        return json.dumps({"error": f"{name} failed: {exc.__class__.__name__}"}), []
    tables = result.pop("_tables", []) if isinstance(result, dict) else []
    text = json.dumps(result, default=str)
    if len(text) > MAX_RESULT_CHARS:
        text = text[:MAX_RESULT_CHARS] + '..." [truncated]'
    tool_cache.set(cache_key, (text, tables), TOOL_CACHE_SECONDS)
    return text, tables
