#!/usr/bin/env python3
"""
Validation test: find CGD genes in PMC full text and compare them with the
genes curators already linked to the same papers in the Lit Guide.

Read-only on the database. Steps:
1. Sample references (2012-2024) that curators linked to 1-30 genes.
2. Fetch open-access full text: NCBI BioC API, Europe PMC JATS XML fallback.
   Raw passages are cached in <out>/fulltext_cache.jsonl.gz for re-scoring.
3. Match CGD gene names, aliases and systematic names (NAME, Name, Namep,
   als3, CaAls3 ...) per section.
4. Decide the paper's species: the title wins; else the abstract; else the
   body. A gene name is assigned only to a feature of that species, unless a
   species prefix (CaAls3, CgPdr1) says otherwise.
5. Score each gene by section-weighted mentions and report recall/precision
   for title-only, title+abstract, full text and scored full text.

With --review-dir, also writes <review-dir>/suggestions.json, the review set
shown on the curation Gene Suggestions page (/curation/gene-suggestions).

Usage:
    python gene_fulltext_test.py --out /data/gene_fulltext_test --n 200
    python gene_fulltext_test.py --out /data/gene_fulltext_test --rescore
    python gene_fulltext_test.py --out /data/gene_fulltext_test/run200 --rescore \\
        --review-dir /data/gene_suggestions/fulltext_validation_200
"""
from __future__ import annotations

import argparse
import gzip
import json
import logging
import math
import random
import re
import time
import xml.etree.ElementTree as ET
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from pathlib import Path

import requests
from openpyxl import Workbook
from openpyxl.styles import Font
from sqlalchemy import text

from cgd.db.engine import SessionLocal

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)

S = "MULTI"
BIOC_URL = "https://www.ncbi.nlm.nih.gov/research/bionlp/RESTful/pmcoa.cgi/BioC_json/{}/unicode"
EPMC_XML_URL = "https://www.ebi.ac.uk/europepmc/webservices/rest/{}/fullTextXML"
IDCONV_URL = "https://www.ncbi.nlm.nih.gov/pmc/utils/idconv/v1.0/"
HEADERS = {"User-Agent": "CGD gene-fulltext validation (candidagenome.org)"}

SPECIES_BY_ORGANISM = {3: "albicans", 5: "glabrata", 7: "parapsilosis", 9: "dubliniensis",
                       11: "auris", 12: "tropicalis"}
SPECIES_RE = {
    "albicans": re.compile(r"\b(?:Candida|C\.)\s*albicans\b"),
    "glabrata": re.compile(r"\b(?:Candida|C\.|Nakaseomyces|N\.|Torulopsis|T\.)\s*glabrat(?:a|us)\b"),
    "parapsilosis": re.compile(r"\b(?:Candida|C\.)\s*parapsilosis\b"),
    "dubliniensis": re.compile(r"\b(?:Candida|C\.)\s*dubliniensis\b"),
    "auris": re.compile(r"\b(?:Candida|C\.|Candidozyma|Cz\.)\s*auris\b"),
    "tropicalis": re.compile(r"\b(?:Candida|C\.)\s*tropicalis\b"),
}
# Species-prefixed gene forms used in Candida papers (CaCdr1, CgPdr1p, ...)
PREFIX_SPECIES = {"Ca": "albicans", "Cg": "glabrata", "Cp": "parapsilosis", "Cd": "dubliniensis",
                  "Ct": "tropicalis"}

# Section groups and their weight in the score
WEIGHTS = {"TITLE": 5.0, "ABSTRACT": 3.0, "RESULTS": 1.0, "FIG": 1.0, "TABLE": 0.5, "DISCUSS": 0.7,
           "INTRO": 0.4, "METHODS": 0.15, "SUPPL": 0.3, "OTHER": 0.3}
SECTION_ORDER = ["TITLE", "ABSTRACT", "RESULTS", "FIG", "TABLE", "DISCUSS", "INTRO", "METHODS", "SUPPL",
                 "OTHER"]
BIOC_SECTIONS = {"TITLE": "TITLE", "ABSTRACT": "ABSTRACT", "KEYWORD": "ABSTRACT", "RESULTS": "RESULTS",
                 "FIG": "FIG", "TABLE": "TABLE", "DISCUSS": "DISCUSS", "CONCL": "DISCUSS", "INTRO": "INTRO",
                 "METHODS": "METHODS", "SUPPL": "SUPPL", "APPENDIX": "SUPPL", "CASE": "RESULTS"}
SKIP_SECTIONS = {"REF", "ACK_FUND", "AUTH_CONT", "COMP_INT", "ABBR", "REVIEW_INFO"}
# Gene-like tokens: letters/digits joined by "." or "_" (orf19.2823, C1_02640W_A); "-" and "Δ" split
TOKEN_RE = re.compile(r"[A-Za-z][A-Za-z0-9α]*(?:[._][A-Za-z0-9α]+)*")
# Mating-type locus genes: CGD stores PAPALPHA / MTLA1, papers write PAPα / MTLa1
MTL_ALPHA_RE = re.compile(r"^(MTL|PAP|PIK|OBP)ALPHA(\d*)$")
MTL_A_RE = re.compile(r"^(MTL|PAP|PIK|OBP)A(\d*)$")
SYMBOL_RE = re.compile(r"^[A-Za-z]{2,5}\d+[A-Za-z]?$")
# rDNA spacers: every species has an ITS1/ITS2 feature, and papers that name several species would get
# one per species. Curators link the main species' feature only, so these go to the paper's main species.
MAIN_SPECIES_ONLY = {"ITS1", "ITS2"}
THRESHOLDS = [0.5, 1, 1.5, 2, 3, 4, 5, 6, 8, 10]


# ---------------------------------------------------------------- catalog

@dataclass
class Catalog:
    features: dict[int, dict]                      # feature_no -> {name, gene, species}
    variants: dict[str, set]                       # text form -> {(feature_no, match_type, prefix_species)}
    systematic: dict[str, int]                     # upper systematic name -> feature_no
    twins: dict[int, int]                          # A21 feature_no -> A22 feature_no


def load_catalog(session) -> Catalog:
    twins = dict(session.execute(text(f"""
        SELECT child_feature_no, parent_feature_no FROM {S}.feat_relationship
        WHERE relationship_type = 'Assembly 21 Primary Allele' AND rank = 3""")).fetchall())
    retired = {r[0] for r in session.execute(text(f"""
        SELECT feature_no FROM {S}.feat_property WHERE property_type = 'feature_qualifier'
        AND property_value IN ('Deleted', 'Deleted from Assembly 20', 'Deleted from Assembly 21')"""))}
    types = [r[0] for r in session.execute(text(f"""
        SELECT DISTINCT f.feature_type FROM {S}.feature f JOIN {S}.refprop_feat rf
        ON rf.feature_no = f.feature_no"""))]
    types = [t for t in types if t not in ("allele", "not in systematic sequence")]
    logger.info("feature types linked in the Lit Guide: %s", types)
    rows = session.execute(text(f"""
        SELECT feature_no, feature_name, gene_name, organism_no FROM {S}.feature
        WHERE feature_type IN ({",".join(f"'{t}'" for t in types)})""")).fetchall()

    features: dict[int, dict] = {}
    raw = []
    for feature_no, name, gene, organism_no in rows:
        species = SPECIES_BY_ORGANISM.get(organism_no)
        if not species:
            continue
        canonical = twins.get(feature_no, feature_no)
        if feature_no in retired and canonical == feature_no:
            continue
        raw.append((feature_no, canonical, name, gene, species))
        if canonical == feature_no:
            features[feature_no] = {"name": name, "gene": gene, "species": species}
    features_by_no = {r[0]: r for r in raw}

    variants: dict[str, set] = defaultdict(set)
    systematic: dict[str, int] = {}

    def add_symbol(symbol: str, feature_no: int, species: str, match_type: str) -> None:
        if not symbol or len(symbol) < 3:
            return
        cap = symbol[0].upper() + symbol[1:].lower()
        forms = {symbol, symbol.upper(), cap, cap + "p", symbol.upper() + "p"}
        for rx, letter in ((MTL_ALPHA_RE, "α"), (MTL_A_RE, "a")):
            m = rx.match(symbol.upper())
            if m:
                locus = m.group(1)
                forms |= {locus + letter + m.group(2), locus[0] + locus[1:].lower() + letter + m.group(2)}
        if any(ch.isdigit() for ch in symbol):
            forms.add(symbol.lower())          # als3 (mutant alleles)
        for form in forms:
            variants[form].add((feature_no, match_type, None))
        for prefix, prefix_species in PREFIX_SPECIES.items():
            for form in (prefix + cap, prefix + symbol.upper(), prefix + cap + "p"):
                variants[form].add((feature_no, match_type, prefix_species))

    for feature_no, canonical, name, gene, species in raw:
        if canonical not in features:
            continue
        if name:
            systematic.setdefault(name.upper(), canonical)
        if gene:
            add_symbol(gene, canonical, species, "gene_name")

    aliases = session.execute(text(f"""
        SELECT fa.feature_no, a.alias_name, a.alias_type FROM {S}.feat_alias fa
        JOIN {S}.alias a ON a.alias_no = fa.alias_no""")).fetchall()
    for feature_no, alias, alias_type in aliases:
        row = features_by_no.get(feature_no)
        if not row or row[1] not in features or not alias:
            continue
        canonical, species = row[1], row[4]
        if alias_type == "Other strain feature name" or "." in alias or "_" in alias:
            systematic.setdefault(alias.upper(), canonical)
        elif SYMBOL_RE.match(alias):
            add_symbol(alias, canonical, species, "alias")
        elif alias.isalpha() and alias.islower():
            continue    # plain words naming repeat families (alpha, beta, psi, moa): papers use them as words
        else:
            variants[alias].add((canonical, "alias", None))
    logger.info("catalog: %d features, %d name forms, %d systematic names",
                len(features), len(variants), len(systematic))
    return Catalog(features, dict(variants), systematic, twins)


# ---------------------------------------------------------------- gold set

def load_gold(session, catalog: Catalog) -> dict[int, dict]:
    rows = session.execute(text(f"""
        SELECT r.reference_no, r.pubmed, r.year, r.title, rp.property_value, rf.feature_no
        FROM {S}.reference r
        JOIN {S}.ref_property rp ON rp.reference_no = r.reference_no
        JOIN {S}.refprop_feat rf ON rf.ref_property_no = rp.ref_property_no
        WHERE r.pubmed IS NOT NULL AND r.year BETWEEN 2012 AND 2024
          AND rp.property_type = 'literature_topic'""")).fetchall()
    gold: dict[int, dict] = {}
    for reference_no, pubmed, year, title, topic, feature_no in rows:
        g = gold.setdefault(int(pubmed), {"reference_no": reference_no, "year": year, "title": title or "",
                                          "topics": set(), "genes": set(), "dropped": set()})
        g["topics"].add(topic)
        canonical = catalog.twins.get(feature_no, feature_no)
        (g["genes"] if canonical in catalog.features else g["dropped"]).add(canonical)
    return gold


# ---------------------------------------------------------------- full text

def pmcids_for(pmids: list[int]) -> dict[int, str]:
    found = {}
    for i in range(0, len(pmids), 200):
        resp = requests.get(IDCONV_URL, headers=HEADERS, timeout=60, params={
            "ids": ",".join(map(str, pmids[i:i + 200])), "format": "json", "tool": "cgd",
            "email": "cgd-curator@lists.stanford.edu"})
        resp.raise_for_status()
        for rec in resp.json().get("records", []):
            if rec.get("pmcid") and rec.get("pmid"):
                found[int(rec["pmid"])] = rec["pmcid"]
        time.sleep(0.4)
    return found


def fetch_bioc(pmcid: str) -> list[tuple[str, str]] | None:
    resp = requests.get(BIOC_URL.format(pmcid), headers=HEADERS, timeout=60)
    if resp.status_code != 200 or not resp.text.lstrip().startswith(("[", "{")):
        return None
    data = resp.json()
    data = data[0] if isinstance(data, list) else data
    passages = []
    for doc in data.get("documents", []):
        for p in doc.get("passages", []):
            sec = (p.get("infons") or {}).get("section_type", "")
            if sec in SKIP_SECTIONS or not p.get("text"):
                continue
            passages.append((BIOC_SECTIONS.get(sec, "OTHER"), p["text"]))
    return passages if sum(1 for s, _ in passages if s not in ("TITLE", "ABSTRACT")) >= 5 else None


def _jats_section(title: str) -> str:
    t = title.lower()
    for key, group in (("method", "METHODS"), ("material", "METHODS"), ("result", "RESULTS"),
                       ("discussion", "DISCUSS"), ("conclusion", "DISCUSS"), ("introduction", "INTRO"),
                       ("background", "INTRO"), ("supplement", "SUPPL")):
        if key in t:
            return group
    return "OTHER"


def fetch_epmc(pmcid: str) -> list[tuple[str, str]] | None:
    resp = requests.get(EPMC_XML_URL.format(pmcid), headers=HEADERS, timeout=60)
    if resp.status_code != 200 or "<article" not in resp.text[:2000]:
        return None
    root = ET.fromstring(resp.content)

    def txt(el) -> str:
        return " ".join("".join(el.itertext()).split())

    passages = []
    for el in root.iter("article-title"):
        passages.append(("TITLE", txt(el)))
        break
    for el in root.iter("abstract"):
        passages.append(("ABSTRACT", txt(el)))
    body = root.find("body")
    if body is not None:
        def walk(el, group):
            for child in el:
                if child.tag == "sec":
                    title = child.find("title")
                    walk(child, _jats_section(txt(title)) if title is not None and group == "OTHER"
                         else group)
                elif child.tag == "fig":
                    passages.append(("FIG", txt(child)))
                elif child.tag == "table-wrap":
                    passages.append(("TABLE", txt(child)))
                elif child.tag == "p":
                    passages.append((group, txt(child)))
                else:
                    walk(child, group)
        walk(body, "OTHER")
    return passages if sum(1 for s, _ in passages if s not in ("TITLE", "ABSTRACT")) >= 5 else None


# ---------------------------------------------------------------- matching

@dataclass
class Hit:
    feature_no: int
    counts: Counter = field(default_factory=Counter)
    forms: set = field(default_factory=set)
    match_types: set = field(default_factory=set)
    example: tuple = ("", "")                      # (section, snippet) from the best section
    ambiguous: bool = False
    alternatives: set = field(default_factory=set)  # other genes the same names matched


def paper_species(passages: list[tuple[str, str]]) -> tuple[list[str], str, dict]:
    counts = {"TITLE": Counter(), "ABSTRACT": Counter(), "BODY": Counter()}
    for section, passage in passages:
        group = section if section in ("TITLE", "ABSTRACT") else "BODY"
        for species, rx in SPECIES_RE.items():
            n = len(rx.findall(passage))
            if n:
                counts[group][species] += n
    for group, source in (("TITLE", "title"), ("ABSTRACT", "abstract"), ("BODY", "body")):
        if counts[group]:
            top = max(counts[group].values())
            keep = [s for s, n in counts[group].items() if group == "TITLE" or n >= top * 0.5]
            return sorted(keep, key=lambda s: (-counts[group][s], s)), source, counts   # main species first
    return ["albicans"], "default", counts


def snippet(passage: str, start: int, end: int, width: int = 110) -> str:
    a, b = max(0, start - width), min(len(passage), end + width)
    return ("..." if a else "") + " ".join(passage[a:b].split()) + ("..." if b < len(passage) else "")


def match_paper(passages, catalog: Catalog, species: list[str], species_filter: bool = True):
    hits: dict[int, Hit] = {}
    other_species: Counter = Counter()
    rank = {s: i for i, s in enumerate(SECTION_ORDER)}
    for section, passage in passages:
        for m in TOKEN_RE.finditer(passage):
            token = m.group(0)
            candidates = catalog.variants.get(token)
            if candidates is None and ("." in token or "_" in token or token[:3].upper() == "ORF"):
                feature_no = catalog.systematic.get(token.upper())
                candidates = {(feature_no, "systematic", None)} if feature_no else None
            if not candidates:
                continue
            chosen = set()
            for feature_no, match_type, prefix_species in candidates:
                feat_species = catalog.features[feature_no]["species"]
                if prefix_species:
                    ok = feat_species == prefix_species
                elif match_type == "systematic" or not species_filter:
                    ok = True
                else:
                    ok = feat_species in species
                if ok:
                    chosen.add((feature_no, match_type))
            if not chosen:
                other_species[token] += 1
                continue
            if species_filter and token.upper() in MAIN_SPECIES_ONLY:
                chosen = {(f, match_type) for f, match_type in chosen
                          if catalog.features[f]["species"] == species[0]}
                if not chosen:
                    continue
            matched = {f for f, _ in chosen}
            # A name that is one gene's standard name is not also suggested for genes of the same
            # species that only have it as an alias (MDR1 is MDR1, not GYP2; CAT1 is CAT1, not CTN1)
            named = {f for f, match_type in chosen if match_type == "gene_name"}
            if named:
                named_species = {catalog.features[f]["species"] for f in named}
                chosen = {(f, match_type) for f, match_type in chosen
                          if f in named or catalog.features[f]["species"] not in named_species}
            ambiguous = len({f for f, _ in chosen}) > 1
            for feature_no, match_type in chosen:
                hit = hits.setdefault(feature_no, Hit(feature_no))
                hit.counts[section] += 1
                hit.forms.add(token)
                hit.match_types.add(match_type)
                hit.ambiguous |= ambiguous
                hit.alternatives |= matched - {feature_no}
                if not hit.example[0] or rank[section] < rank[hit.example[0]]:
                    hit.example = (section, snippet(passage, m.start(), m.end()))
    return hits, other_species


def score(hit: Hit, catalog: Catalog) -> float:
    value = sum(WEIGHTS[s] * math.log2(1 + n) for s, n in hit.counts.items())
    if hit.match_types == {"alias"}:
        value *= 0.5
    gene = catalog.features[hit.feature_no]["gene"] or ""
    if "gene_name" in hit.match_types and not any(ch.isdigit() for ch in gene):
        value *= 0.5
    return round(value, 2)


# ---------------------------------------------------------------- evaluation

def prf(tp: int, n_pred: int, n_gold: int) -> tuple[float, float, float]:
    p = tp / n_pred if n_pred else 0.0
    r = tp / n_gold if n_gold else 0.0
    return p, r, (2 * p * r / (p + r) if p + r else 0.0)


def evaluate(papers: list[dict], select, subset=lambda p: True) -> tuple:
    tp = n_pred = n_gold = 0
    for p in papers:
        if not subset(p):
            continue
        predicted = select(p)
        tp += len(predicted & p["gold"])
        n_pred += len(predicted)
        n_gold += len(p["gold"])
    return (tp, n_pred, n_gold) + prf(tp, n_pred, n_gold)


def scored_selector(threshold: float):
    return lambda p: {f for f, h in p["hits"].items() if h.score >= threshold}


def write_review_set(papers: list[dict], catalog: Catalog, threshold: float, review_dir: Path,
                     description: str) -> Path:
    """Write the papers and their gene matches as a review set for the Gene Suggestions page."""
    review_dir.mkdir(parents=True, exist_ok=True)
    out_papers = []
    for p in papers:
        genes = []
        # highest score first; ties by name so runs are reproducible
        for f, h in sorted(p["hits"].items(), key=lambda kv: (-kv[1].score, catalog.features[kv[0]]["gene"] or "",
                                                              catalog.features[kv[0]]["name"])):
            feat = catalog.features[f]
            genes.append({
                "feature_no": f, "gene_name": feat["gene"] or "", "feature_name": feat["name"],
                "species": feat["species"], "score": h.score,
                "counts": {s: h.counts[s] for s in SECTION_ORDER if h.counts[s]},
                "forms": sorted(h.forms), "match_types": sorted(h.match_types), "ambiguous": h.ambiguous,
                "example_section": h.example[0], "example_text": h.example[1],
                "curated_at_run": f in p["gold"],
                # other genes the same names matched; the review page hides this gene when one of
                # them is already linked to the paper (the curator has decided what the name means)
                "alternatives": sorted(h.alternatives),
            })
        out_papers.append({
            "pmid": p["pmid"], "pmcid": p["pmcid"], "source": p["source"], "year": p["year"],
            "title": p["title"], "species": p["species"], "species_source": p["species_source"],
            "species_counts": {g: dict(c) for g, c in p["species_counts"].items()},
            "reviews_topic": p["review"], "genes": genes,
        })
    path = review_dir / "suggestions.json"
    tmp = path.with_suffix(".json.tmp")
    tmp.write_text(json.dumps({
        "description": description, "created": time.strftime("%Y-%m-%d"), "threshold": threshold,
        "weights": WEIGHTS, "papers": out_papers,
    }))
    tmp.replace(path)
    return path


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[1])
    ap.add_argument("--out", required=True, help="output directory")
    ap.add_argument("--n", type=int, default=200, help="papers with full text to test")
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--max-genes", type=int, default=30, help="skip papers curated to more genes")
    ap.add_argument("--rescore", action="store_true", help="reuse the cached full text, fetch nothing")
    ap.add_argument("--review-dir", help="also write suggestions.json here for the Gene Suggestions page")
    ap.add_argument("--threshold", type=float, default=4,
                    help="score cut-off for suggested genes (default 4; the best-F1 cut-off is reported)")
    args = ap.parse_args()
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    cache_path = out / "fulltext_cache.jsonl.gz"

    with SessionLocal() as session:
        catalog = load_catalog(session)
        gold = load_gold(session, catalog)
    eligible = sorted(pm for pm, g in gold.items() if 1 <= len(g["genes"]) <= args.max_genes)
    logger.info("references 2012-2024 with 1-%d curated genes: %d", args.max_genes, len(eligible))

    cache: dict[int, dict] = {}
    if cache_path.exists():
        with gzip.open(cache_path, "rt") as fh:
            for line in fh:
                rec = json.loads(line)
                cache[rec["pmid"]] = rec
    attempts = {"tried": 0, "no_pmc": 0, "no_fulltext": 0, "bioc": 0, "epmc": 0}
    if not args.rescore and len(cache) < args.n:
        order = eligible[:]
        random.Random(args.seed).shuffle(order)
        order = [pm for pm in order if pm not in cache]
        with gzip.open(cache_path, "at") as fh:
            for i in range(0, len(order), 200):
                if len(cache) >= args.n:
                    break
                chunk = order[i:i + 200]
                pmcids = pmcids_for(chunk)
                for pmid in chunk:
                    if len(cache) >= args.n:
                        break
                    attempts["tried"] += 1
                    pmcid = pmcids.get(pmid)
                    if not pmcid:
                        attempts["no_pmc"] += 1
                        continue
                    source, passages = "bioc", None
                    try:
                        passages = fetch_bioc(pmcid)
                        time.sleep(0.35)
                        if passages is None:
                            source, passages = "epmc", fetch_epmc(pmcid)
                            time.sleep(0.2)
                    except (requests.RequestException, ValueError, ET.ParseError) as exc:
                        logger.warning("%s/%s: %s", pmid, pmcid, exc)
                    if not passages:
                        attempts["no_fulltext"] += 1
                        continue
                    attempts[source] += 1
                    rec = {"pmid": pmid, "pmcid": pmcid, "source": source, "passages": passages}
                    cache[pmid] = rec
                    fh.write(json.dumps(rec) + "\n")
                    if len(cache) % 20 == 0:
                        logger.info("full text for %d papers (%s)", len(cache), attempts)
        logger.info("fetch summary: %s", attempts)

    papers = []
    for pmid, rec in sorted(cache.items()):
        if pmid not in gold:
            continue
        g = gold[pmid]
        passages = [tuple(p) for p in rec["passages"]]
        species, species_source, species_counts = paper_species(passages)
        hits, other = match_paper(passages, catalog, species)
        unfiltered, _ = match_paper(passages, catalog, species, species_filter=False)
        for hit in hits.values():
            hit.score = score(hit, catalog)
        papers.append({
            "pmid": pmid, "pmcid": rec["pmcid"], "source": rec["source"], "year": g["year"],
            "title": g["title"], "topics": g["topics"], "gold": set(g["genes"]), "species": species,
            "species_source": species_source, "species_counts": species_counts, "hits": hits,
            "unfiltered": set(unfiltered), "other_species": other,
            "review": "Reviews" in g["topics"],
        })
    logger.info("papers analysed: %d", len(papers))

    def in_sections(p, sections):
        return {f for f, h in p["hits"].items() if any(h.counts[s] for s in sections)}

    methods = [
        ("Title only", lambda p: in_sections(p, ["TITLE"])),
        ("Title + abstract", lambda p: in_sections(p, ["TITLE", "ABSTRACT"])),
        ("Full text, any mention, no species filter", lambda p: p["unfiltered"]),
        ("Full text, any mention", lambda p: set(p["hits"])),
    ] + [(f"Full text, score >= {t}", scored_selector(t)) for t in THRESHOLDS]
    subsets = [("all papers", lambda p: True), ("research papers (no Reviews topic)", lambda p: not p["review"])]
    results = {(name, sub): evaluate(papers, sel, cond) for name, sel in methods for sub, cond in subsets}
    # The cut-off for "Suggested" and the review set is fixed (--threshold) so curators see the same
    # rule from run to run; the best-F1 cut-off is only reported
    best_f1_t = max(THRESHOLDS, key=lambda t: results[(f"Full text, score >= {t}", "all papers")][5])
    best_t = args.threshold

    # Why gold genes were missed at the best threshold
    reasons = Counter()
    missed_rows = []
    for p in papers:
        predicted = {f for f, h in p["hits"].items() if h.score >= best_t}
        for f in sorted(p["gold"] - predicted):
            if f in p["hits"]:
                reason = "below score threshold"
            elif f in p["unfiltered"]:
                reason = "name found, but assigned to another species"
            else:
                reason = "name not in the open-access text"
            reasons[reason] += 1
            feat = catalog.features[f]
            missed_rows.append([p["pmid"], p["title"], feat["gene"] or "", feat["name"], feat["species"],
                                ", ".join(p["species"]), reason,
                                p["hits"][f].score if f in p["hits"] else ""])

    # ------------------------------------------------------------ outputs
    wb = Workbook()
    bold = Font(bold=True)
    ws = wb.active
    ws.title = "Summary"
    ws.append(["Gene mentions in PMC full text vs curated Lit Guide genes"])
    ws.append([f"{len(papers)} papers (2012-2024, 1-{args.max_genes} curated genes, open-access full text)"])
    ws.append(["Fetch", json.dumps(attempts)])
    ws.append([])
    ws.append(["Method", "Papers", "Curated genes found", "Genes suggested", "Curated genes",
               "Precision", "Recall", "F1"])
    for sub, _ in subsets:
        for name, _ in methods:
            tp, n_pred, n_gold, p_, r_, f_ = results[(name, sub)]
            ws.append([name, sub, tp, n_pred, n_gold, round(p_, 3), round(r_, 3), round(f_, 3)])
        ws.append([])
    ws.append([f"Missed curated genes at score >= {best_t}"])
    for reason, n in reasons.most_common():
        ws.append([reason, n])
    ws.append([])
    sources = Counter(p["species_source"] for p in papers)
    ws.append(["Paper species decided by"] + [f"{src}: {n}" for src, n in sources.most_common()])
    for row in ws.iter_rows():
        if row[0].value in ("Method",):
            for c in row:
                c.font = bold

    ws = wb.create_sheet("Suggestions")
    header = ["PMID", "PMCID", "Year", "Title", "Paper species", "Species from", "Gene", "Systematic name",
              "Gene species", "Score", f"Suggested (score >= {best_t})", "Already curated in CGD",
              "Title", "Abstract", "Results", "Figures", "Tables", "Discussion", "Intro", "Methods",
              "Other", "Matched as", "Match type", "Ambiguous", "Example section", "Example text"]
    ws.append(header)
    for p in papers:
        for f, h in sorted(p["hits"].items(), key=lambda kv: -kv[1].score):
            feat = catalog.features[f]
            ws.append([p["pmid"], p["pmcid"], p["year"], p["title"], ", ".join(p["species"]),
                       p["species_source"], feat["gene"] or "", feat["name"], feat["species"], h.score,
                       "Y" if h.score >= best_t else "", "Y" if f in p["gold"] else "",
                       h.counts["TITLE"], h.counts["ABSTRACT"], h.counts["RESULTS"], h.counts["FIG"],
                       h.counts["TABLE"], h.counts["DISCUSS"], h.counts["INTRO"], h.counts["METHODS"],
                       h.counts["SUPPL"] + h.counts["OTHER"], ", ".join(sorted(h.forms)),
                       ", ".join(sorted(h.match_types)), "Y" if h.ambiguous else "", h.example[0],
                       h.example[1]])
    ws = wb.create_sheet("Missed curated genes")
    ws.append(["PMID", "Title", "Gene", "Systematic name", "Gene species", "Paper species", "Reason", "Score"])
    for row in missed_rows:
        ws.append(row)
    ws = wb.create_sheet("Papers")
    ws.append(["PMID", "PMCID", "Source", "Year", "Title", "Paper species", "Species from",
               "Species mentions (title / abstract / body)", "Curated genes", "Found (any mention)",
               f"Suggested (score >= {best_t})", "Curated found", "Reviews topic",
               "Names matched only to another species"])
    for p in papers:
        suggested = {f for f, h in p["hits"].items() if h.score >= best_t}
        ws.append([p["pmid"], p["pmcid"], p["source"], p["year"], p["title"], ", ".join(p["species"]),
                   p["species_source"],
                   " / ".join(", ".join(f"{s}:{n}" for s, n in p["species_counts"][g].most_common())
                              for g in ("TITLE", "ABSTRACT", "BODY")),
                   len(p["gold"]), len(p["hits"]), len(suggested), len(suggested & p["gold"]),
                   "Y" if p["review"] else "",
                   ", ".join(f"{t}({n})" for t, n in p["other_species"].most_common(10))])
    for sheet in wb.worksheets[1:]:
        for c in sheet[1]:
            c.font = bold
        sheet.freeze_panes = "A2"
    xlsx = out / "gene_fulltext_test.xlsx"
    wb.save(xlsx)
    if args.review_dir:
        description = (f"Full-text validation: {len(papers)} curated papers (2012-2024, "
                       f"1-{args.max_genes} curated genes)")
        print("wrote", write_review_set(papers, catalog, best_t, Path(args.review_dir), description))

    print(f"\npapers: {len(papers)}  fetch: {attempts}  threshold: {best_t}  (best F1 at {best_f1_t})")
    print(f"{'method':48} {'subset':36} {'P':>6} {'R':>6} {'F1':>6} {'pred':>6} {'gold':>6}")
    for sub, _ in subsets:
        for name, _ in methods:
            tp, n_pred, n_gold, p_, r_, f_ = results[(name, sub)]
            print(f"{name:48} {sub:36} {p_:6.3f} {r_:6.3f} {f_:6.3f} {n_pred:6d} {n_gold:6d}")
    print("missed at default:", dict(reasons))
    print("species from:", Counter(p["species_source"] for p in papers))
    print("wrote", xlsx)
    return 0


if __name__ == "__main__":
    main()
