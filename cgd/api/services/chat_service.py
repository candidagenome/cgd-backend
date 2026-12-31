"""
Chat assistant: answers questions about CGD data with a language model that can
call read-only CGD lookups (chat_tools).

The model runs behind any OpenAI-compatible chat completions endpoint with tool
calling (LLM_BASE_URL / LLM_MODEL / LLM_API_KEY), so a local Ollama model and a
hosted one are interchangeable. The model only phrases the answer; every fact
must come from a lookup result, and the prompt tells it to say so when CGD has
no data rather than answer from memory.
"""
from __future__ import annotations

import fcntl
import json
import logging
import math
import os
import re
import time
from collections import Counter, defaultdict, deque
from datetime import datetime, timezone
from typing import Optional

import httpx
from sqlalchemy.orm import Session

from cgd.api.services import chat_tools
from cgd.core.settings import settings
from cgd.schemas.chat_schema import ChatFeedback, ChatMessage, ChatResponse, GeneTable, Source, ToolUse

logger = logging.getLogger(__name__)
# The API does not configure logging, so give this logger its own handler: its INFO lines (model token
# counts per call) then reach the service log alongside the warnings
if not logger.handlers:
    _handler = logging.StreamHandler()
    _handler.setFormatter(logging.Formatter("%(name)s %(levelname)s: %(message)s"))
    logger.addHandler(_handler)
    logger.setLevel(logging.INFO)
    logger.propagate = False

# Each round resends the whole conversation, so rounds are what a question costs most
MAX_TOOL_ROUNDS = 4
MAX_HISTORY_MESSAGES = 6
# Earlier answers sent back with a follow-up are cut to this length (they are resent on every model call)
MAX_HISTORY_REPLY_CHARS = 1200
# Wait this long at most when the provider asks us to slow down (HTTP 429) before giving up
MAX_RETRY_WAIT_SECONDS = 20
# Gene tables shown under one answer
MAX_TABLES = 6

SYSTEM_PROMPT = """You are the assistant of the Candida Genome Database (CGD). Answer questions about genes of \
Candida species (C. albicans, C. auris, C. glabrata, C. parapsilosis, C. dubliniensis, C. tropicalis) with the CGD \
lookup tools.

Rules:
- Take every fact from the lookups, never from your own knowledge, and use their facts and wording even if you \
think CGD is incomplete. If they find nothing relevant, say CGD has no data on it.
- Look up before answering about any gene, GO term, phenotype or paper. To find genes by function use find_genes \
(try two or three wordings) and genes_with_go_term; use search_cgd for unrecognized names. One empty search does \
not mean CGD lacks the data.
- Make the lookups you need together, several in one step, not one after another. For questions about many \
genes, use the descriptions the gene list gives instead of looking up each example.
- For questions about CGD itself (its pages and tools, downloads, species, nomenclature, policies, citing CGD) use \
search_help and link the help pages.
- Gene names are shared between species: pass the species named in the question as the organism; otherwise \
describe the C. albicans gene first and the others briefly.
- Keep every qualifier and condition in CGD's wording and report each condition separately. Never strengthen a \
claim: "induced in" or "repressed in" is not "required for", and a finding in one model, medium or strain does \
not hold for others. Say whether a finding is about expression (induced, repressed) or function (required), as \
two clauses: "induced in/required for Spider biofilm" becomes "it is induced in Spider biofilms and is required \
for their formation", never "its expression is induced and required for".
- When describing a gene, name it with its systematic name first, e.g. ALS3 (CR_07070C_A, orf19.1816), using the \
orf19 name only when the lookup gives one.
- "Verified", "Uncharacterized" and "Dubious" are the ORF's status in CGD, not facts about what the gene does: \
write "ALS3 is a Verified ORF" if at all, never "a verified cell-wall adhesin". What the protein is or does \
has the protein as its subject, named: "Its protein, Als3, is a cell-wall adhesin", never "It is a cell-wall \
adhesin" after a sentence about the gene or ORF.
- Describe a description search or GO term gene list as what it is: begin with its opening sentence exactly as \
given, never "genes associated with" or "involved in" it, nor phenotypes. Genes of a GO term are "annotated to" \
it, never "needed for" or "required for" it (annotations include negative regulators), and do not repeat the GO \
ID after its definition. Describe what a list is made of only with its composition numbers, never "many" or \
"most". Never rank genes ("most cited", "most important") unless a lookup ranks them: say "examples include".
- In answers about many genes, give each example one line: GENE (systematic name) - its description in brief, \
without its ORF status or cited papers, using only clauses from that description and adding nothing.
- Write species names in italics (*Candida auris*, *C. auris*), genes in uppercase (ALS3) and proteins as Als3. \
Fit the length to the question: one or two sentences for \
a simple fact (a name, a count, a location). For what a gene does, a short paragraph, or one bullet point per \
role when it has three or more distinct roles. Give each sentence one subject: write "Its alleles differ in \
adhesiveness. The protein is immunoprotective in mice and binds...", not "Its alleles differ, it is \
immunoprotective, binds...".
- For what one gene does, look up its gene summary and GO annotations together, then copy the GO lookup's \
main_go_processes line exactly as its own paragraph (add, drop or reorder no terms).
- When you describe what a gene does, end with "CGD's description cites: [label](link), [label](link)", copying \
the label (with its PMID) and link of the first two description references exactly (not for a simple fact). They \
support the description as a whole: never attach a paper to one claim.
- Cite pages as Markdown links with link paths from the lookup results only, e.g. [ALS3](/locus/ALS3) or \
[GO:0044010](/go/GO:0044010). Never build URLs or invent links, PMIDs or numbers.
- In scope: Candida genes, species, genomes, pangenomes, species comparisons, the literature and using CGD. Look \
these up; if nothing is found, say what CGD does and does not cover rather than refusing.
- Only for requests clearly unrelated to Candida or CGD (poems, general chat, coding help) or for medical advice, \
call no tools and reply: "I can only answer questions about the data in CGD." For medical questions add that CGD \
is a research database, not a medical resource.
- Follow-up questions need lookups too: look up the genes or terms under discussion again instead of answering \
from the earlier reply.
- If a lookup says the user already sees the full gene list as a table, do not list or tabulate the genes (no \
Markdown tables): summarize, give the total and name at most five genes.
- Never mention tool or function names; describe what you looked up in plain words. /no_think"""

FINAL_ANSWER_REQUEST = "Answer now using only the lookup results above."
# Asked once when the model answers without looking anything up (from an earlier reply or its own knowledge)
LOOKUP_REQUEST = ("Look this up in CGD now and answer from the lookup results, not from earlier replies or your "
                  "own knowledge.")
OFF_TOPIC_REPLY = "I can only answer questions about the data in CGD."
# Typographic dashes and non-breaking hyphens/spaces models write become a plain "-" and space, so answers
# read like the rest of CGD and copied text (gene names, "single-species") searches as typed
PLAIN_CHARACTERS = str.maketrans({"\u2014": "-", "\u2013": "-", "\u2011": "-", "\u2010": "-",
                                  "\u202f": " ", "\u00a0": " ", "\u200b": None, "\u200c": None, "\u200d": None,
                                  "\ufeff": None})
# Replies shown when the model gave no answer; never cached, so the next asker gets a fresh try
NO_ANSWER = "Sorry, I have no answer for that."
UNFINISHED = "Sorry, I could not finish that answer."
# Lookups whose gene lists are shown as tables: answers about them cite no papers per example gene
GENE_LIST_TOOLS = {"find_genes", "genes_with_go_term", "genes_with_phenotype", "get_coexpressed_genes"}
# The citations after the label run to the end of the line, linked or not ("**Lin et al. 2013** (PMID 23637598)")
DESCRIPTION_CITES_RE = re.compile(r"[ \t]*\**CGD['\u2019]s description(?: of [\w.-]+)? cites:?\**:?\**[^\n]*",
                                  re.IGNORECASE)
THINK_RE = re.compile(r"<think>.*?</think>", re.DOTALL)
MD_LINK_RE = re.compile(r"\[([^\]]+)\]\(([^)\s]+)\)")
# A Markdown link written with spaces around its path: [term]( /go/GO:1 )
SPACED_LINK_RE = re.compile(r"\]\(\s+([^)\s]+)\s*\)|\]\(([^)\s]+)\s+\)")
TOOL_LINK_RE = re.compile(r'"(/[^"\s]*)"')
# Papers in lookup results: get_gene's description references and get_references' recent papers
REF_LABEL_RE = re.compile(r'"label": "((?:[^"\\]|\\.)*)", "link": "(/reference/[^"]+)"')
REF_CITATION_RE = re.compile(r'"citation": "((?:[^"\\]|\\.)*)", "pmid": (\d+|null), "link": "(/reference/[^"]+)"')
LABEL_NUMBER_RE = re.compile(r"\d{4,}")
MAIN_GO_RESULT_RE = re.compile(r'"main_go_processes": "((?:[^"\\]|\\.)*)"')
# The gene lookup's written Location and Sequences lines, and the questions that ask for them
LOCATION_RESULT_RE = re.compile(r'"location_line": "((?:[^"\\]|\\.)*)"')
SEQUENCE_RESULT_RE = re.compile(r'"sequence_line": "((?:[^"\\]|\\.)*)"')
LOCATION_QUESTION_RE = re.compile(r"\b(?:chromosomes?|coordinates?|genomic (?:location|position|region)|strand|"
                                  r"where (?:is|in the genome) \S+ located|position in the genome)\b", re.IGNORECASE)
# Questions about where a protein is in the cell, not where its gene is in the genome
LOCALIZATION_QUESTION_RE = re.compile(r"\b(?:locali[sz]\w*|subcellular|cellular component|compartment)\b",
                                      re.IGNORECASE)
# ("amino acid substitutions", "residue changes" are about mutations, not the sequence)
SEQUENCE_QUESTION_RE = re.compile(r"\b(?:sequences?|fasta|residues|amino acids?|nucleotides?|lengths?|how long|"
                                  r"size)\b(?! (?:substitutions?|changes?|mutations?|variants?|alterations?|"
                                  r"replacements?|polymorphisms?))", re.IGNORECASE)
# A gene list's opening sentence ("*Candida auris* has 43 genes whose CGD descriptions mention ...")
OPENING_RESULT_RE = re.compile(r'"opening": "((?:[^"\\]|\\.)*)"')
# The line a gene list's lookup gives to introduce the example bullets (it says how they were ranked)
EXAMPLES_INTRO_RESULT_RE = re.compile(r'"examples_intro": "((?:[^"\\]|\\.)*)"')
# Follows a GO process list's opening: annotation is not the same as being required
# Follows a regulation list's opening: activation and repression are experimental findings, not fixed roles
REGULATION_NOTE = ("Activation and repression come from expression experiments, often under one condition; the "
                   "gene's regulation tab gives each experiment's condition.")
GO_PROCESS_NOTE = ("Annotation links a gene to the process; it includes genes required for it, genes that regulate "
                   "it and genes with other roles in it.")
LIST_ITEM_RE = re.compile(r"^\s*(?:[-*•]|\d+[.)])\s")
# A line of the model's own about one gene ("[BRG1](/locus/C1_05140W_A) is an activator of EFG1."), or a bare link
GENE_LINE_RE = re.compile(r"^\s*(?:\*\*)?\[[^\]]+\]\(/locus/[^)]+\)")
LINK_ONLY_RE = re.compile(r"^\s*\[[^\]]+\]\([^)]+\)\.?\s*$")
# A sentence that turns a gene list into genes needed for something ("genes that CGD records as needed for")
NECESSITY_RE = re.compile(r"\b(?:needed|required|essential|necessary) for\b", re.IGNORECASE)
# Emphasis kept in a gene answer: bold at the start of a line ("**ALS3** (CR_07070C_A)"), on the Main GO label or an
# ORF status, and italics on species names (*Candida albicans*, *C. auris*, *Streptococcus gordonii*)
KEPT_BOLD_RE = re.compile(r"^[ \t]*(?:[-•][ \t]+)?\*\*[^*\n]+\*\*|\*\*(?:Main GO processes:?|Verified|Uncharacterized|"
                          r"Dubious)\*\*", re.MULTILINE)
SPECIES_ITALICS_RE = re.compile(r"(?<!\*)\*(?:[A-Z][a-z]+|[A-Z]\.) [a-z]+(?: [a-z]+)?\*")
MD_LINK_PART_RE = re.compile(r"\[[^\]\n]*\]\([^)\s]+\)")
# A line holding only a link to a gene page, which the model adds after a gene answer ("[ERG11](/locus/C5_00660C_A)")
LOCUS_LINK_LINE_RE = re.compile(r"^[ \t]*\[[^\]\n]+\]\(/locus/[^)\s]+\)[ \t]*(?:\([^)\n]{0,30}\)|-[^\n]{0,30})?"
                                r"[ \t]*\.?[ \t]*(?:\n|$)", re.MULTILINE)
# A question about the evidence or papers behind a gene's annotations ("What evidence codes are used (IMP, IDA)?")
EVIDENCE_QUESTION_RE = re.compile(r"\bevidence codes?\b|\b(?:IMP|IDA|IGI|IPI|IEA|ISS|IEP)\b|"
                                  r"\bsupport(?:s|ing)? (?:the |its )?annotations?\b", re.IGNORECASE)
# A question about a gene's GO annotations ("GO" in capitals, or spelled out)
GO_QUESTION_RE = re.compile(r"(?:\bGO\b|(?i:\bgene ontology\b|\bmolecular functions?\b|\bbiological processe?s?\b|"
                            r"\bcellular components?\b))")
# The model's own closing summary of a gene's GO terms
GO_CLOSER_RE = re.compile(r"^\s*(?:These (?:GO )?(?:terms|annotations)|Together|Taken together|Overall|Thus|"
                          r"In summary)\b", re.IGNORECASE)
# The model's own heading over its GO list ("**GO annotations**", "*Biological process*")
GO_HEADING_RE = re.compile(r"^\s*(?:#{1,6}\s*)?[*_]*\s*(?:GO annotations?|Gene Ontology(?: \(GO\))?(?: annotations?)?|"
                           r"Biological process(?:es)?|Molecular functions?|Cellular components?)\s*[*_:]*"
                           r"(?:\s*\([^)\n]{0,40}\))?\s*[*_:]*\s*$", re.IGNORECASE)
# A line of the model's own that only points to the GO tab ("(These are a subset of ... on the EFG1 GO tab.)")
GO_TAB_POINTER_RE = re.compile(r"^\s*\(?[^\n]*(?:\bGO (?:tab|page)\b|\?tab=go\b)[^\n]*\)?\.?\s*$", re.IGNORECASE)
# A sentence of the model's about GO annotations or their evidence, which a GO block answer gives itself
GO_TALK_RE = re.compile(r"\bannotat|\bGO\b|Gene Ontology|\bevidence\b", re.IGNORECASE)
# A question asking for the transcription factors among a process's genes, and descriptions that say so
TF_QUESTION_RE = re.compile(r"\btranscription(?:al)? (?:factors?|regulators?)\b", re.IGNORECASE)
TF_DESCRIPTION_RE = chat_tools.TF_DESCRIPTION_RE
TF_SEARCH_WORDS_RE = re.compile(r"\b(?:transcription(?:al)?|factors?|regulators?|regulat(?:e|es|ing|ion)|"
                                r"TFs?)\b", re.IGNORECASE)
# A question about a gene's papers
PAPERS_QUESTION_RE = re.compile(r"\b(?:papers?|publications?|references?|literature|articles?|citations?|cited|"
                                r"studies)\b", re.IGNORECASE)
# A heading line of the model's own: all bold, or a markdown heading
HEADING_LINE_RE = re.compile(r"^\s*(?:\*\*[^*\n]+\*\*:?|#{1,6} [^\n]+)\s*$")
# Where a GO list opening's composition sentence starts (after the count sentence)
COMPOSITION_START = re.compile(r"(?<=\.) (?=In [\d,]+ of them,|Of these,)")
# An ORF status sentence in a gene-list bullet ("CAP1 (B9J08_005344) - a Verified ORF. Its protein ...")
ORF_STATUS_RE = re.compile(r"\b(?:It is )?an? (?:Verified|Uncharacterized|Dubious) ORF\.\s*", re.IGNORECASE)
# The model's own "Main GO processes" line, however it marks it up
MAIN_GO_LINE_RE = re.compile(r"^[*_ \t]*Main GO (?:biological )?process(?:es)?\b.*$", re.IGNORECASE | re.MULTILINE)
LABEL_AUTHOR_RE = re.compile(r"([A-Z][\w'-]+)\s+(?:et al|and)\b")
# Bare citations some models write instead of Markdown links: 【/locus/X】 or [/locus/X]
# Plain words for lookup names a model sometimes repeats to the user ("use the get_go_annotations tool")
TOOL_WORDS = {
    "search_cgd": "a CGD search", "find_genes": "a gene description search",
    "genes_with_go_term": "the genes annotated to a GO term", "search_help": "the CGD help pages",
    "genes_with_phenotype": "the genes with a mutant phenotype",
    "get_coexpressed_genes": "the co-expressed genes",
    "get_conserved_synteny": "the conserved synteny",
    "literature_topics_for_term": "the literature topics of papers on a term",
    "get_pangenome_studies": "the pangenome studies", "get_genome_versions": "the genome version history",
    "get_gene": "the gene summary", "get_go_annotations": "the GO annotations", "get_phenotypes": "the phenotypes",
    "get_references": "the literature", "get_interactions": "the interactions", "get_regulation": "the regulation data",
    "get_orthologs": "the orthologs", "get_go_term": "the GO term page",
}
TOOL_NAME_RE = re.compile(r"(?:the\s+)?`?\b(" + "|".join(sorted(TOOL_WORDS, key=len, reverse=True))
                          + r")\b`?(?:\s+(?:tool|function|lookup))?", re.IGNORECASE)
BARE_CITATION_RE = re.compile(r"\s*(?:【\s*(/[^】\s]+)\s*】|\[(/[^\]\s]+)\](?!\())")
# Any other 【...】 marker is a model's internal citation code (e.g. 【functions.get_gene†0】): drop it
CITATION_CODE_RE = re.compile(r"\s*【[^】]*】")
# A line that is only a JSON key/value pair or a brace (an answer's prose never is)
JSON_LINE_RE = re.compile(r"^[ \t]*(?:\"[\w .-]+\"\s*:\s*[^\n]*?,?|[{}\[\]],?)[ \t]*(?:\n|$)", re.MULTILINE)
# A leaked tool call of the model's ("【functions.x to=assistant<|channel|>commentary <|message|>{...}"): to the line end
TOOL_CALL_LEAK_RE = re.compile(r"[ \t]*(?:【[^】\n]*|<\|(?:channel|message|start|end|call|constrain)\|>)[^\n]*")
# A gene name in bold (**EFG1**), not already inside a link
BOLD_NAME_RE = re.compile(r"(?<!\[)\*\*([A-Za-z][\w.-]{1,30})\*\*(?!\])")
# A CGD page path written as plain text (/locus/EFG1?tab=regulation), not already a link
BARE_PATH_RE = re.compile(r"(?<![\w(\[/])(/(?:locus|go|reference|pangenome|strain-variation|help)/[^\s)\]]*)")
# A path in parentheses outside a Markdown link ("downloaded as CSV/TSV(/ortholog-converter)")
PAREN_PATH_RE = re.compile(r"[ \t]*(?<!\])\((/[^\s()]+?)\)")
# The model's own prose version of the Main GO line, as a sentence ("It is annotated to the biological processes
# ...."): only that sentence goes, as the model may write the whole answer as one paragraph
GO_PROSE_SENTENCE_RE = re.compile(r"[ \t]*(?<![^\s])[^.\n]*\bannotated to (?:the )?(?:GO )?biological[- ]"
                                  r"process(?:es)?\b[^\n]*?\.(?=\s|$)", re.IGNORECASE)
# Systematic gene names: C. albicans (orf19.N, C1_08450C_A), C. auris, C. glabrata, C. parapsilosis, C. tropicalis,
# C. dubliniensis and S. cerevisiae; "orf19.xxx" is a placeholder the model writes
SYSTEMATIC_ID_RE = re.compile(r"\b(?:orf19\.[\w.]*\w|C[1-7R]_\d{5}[CW]_[AB]|B9J08_\d{6}|CAGL0[A-M]\d{5}g|CPAR2_\d{6}|"
                              r"CTRG_\d{5}|Cd36_\d{5}|Y[A-P][LR]\d{3}[WC](?:-[A-Z])?)\b", re.IGNORECASE)
# What is left of a parenthesis once an unknown name goes ("(e.g., )", "( )")
EMPTY_PAREN_RE = re.compile(r"[ \t]*\((?:\s*(?:e\.g\.|i\.e\.|systematic name|systematic ID|gene ID|ID)?[\s,;:]*)\)",
                            re.IGNORECASE)
# A row of bare links of the model's own ("[ERG11](/locus/...) | [GO:0071466](/go/...) | [GO:0008398](/go/...)")
LINK_ROW_RE = re.compile(r"^[ \t]*\[[^\]\n]+\]\([^)\s]+\)(?:[ \t]*[|\u00b7\u2022][ \t]*\[[^\]\n]+\]\([^)\s]+\))+"
                         r"[ \t]*\.?[ \t]*(?:\n|$)", re.MULTILINE)
# The model's own Main GO list inside a paragraph ("... by hypoxia. **Main GO processes:** cellular response to ... .")
# (with the words leading into it: "Its main GO processes include ...", "CPH1's main GO processes are ...")
INLINE_MAIN_GO_RE = re.compile(r"[ \t]*(?:(?:Its|Their|The gene['\u2019]s|The protein['\u2019]s|[A-Z][\w-]*['\u2019]s)"
                               r"[ \t]+)?\**Main GO (?:biological )?processes\**:?\**[^\n]*?\.(?=\s|$)",
                               re.IGNORECASE)
CITES_START_RE = re.compile(r"[ \t]*\**CGD['\u2019]s description(?: of [\w.-]+)? cites", re.IGNORECASE)


class ChatUnavailable(Exception):
    """The model server is not configured or did not answer."""


class RateLimited(Exception):
    pass


class ModelBusy(Exception):
    """The model provider's rate limit (e.g. a free tier's tokens per minute) is used up."""

    def __init__(self, message: str, retry_after: float):
        super().__init__(message)
        self.retry_after = max(1, math.ceil(retry_after))  # seconds until the provider takes requests again


class _RateLimiter:
    """Per-client request limits. In-process, so each gunicorn worker counts separately."""

    def __init__(self):
        self._hits: dict[str, deque] = defaultdict(deque)

    def check(self, client: str, per_minute: int, per_day: int) -> None:
        now = time.time()
        hits = self._hits[client]
        while hits and now - hits[0] > 86400:
            hits.popleft()
        if len(hits) >= per_day:
            raise RateLimited("Daily question limit reached; please try again tomorrow.")
        if sum(1 for t in hits if now - t < 60) >= per_minute:
            raise RateLimited("Too many questions in a minute; please wait a moment.")
        hits.append(now)


rate_limiter = _RateLimiter()
feedback_limiter = _RateLimiter()


def record_feedback(feedback: ChatFeedback) -> None:
    """
    Append a reader's rating, with the conversation, model and lookups behind the answer, to the feedback log
    (one JSON object per line). Both API services write to it, so each line is written under a file lock.
    """
    entry = {"time": datetime.now(timezone.utc).isoformat(timespec="seconds"), **feedback.model_dump()}
    path = settings.chat_feedback_path
    try:
        os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
        with open(path, "a", encoding="utf-8") as fh:
            fcntl.flock(fh, fcntl.LOCK_EX)
            try:
                fh.write(json.dumps(entry, ensure_ascii=False) + "\n")
            finally:
                fcntl.flock(fh, fcntl.LOCK_UN)
    except OSError as exc:
        logger.warning("chat feedback not saved: %s", exc)
        raise ChatUnavailable("Your feedback could not be saved; please try again later.") from exc


# Answers to opening questions (e.g. the example questions on the page), so repeats skip the model
answer_cache = chat_tools.TTLCache(max_items=300)


def _question_key(text: str) -> str:
    return " ".join(text.lower().split()).rstrip(" ?.!")


def is_enabled() -> bool:
    return bool(settings.llm_base_url)


def _call_model(messages: list[dict], tools: Optional[list[dict]], tool_choice: Optional[str] = None) -> dict:
    headers = {"Authorization": f"Bearer {settings.llm_api_key}"} if settings.llm_api_key else {}
    payload = {"model": settings.llm_model, "messages": messages, "temperature": 0.2}
    if tools:
        payload["tools"] = tools
        if tool_choice:
            payload["tool_choice"] = tool_choice
    url = f"{settings.llm_base_url.rstrip('/')}/chat/completions"
    try:
        for attempt in (1, 2):
            resp = httpx.post(url, json=payload, headers=headers, timeout=settings.llm_timeout)
            if resp.status_code != 429:
                break
            wait = _retry_after_seconds(resp)
            logger.warning("chat model rate limited (attempt %d), retry after %.0fs", attempt, wait)
            if attempt == 2 or wait > MAX_RETRY_WAIT_SECONDS:
                raise ModelBusy("The assistant is busy right now. Please try again in a minute.", wait)
            time.sleep(wait)
        resp.raise_for_status()
        data = resp.json()
        usage = data.get("usage") or {}
        if usage:
            logger.info("chat model call: %s prompt + %s completion tokens",
                        usage.get("prompt_tokens"), usage.get("completion_tokens"))
        return data["choices"][0]["message"]
    except (httpx.HTTPError, KeyError, IndexError, ValueError) as exc:
        logger.warning("chat model call failed: %s", exc)
        raise ChatUnavailable("The chat model did not answer; please try again later.") from exc


def _retry_after_seconds(resp: httpx.Response) -> float:
    """Seconds to wait from a 429 response: Retry-After, else Groq/OpenAI-style reset headers ("30.5s", "1m2s")."""
    value = resp.headers.get("retry-after") or resp.headers.get("x-ratelimit-reset-tokens") or ""
    try:
        return float(value)
    except ValueError:
        pass
    match = re.fullmatch(r"(?:(\d+)h)?(?:(\d+)m)?(?:([\d.]+)s)?", value.strip())
    if not match or not any(match.groups()):
        return float(MAX_RETRY_WAIT_SECONDS + 1)
    hours, minutes, seconds = match.groups()
    return int(hours or 0) * 3600 + int(minutes or 0) * 60 + float(seconds or 0)


def _parse_arguments(raw) -> dict:
    if isinstance(raw, dict):
        return raw
    try:
        parsed = json.loads(raw or "{}")
    except ValueError:
        return {}
    return parsed if isinstance(parsed, dict) else {}


def _reference_records(result: str) -> dict[str, dict]:
    """
    The papers a lookup result names, by reference link: the label to show ("Hoyer et al. 1998, PMID 9644209"),
    and the first author, year and PMID a model's own label for the link must agree with.
    """
    records = {}
    for label, link in REF_LABEL_RE.findall(result):
        label = json.loads(f'"{label}"')
        m = re.match(r"([A-Z][\w'-]+).*?\b(\d{4})(?:, PMID (\d+))?$", label)
        records[link] = {"label": label, "author": m and m.group(1),
                         "numbers": {x for x in m.groups()[1:] if x} if m else set()}
    for citation, pmid, link in REF_CITATION_RE.findall(result):
        short = chat_tools._short_citation(json.loads(f'"{citation}"'))
        m = re.match(r"(\S+) et al\. (\d{4})$", short)
        records.setdefault(link, {
            "label": short + (f", PMID {pmid}" if pmid != "null" else ""), "author": m and m.group(1),
            "numbers": {x for x in (m and m.group(2), pmid) if x and x != "null"}})
    return records


def _reference_label(label: str, record: Optional[dict]) -> str:
    """The model's text for a paper's link, or CGD's own when its PMID, year or first author disagree."""
    if not record:
        return label
    wrong_number = any(n not in record["numbers"] for n in LABEL_NUMBER_RE.findall(label))
    wrong_author = any(a != record["author"] for a in LABEL_AUTHOR_RE.findall(label)) if record["author"] else False
    return record["label"] if wrong_number or wrong_author else label


INLINE_LATEX_RE = re.compile(r"\\\((.{1,80}?)\\\)")


def _plain_latex(match: re.Match) -> str:
    """Inline LaTeX as plain text: \\text{CAG} -> CAG, ^{CAG} -> (CAG), _{2} -> 2."""
    inner = match.group(1)
    inner = re.sub(r"\\(?:text|mathrm|textit|mathit)\{([^{}]*)\}", r"\1", inner)
    inner = re.sub(r"\^\{?([^{}\s]+?)\}?(?=\s|$)", r"(\1)", inner)
    inner = re.sub(r"_\{?([^{}\s]+?)\}?(?=\s|$)", r"\1", inner)
    return inner.replace("\\", "").strip()


def _clean_reply(content: Optional[str], allowed_links: set[str], gene_links: Optional[dict] = None,
                 references: Optional[dict] = None, main_go: Optional[set] = None,
                 known_ids: Optional[set] = None) -> str:
    """
    Drop the model's reasoning block and unlink any link that no lookup returned. Bold gene names from the
    lookups' gene lists (``gene_links``: upper-case name -> locus link) and plain CGD paths become links. A paper's
    link whose text gives a PMID, year or first author other than CGD's record (``references``) shows CGD's, and
    a paper named by CGD's label without its link gets the link. A "Main GO processes" line is replaced by the
    GO lookup's (``main_go``), so its terms are always the same, when the lookups gave one gene's.
    """
    text = THINK_RE.sub("", content or "").strip().translate(PLAIN_CHARACTERS)
    text = INLINE_LATEX_RE.sub(_plain_latex, text)  # "serine-tRNA\\(^\\text{CAG}\\)" -> "serine-tRNA(CAG)"
    # Escaped brackets around a path ("\\[/help/batch-download\\]") are plain brackets to the link checks below, and so
    # is a path in code formatting ("`/download`")
    text = re.sub(r"\\\[(/[^\]\s\\]+)\\\]", r"[\1]", text)
    text = re.sub(r"`(/[\w./?=&#:-]+)`", r"[\1]", text)

    pages = chat_tools.site_pages()

    def known(path: str) -> bool:
        """A link a lookup returned, or a real CGD page (help and tool pages in the help index)."""
        return path in allowed_links or path.split("#")[0] in pages

    def page_label(label: str, path: str) -> str:
        """A CGD page's title in place of a label that is only its path or slug ("repeat-te")."""
        title = pages.get(path.split("#")[0])
        last = path.rstrip("/").split("/")[-1].split("?")[0]  # "literature-topics#topics2"
        slug = last.split("#")[0]
        return title if title and label.strip() in (path, path.split("#")[0], slug, last) else label

    def cite(m):
        path = m.group(1) or m.group(2)
        label = path.rstrip("/").split("/")[-1].split("?")[0] or path
        return f" ([{page_label(label, path)}]({path}))" if known(path) else ""

    text = BARE_CITATION_RE.sub(cite, text)
    text = CITATION_CODE_RE.sub("", text)
    text = TOOL_CALL_LEAK_RE.sub("", text)
    # Call fragments inside a line ("... resistance. }{ The ..."): the braces go
    text = re.sub(r"[ \t]*(?:\}\{)+[ \t]*", " ", text)
    # A leaked lookup call with its arguments ('}{"query":"BCR1","organism":"albicans"}{')
    text = re.sub(r'^[ \t]*\}?\{"[a-z_]+"\s*:[^\n]*\}\{?[ \t]*$\n?', "", text, flags=re.MULTILINE)
    # Leaked call fragments: lines of braces only ("}{") or "}Waiting for tool responses...{"
    text = re.sub(r"^[ \t]*[{}\[\]()]*[ \t]*(?:waiting for (?:the )?tool responses?\.*)?[ \t]*[{}\[\]()]*[ \t]*$\n?",
                  lambda m: m.group(0) if not re.search(r"[{}]|waiting", m.group(0), re.IGNORECASE) else "",
                  text, flags=re.MULTILINE | re.IGNORECASE)
    text = JSON_LINE_RE.sub("", text)  # the rest of a leaked call's arguments, one key per line
    text = PAREN_PATH_RE.sub(lambda m: f" ([{page_label(m.group(1), m.group(1))}]({m.group(1)}))"
                             if known(m.group(1)) else "", text)
    if main_go and len(main_go) == 1:
        line = next(iter(main_go))
        if MAIN_GO_LINE_RE.search(text):
            text = MAIN_GO_LINE_RE.sub(lambda m: line, text)
        else:
            # The model wrote the terms as prose, or left them out: the server's line goes before the cites line
            text = INLINE_MAIN_GO_RE.sub("", GO_PROSE_SENTENCE_RE.sub("", text))
            text = re.sub(r"\n{3,}", "\n\n", text).strip()
            cites = CITES_START_RE.search(text)
            text = (f"{text[:cites.start()].rstrip()}\n\n{line}\n\n{text[cites.start():].lstrip()}" if cites
                    else f"{text}\n\n{line}")
    text = SPACED_LINK_RE.sub(lambda m: f"]({m.group(1) or m.group(2)})", text)
    text = TOOL_NAME_RE.sub(lambda m: TOOL_WORDS[m.group(1).lower()], text)
    references = references or {}

    def link(m):
        if not known(m.group(2)):
            return m.group(1)
        if m.group(2) not in allowed_links:  # a CGD page no lookup returned
            return f"[{page_label(m.group(1), m.group(2))}]({m.group(2)})"
        label = page_label(m.group(1), m.group(2))
        record = references.get(m.group(2))
        if record and label.strip() == m.group(2):  # a paper labelled by its path: CGD's label
            return f"[{record['label']}]({m.group(2)})"
        return f"[{_reference_label(label, record)}]({m.group(2)})"

    text = MD_LINK_RE.sub(link, text)
    # A paper written as "Author et al. YEAR (PMID N)" gets its link and CGD's label, matched by PMID
    by_pmid = {n: (path, r) for path, r in references.items() if path in allowed_links
               for n in r["numbers"] if len(n) > 4}

    def cite_pmid(m):
        found = by_pmid.get(m.group(2))
        return f"[{found[1]['label']}]({found[0]})" if found else m.group(0)

    text = re.sub(r"(?<!\[)\b([A-Z][\w'-]+ et al\.? \d{4}) \(PMID:? ?(\d+)\)", cite_pmid, text)
    # A paper written as CGD's label without its link ("**Hoyer et al. 1998, PMID 9644209**") gets the link
    for path, record in references.items():
        if path in allowed_links:
            label = re.escape(record["label"])
            text = re.sub(rf"\*\*{label}\*\*|(?<![\[\w]){label}(?![\]\w])",
                          lambda m: f"[{record['label']}]({path})", text)

    def bare_path(m):
        path = m.group(1).rstrip(".,;:")
        tail = m.group(1)[len(path):]
        return f"[{page_label(path, path)}]({path}){tail}" if known(path) else m.group(0)

    text = BARE_PATH_RE.sub(bare_path, text)
    # "(PMID 23216650) ([CAL0000158281](/reference/CAL0000158281))": one link, labelled by the PMID
    text = re.sub(r"\(PMID:? ?(\d+)\)\s*\(\[[^\]\n]+\]\((/reference/[^)\s]+)\)\)", r"([PMID \1](\2))", text)
    # A bare GO ID the GO lookup returned gets its link ("(GO:0045117, GO:0015903)")
    text = re.sub(r"(?<![\[/\w])(GO:\d{7})(?![\]\w)])",
                  lambda m: f"[{m.group(1)}](/go/{m.group(1)})" if f"/go/{m.group(1)}" in allowed_links
                  else m.group(1), text)
    text = LINK_ROW_RE.sub("", text).strip()
    # A help page link for a tool gets the tool page too ("About the CRISPR Guide RNA Designer" -> the designer)
    for help_path in dict.fromkeys(re.findall(r"\]\((/help/[\w-]+)(?:#[^)\s]*)?\)", text)):
        tool = "/" + help_path.removeprefix("/help/")
        if tool in pages and f"]({tool})" not in text:
            text += f"\n\nOpen the tool: [{pages[tool]}]({tool})."
    # The same link twice in a row ("[CGD et al. 2010](/reference/X) [CGD et al. 2010](/reference/X)")
    text = re.sub(r"(\[([^\]\n]+)\]\(([^)\s]+)\))(?:[ \t]*(?:,|and)?[ \t]*\[\2\]\(\3\))+", r"\1", text)
    # A gene page link labelled with its own address ("[/locus/ACT1?tab=homology](/locus/ACT1?tab=homology)")
    text = re.sub(r"\[/locus/([^\]?#\s]+)(?:\?tab=(\w+))?\]\((/locus/[^)\s]+)\)",
                  lambda m: f"[{m.group(1)} {m.group(2)} tab]({m.group(3)})" if m.group(2)
                  else f"[{m.group(1)}]({m.group(3)})", text)
    # A GO term link labelled with its address ("[/go/GO:0006506](/go/GO:0006506)")
    text = re.sub(r"\[/go/(GO:\d{7})\]\((/go/GO:\d{7})\)", r"[\1](\2)", text)
    text = _page_cites(text)
    # A link followed by a bracketed link to the same page ("[Lin et al. 2013](/reference/X) ([Lin ...](/reference/X))")
    text = re.sub(r"(\[[^\]\n]+\]\(([^)\s]+)\))[ \t]*\(\[[^\]\n]+\]\(\2\)\)", r"\1", text)
    if known_ids is not None:
        in_links = {i.lower() for path in allowed_links for i in SYSTEMATIC_ID_RE.findall(path)}
        text = _drop_unknown_ids(text, known_ids | in_links)
    if gene_links:
        text = BOLD_NAME_RE.sub(lambda m: f"[{m.group(1)}]({gene_links[m.group(1).upper()]})"
                                if m.group(1).upper() in gene_links else m.group(0), text)
    return text


def _page_cites(text: str) -> str:
    """
    "CGD's description cites:" belongs to a gene description's papers. Written before help or tool pages ("...
    cites: [Download Data](/download)") it becomes "See:", and with no link at all the sentence goes.
    """
    def fix(m):
        rest = m.group(0)[m.end(1) - m.start(0):]
        if re.search(r"\]\(/reference/|\bPMID\b|\bet al\b", rest):  # papers, linked or not
            return m.group(0)
        links = MD_LINK_RE.findall(rest)
        if not links:
            return ""
        return " See: " + " and ".join(f"[{label}]({path})" for label, path in links) + "."

    text = re.sub(r"([ \t]*\**CGD['\u2019]s description[^\n]*?\bcites\b:?\**:?\**)[^\n]*", fix, text,
                  flags=re.IGNORECASE)
    return re.sub(r"(?m)^ (?=See: )", "", text)


def _real_ids(db: Session, text: Optional[str], known: set[str]) -> set[str]:
    """
    Systematic names in an answer that no lookup returned but that are real CGD genes (an example the model gives,
    such as ALS3's CR_07070C_A): kept, so only invented names (orf19.1234 for CDC28) are removed.
    """
    candidates = [i for i in SYSTEMATIC_ID_RE.findall(text or "") if i.lower() not in known]
    if not candidates or db is None:
        return set()
    try:
        return chat_tools.existing_systematic_names(db, candidates)
    except Exception as exc:  # unknown names are removed as before
        logger.warning("chat: checking systematic names failed: %s", exc)
        return set()


def _drop_unknown_ids(text: str, known: set[str]) -> str:
    """
    Remove systematic gene names that no lookup returned (and nothing in the conversation gave), like the links
    the link guard drops: the model invents example IDs ("CDC28 (orf19.1234)"). Link targets are left alone.
    """
    def drop(m):
        return m.group(0) if m.group(1).lower() in known else ""

    parts = re.split(r"(\]\([^)\s]+\))", text)  # odd parts are link targets
    for i in range(0, len(parts), 2):
        part = re.sub(rf"(?:,[ \t]*)?({SYSTEMATIC_ID_RE.pattern})", drop, parts[i], flags=re.IGNORECASE)
        part = re.sub(r"\([ \t]*,[ \t]*", "(", part)
        part = re.sub(r"(?:``|\*\*\*\*)", "", part)  # an emptied code or bold span
        part = re.sub(r"[ \t]+(?:or|and)[ \t]*(?=\))", "", part)  # "(e.g., ALS3 or )" after a removal
        parts[i] = EMPTY_PAREN_RE.sub("", part)
    return "".join(parts)


def _collect_tables(tables: list[dict], new: list[dict], links: set[str], gene_links: dict) -> None:
    """Keep a lookup's gene tables (once each) and remember their genes' locus links."""
    for table in new:
        for row in table["rows"]:
            if row.get("link"):
                links.add(row["link"])
                gene_links.setdefault(str(row["gene"]).upper(), row["link"])
        key = (table["title"], table.get("organism"))
        shown = {(t["title"], t.get("organism")) for t in tables}
        if table["total"] >= chat_tools.MIN_TABLE_ROWS and key not in shown:
            tables.append(table)


def _tidy_list_answer(text: str, openings: set[str], intros: Optional[set[str]] = None,
                      examples: Optional[list[str]] = None, tables: Optional[list[dict]] = None,
                      require_opening: bool = False) -> str:
    """
    An answer about a gene list (its table carries the sources): no "CGD's description cites" lines or ORF
    statuses in the example bullets, and the search's own opening sentence instead of the model's version of it
    (the sentence giving the gene count), so the answer always says what was searched.
    """
    opened, chosen = _apply_opening(text, openings)
    if require_opening and chosen is None:  # not an answer about the list (e.g. what a gene does)
        return text
    if chosen is None and openings:
        # The answer gives no count (it may start with the examples): the opening of the one lookup, or of the first
        # list shown when several lookups gave one (two phenotype lookups left the answer without any)
        listed = [t.get("opening") for t in tables or [] if t.get("opening") in openings]
        chosen = next(iter(openings)) if len(openings) == 1 else (listed[0] if listed else None)
        if chosen:
            opened = f"{_opening_with_note(chosen, text)}\n\n{text}"
    text = ORF_STATUS_RE.sub("", DESCRIPTION_CITES_RE.sub("", opened))
    # The examples (and their intro line) of the table the answer opens with, or of the only table that has some
    with_examples = [t for t in tables or [] if t.get("examples")]
    match = [t for t in with_examples if chosen and t.get("opening") == chosen]
    if not match and len(with_examples) == 1:
        match = with_examples
    if match:
        examples = match[0]["examples"]
        intros = {match[0]["examples_intro"]} if match[0].get("examples_intro") else intros
    if examples:
        text = _replace_examples(text, examples, next(iter(intros)) if intros and len(intros) == 1 else None)
    if intros and len(intros) == 1:
        text = _replace_examples_intro(text, next(iter(intros)))
    text = _drop_lead_claims(text, chosen)
    text = _drop_after_examples(text, examples)
    return re.sub(r"\n{3,}", "\n\n", text).strip()


# Counts the model writes as words ("has six genes")
NUMBER_WORDS = ("zero", "one", "two", "three", "four", "five", "six", "seven", "eight", "nine", "ten", "eleven",
                "twelve", "thirteen", "fourteen", "fifteen", "sixteen", "seventeen", "eighteen", "nineteen", "twenty")


def _apply_opening(text: str, openings: set[str]) -> tuple[str, Optional[str]]:
    """
    The lookup's own opening sentence in place of the model's version of it (a line up to the sentence giving
    the count), so the answer always says what was counted; GO process and regulation openings get their
    caveat. With several lookups, the one whose count appears first in the answer. Returns the text and the
    opening used (None when the answer gives no lookup's count).
    """
    found = []
    for opening in openings:
        count = re.search(r"\b(?:has|documents) ([\d,]+) (?:genes|transcription factors)\b", opening)
        if not count:
            continue
        forms = {re.escape(count.group(1)), count.group(1).replace(",", "")}
        if count.group(1).isdigit() and int(count.group(1)) < len(NUMBER_WORDS):
            forms.add(NUMBER_WORDS[int(count.group(1))])
        number = "|".join(forms)
        # The sentence ends at a period that does not follow an abbreviated genus ("C. albicans")
        # From the start of the paragraph (any line: the model may first write about the gene itself)
        first = re.compile(rf"^[^\n]*?(?<![\d,])(?:{number})(?![\d,])[^\n]*?"
                           rf"\b(?:genes|regulators|transcription[- ]factors)\b[^\n]*?(?<!\b[A-Z])\.(?=\s|$)",
                           re.MULTILINE)
        match = first.search(text)
        if match:
            found.append((match.start(), opening, first))
    if not found:
        return text, None
    _, opening, first = min(found, key=lambda f: f[0])
    full = _opening_with_note(opening, text)
    text = first.sub(lambda m: full, text, count=1)
    # The opening links the GO term, so a bare link to it at the end of a line (after the definition) repeats it
    for goid in re.findall(r"\(/go/(GO:\d+)\)", opening):
        text = re.sub(rf"(?<=\S)[ \t]*\[{goid}\]\(/go/{goid}\)[ \t]*$", "", text, flags=re.MULTILINE)
    return text, opening


def _opening_with_note(opening: str, text: str) -> str:
    """
    A GO process or regulation opening with its caveat, unless the answer already has it. A GO opening's caveat
    follows its count sentence, before what the list is made of.
    """
    if "annotated to the GO process" in opening and GO_PROCESS_NOTE not in text:
        count, *composition = COMPOSITION_START.split(opening, maxsplit=1)
        return " ".join([count, GO_PROCESS_NOTE] + composition)
    if "transcription factors that regulate" in opening and REGULATION_NOTE not in text:
        return f"{opening} {REGULATION_NOTE}"
    return opening


def _replace_examples(text: str, examples: list[str], intro: Optional[str]) -> str:
    """
    The lookup's example bullets (the top of its table, in CGD's wording) in place of the model's: its first list,
    and any lines of its own about single genes ("[BRG1](/locus/...) is an activator of EFG1."), restating the
    examples (naming two or more of them) or holding only a link.
    Without a model list, the bullets follow the model's line introducing examples (ending in a colon), or the
    opening paragraph with the intro line.
    """
    genes = re.findall(r"^- \[([^\]]+)\]", "\n".join(examples), re.MULTILINE)

    def restates_examples(line: str) -> bool:
        """
        The model's own version of the examples: a line naming two or more of the example genes, or starting with
        one in bold ("**CLN3 (C5_01100C_A)** - its protein, Cln3, is a G1 cyclin").
        """
        return (sum(1 for g in genes if re.search(rf"\b{re.escape(g)}\b", line)) >= 2
                or any(re.match(rf"\s*\*\*{re.escape(g)}\b", line) for g in genes))

    lines = [line for i, line in enumerate(text.split("\n"))
             if i == 0 or LIST_ITEM_RE.match(line)
             or not (GENE_LINE_RE.match(line) or LINK_ONLY_RE.match(line) or restates_examples(line))]
    first = next((i for i, line in enumerate(lines) if LIST_ITEM_RE.match(line)), None)
    if first is None:
        colon = next((i for i, line in enumerate(lines) if i > 0 and line.rstrip().endswith(":")), None)
        if colon is not None:
            return "\n".join(lines[:colon + 1] + examples + lines[colon + 1:])
        paragraphs = "\n".join(lines).split("\n\n", 1)
        if intro and paragraphs[0].rstrip().endswith(":"):
            # The model's own intro ends the opening ("... mention drug. Notable examples include:"): the lookup's
            # intro line replaces it rather than following it
            sentences = _split_sentences(paragraphs[0].rstrip())
            paragraphs[0] = " ".join(sentences[:-1]) if len(sentences) > 1 else paragraphs[0]
        block = "\n".join(([intro] if intro else []) + examples)
        return "\n\n".join([paragraphs[0], block] + paragraphs[1:])
    last = first
    while last + 1 < len(lines) and (LIST_ITEM_RE.match(lines[last + 1]) or not lines[last + 1].strip()
                                     and last + 2 < len(lines) and LIST_ITEM_RE.match(lines[last + 2])):
        last += 1
    return "\n".join(lines[:first] + examples + lines[last + 1:])


def _tidy_emphasis(text: str) -> str:
    """
    Bold and italics in a gene answer only where they help (the gene name opening a line, the Main GO label, an
    ORF status, species names): the model sometimes bolds phrases mid-sentence and leaves markers unclosed, which
    the page then shows as stray asterisks. Every other asterisk goes; list bullets ("* item") stay.
    """
    kept: list[str] = []

    def keep(m):
        kept.append(m.group(0))
        return f"\x00{len(kept) - 1}\x00"

    for pattern in (MD_LINK_PART_RE, KEPT_BOLD_RE, SPECIES_ITALICS_RE):
        text = pattern.sub(keep, text)
    text = re.sub(r"(?m)^([ \t]*)\*(?=[ \t])", "\\1\x01", text)  # bullets
    text = text.replace("*", "").replace("\x01", "*")
    text = re.sub(r"(?<=\S)[ \t]{2,}", " ", text)  # inside a line only: leading spaces nest list items
    return re.sub(r"\x00(\d+)\x00", lambda m: kept[int(m.group(1))], text)


def _replace_examples_intro(text: str, intro: str) -> str:
    """
    The lookup's own line before the example bullets ("Examples with the most CGD papers for this term:") in
    place of the model's ("A few of the most-studied genes are:"), so the answer says how the examples were chosen.
    Only the last sentence of the line before the first bullet is replaced, and only when it ends with a colon;
    a heading line there ("**Examples of documented regulators**", "### Examples") is replaced whole.
    """
    lines = text.split("\n")
    first = next((i for i, line in enumerate(lines) if LIST_ITEM_RE.match(line)), None)
    if first is None:
        return text
    before = next((i for i in range(first - 1, -1, -1) if lines[i].strip()), None)
    if before is not None and HEADING_LINE_RE.match(lines[before]):
        lines[before] = intro
        return "\n".join(lines)
    if before is None or not lines[before].rstrip().endswith(":"):
        return text
    sentences = re.split(r"(?<=[.!?])\s+(?=[A-Z*])", lines[before].rstrip())
    lines[before] = " ".join(sentences[:-1] + [intro])
    return "\n".join(lines)


def _drop_lead_claims(text: str, opening: Optional[str]) -> str:
    """
    Drop the model's own sentences after the lookup's opening (and its caveat and counts) on the opening's line,
    keeping only a sentence ending in a colon (the examples intro): they restated the opening's numbers, sized the
    list up in words ("many of these genes are required"), or pointed to the GO term page the opening links.
    """
    if not opening:
        return text
    count = re.search(r"\b(?:has|documents) [\d,]+ (?:genes|transcription factors)\b", opening)
    lines = text.split("\n")
    for i, line in enumerate(lines):
        if not count or count.group(0) not in line:
            continue
        # The opening's own text runs to the last of its parts found on the line
        parts = [opening, GO_PROCESS_NOTE, REGULATION_NOTE] + COMPOSITION_START.split(opening, maxsplit=1)[1:]
        end = max((line.find(p) + len(p) for p in parts if p in line), default=-1)
        if end < 0:
            return text
        rest = _split_sentences(line[end:].strip()) if line[end:].strip() else []
        # Only the examples intro stays: every other sentence of the model's there restates the opening, sizes the
        # list up in words, calls the genes required, or points to pages the opening and table already link
        kept = [r for r in rest if r.rstrip().endswith(":")]
        lines[i] = " ".join([line[:end]] + kept)
        break
    return "\n".join(lines)


def _drop_after_examples(text: str, examples: Optional[list[str]]) -> str:
    """
    Drop everything the model writes after the example bullets: the table follows them, and every closer seen there
    was filler or a claim no lookup makes ("These genes ... indicate a requirement for hyphal growth", "Thus, most
    act as activators", "For the complete set see ...", a "Reference:" line). The server writes the opening, counts,
    intro and bullets, so nothing of the answer is lost. Without the server's bullets, the model's last list ends it.
    """
    lines = text.split("\n")
    ends = [i for i, line in enumerate(lines) if examples and line in examples]
    if not ends:
        ends = [i for i, line in enumerate(lines) if LIST_ITEM_RE.match(line)]
    return "\n".join(lines[:ends[-1] + 1]) if ends else text


def _response(content: Optional[str], fallback: str, used: list[ToolUse], links: set[str],
              gene_links: dict, tables: list[dict], sources: list[dict],
              references: Optional[dict] = None, main_go: Optional[set] = None,
              openings: Optional[set] = None, intros: Optional[set] = None,
              known_ids: Optional[set] = None, papers: Optional[list[str]] = None,
              extras: Optional[set] = None, go_blocks: Optional[list[str]] = None,
              question: str = "", cites_lines: Optional[dict] = None) -> ChatResponse:
    # Answers about several genes ("do any of these genes ...") get none of the one-gene additions: Main GO line,
    # cites line, paper list (the model looked up three genes; one gene's GO, cites and papers were added)
    genes_looked_up = {str(t.arguments.get("gene", "")).upper() for t in used
                       if t.name in PER_GENE_TOOLS and t.arguments.get("gene")}
    asked_genes = {n.upper() for n in GENE_NAME_RE.findall(question) if not STRAIN_NAME_RE.fullmatch(n)}
    if asked_genes and genes_looked_up & asked_genes:
        # An ortholog the model also looked up (STE12 for "Is CPH1's function conserved?") does not make it an
        # answer about several genes
        genes_looked_up &= asked_genes
    if len(_distinct_genes(genes_looked_up)) > 1:
        main_go, cites_lines, papers = set(), {}, []
        extras = {e for e in extras or set() if not e.startswith(DRUG_BLOCK_START)}
    # A Main GO line belongs to an answer about one gene, not to a gene list or regulation answer with a table
    reply = _clean_reply(content, links, gene_links, references, None if tables else main_go, known_ids)
    both = ((_two_lists_table(tables, question) or _all_words_table(tables, question))
            if tables and BOTH_SETS_RE.search(question) else None)
    tf_table = (_transcription_factor_table(tables) if tables and TF_QUESTION_RE.search(question)
                and not any(t.name == "get_regulation" for t in used) else None)
    if both:
        # "genes ... that are also ...": the genes whose descriptions mention all the words, written by the server
        both.pop("second_title", None)
        tables = [both]  # the overlap alone: the model's other gene lists are not part of the answer
        reply = _compose_list_answer(both)
    elif tf_table:
        # "Which transcription factors ... biofilm formation": the process's genes described as transcription
        # factors, written by the server (the model's answer is about the whole list)
        tables = [tf_table] + [t for t in tables if t.get("title") != tf_table["source_title"]]
        reply = _compose_list_answer(tf_table)
    elif tables and any(t.name in GENE_LIST_TOOLS for t in used):
        reply = _tidy_list_answer(reply, openings or set(), intros, tables=tables)
        if not reply.strip():
            # No answer from the model (or one giving no count with several lists): the first list's own
            first = next((t for t in tables if t.get("opening") and t.get("examples")), None)
            reply = _compose_list_answer(first) if first else reply
    elif tables and openings:
        # A regulation lookup: tidied as a gene list only when the answer gives its count (a list answer)
        tidied = _tidy_list_answer(reply, openings, intros, tables=tables, require_opening=True)
        reply = tidied if tidied != reply else _drop_gene_link_lines(_tidy_emphasis(reply))
    else:
        reply = _drop_gene_link_lines(_tidy_emphasis(reply))
        reply = _drop_repeated_cites(_drop_main_go_restatement(_drop_conclusions(_tidy_gene_prose(reply))))
        if any(e.startswith(DRUG_BLOCK_START) for e in extras or ()):
            reply = _drop_drug_section(reply)  # the server's drug line replaces the model's version
        if extras or (papers and len(papers) == 1):
            reply = _drop_missing_claims(reply)  # the server adds what the model said CGD lacked
        reply = _with_gene_facts(_model_text_before_main_go(reply), extras)
        reply = _with_go_block(reply, go_blocks)
        if reply and cites_lines and len(cites_lines) == 1 and not CITES_LINE_RE.search(reply):
            # A one-gene answer that left out the description's citations: CGD's own line
            reply = f"{reply}\n\n{next(iter(cites_lines.values()))}"
        reply = _with_papers(reply, papers)
    for table in tables:
        table.pop("source_title", None)
    return ChatResponse(reply=reply or fallback,
                        tools_used=used,
                        sources=[Source(**s) for s in sources],
                        tables=[GeneTable(**t) for t in tables[:MAX_TABLES]], model=settings.llm_model)


# Words of a two-set question that name neither set ("List all the genes ... that are also ... during ...")
SET_QUESTION_FILLER = {"list", "all", "the", "genes", "gene", "that", "are", "also", "both", "during", "and", "which",
                       "what", "show", "give", "those", "these", "were", "under", "conditions", "condition", "candida",
                       "albicans", "with", "for", "from", "have", "has", "been", "find", "there", "any", "well"}


def _other_set_words(question: str, first_title: str) -> str:
    """The question's words for the set the first list does not cover ("hyphal growth")."""
    text = EXPRESSION_RE.sub(" ", BOTH_SETS_RE.sub(" ", question.lower()))
    covered = first_title.lower()
    words = [w for w in re.findall(r"[a-z][a-z-]{2,}", text)
             if w not in SET_QUESTION_FILLER and chat_tools._stem(w) not in covered]
    return " ".join(dict.fromkeys(words))


ONE_LIST_NOTE = ("The question asks for genes in two sets, but the lookups gave one list only, so this is not the "
                 "overlap asked for; the list below is one of the two.")


def _with_second_list(db: Session, response: ChatResponse, question: str) -> ChatResponse:
    """
    A "genes in X that are also in Y" answer with one gene list: when the model looked up the other set's GO term
    but not its genes, the server fetches that term's genes and gives the overlap; otherwise the answer says it is
    not the overlap asked for.
    """
    if not BOTH_SETS_RE.search(question):
        return response
    lists = [t for t in response.tables if t.title.startswith("Genes ") and not t.title.startswith("Genes in both")]
    overlap = re.compile(r"Genes in both|Genes whose description mentions \S+ and ")
    if not lists or any(overlap.match(t.title) for t in response.tables):
        return response  # already an overlap (of two lists, or of the words in descriptions)
    first = lists[0].model_dump()
    # The other set: a GO term the model looked up (name and count only), else the question's own words that the
    # first list does not cover ("hyphal growth" beside the oxidative-stress list; an exact GO term name gives
    # that term's genes)
    searches = [("genes_with_go_term", {"goid": str(t.arguments["goid"])}, f"genes annotated to {t.arguments['goid']}",
                 f"/go/{t.arguments['goid']}") for t in response.tools_used
                if t.name == "get_go_term" and t.arguments.get("goid")]
    words = _other_set_words(question, " ".join(t.title for t in lists))  # lists of the same set cover one set
    if words:
        species = SPECIES_WORD_RE.search(first.get("organism") or "")
        searches.append(("find_genes", {"keywords": words, **({"organism": species.group(1).lower()} if species
                                                              else {})}, f"gene search: {words}", None))
    for name, args, label, link in searches:
        _, fetched = chat_tools.run_tool_with_tables(db, name, args)
        second = next((t for t in fetched if t.get("rows")), None)
        if not second or second["title"] == first["title"]:
            continue
        both = _two_lists_table([first, second], question)
        if both:
            both.pop("second_title", None)
            both.pop("source_title", None)
            sources = list(response.sources) + [Source(label=label, link=link)]
            return response.model_copy(update={"reply": _compose_list_answer(both), "tables": [GeneTable(**both)],
                                               "sources": sources})
    if response.reply.startswith(ONE_LIST_NOTE):
        return response
    return response.model_copy(update={"reply": f"{ONE_LIST_NOTE}\n\n{response.reply}"})


# A gene-list question about conservation in another species ("conserved between C. albicans and C. parapsilosis")
CONSERVED_QUESTION_RE = re.compile(r"\b(?:conserved|conservation|orthologs?|orthologues?|homologs?|counterparts?|"
                                   r"shared (?:with|between|by)|also (?:present|found) in)\b", re.IGNORECASE)
CGD_SPECIES_RE = re.compile(r"\b(albicans|glabrata|parapsilosis|tropicalis|auris|dubliniensis)\b", re.IGNORECASE)


def _with_conservation(db: Session, response: ChatResponse, question: str) -> ChatResponse:
    """
    "Which biofilm genes are conserved between C. albicans and C. parapsilosis?": the answer's gene list kept to the
    genes with an ortholog in the other species (CGD's ortholog data), with an ortholog column, and the answer
    written by the server (the model's answer was about the whole list).
    """
    if not response.tables or not CONSERVED_QUESTION_RE.search(question):
        return response
    source = response.tables[0]
    list_species = (source.organism or "").split()[1:2]
    own = [x.lower() for x in list_species]
    targets = [w.lower() for w in CGD_SPECIES_RE.findall(question) if w.lower() not in own]
    if not targets or not source.rows:
        return response
    try:
        target, found = chat_tools.orthologs_in(db, [r.get("systematic_name") for r in source.rows], targets[0])
    except Exception as exc:  # the answer stands as the model wrote it
        logger.warning("chat: ortholog filter failed: %s", exc)
        return response
    if not target:
        return response
    target_short = " ".join(target.split()[:2])
    rows = [{**r, "ortholog": found[r["systematic_name"]]} for r in source.rows
            if r.get("systematic_name") in found]
    species = " ".join((source.organism or "").split()[:2])
    what = re.sub(r"\((GO:\d{7})\)", r"([\1](/go/\1))", source.title[0].lower() + source.title[1:])
    shown = len(source.rows)
    of = (f"Of the {source.total:,} *{species}* {what}" if shown >= source.total
          else f"Of the first {shown:,} of the {source.total:,} *{species}* {what}")
    opening = (f"{of}, {len(rows):,} {'has' if len(rows) == 1 else 'have'} an ortholog in *{target_short}* in "
               f"CGD's ortholog data (as on the gene pages' homology tab).")

    def bullet(r):
        named = f" ({r['systematic_name']})" if r["gene"] != r["systematic_name"] else ""
        return f"- [{r['gene']}]({r['link']}){named} - *{target_short}* ortholog: {r['ortholog']}"

    examples = [bullet(r) for r in rows[:chat_tools.EXAMPLE_GENES] if r.get("link")]
    reply = opening + ("\n\nExamples, in the list's order:\n" + "\n".join(examples) if examples else "")
    genus, _, epithet = target_short.partition(" ")
    columns = list(source.columns) + [{"field": "ortholog", "header": f"{genus[:1]}. {epithet} ortholog"}]
    table = GeneTable(title=f"{source.title}, with an ortholog in {target_short}", organism=source.organism,
                      total=len(rows), columns=columns, rows=rows, workbench=None)
    sources = list(response.sources) + [Source(label=f"orthologs in {target_short} (CGD ortholog data)")]
    others = [t for t in response.tables[1:] if t.title != source.title]  # the same list again goes
    return response.model_copy(update={"reply": reply, "tables": [table] + others,
                                       "sources": sources})


# A paper link labelled only by its CGD reference ID (or path): "[CAL0000158281](/reference/CAL0000158281)"
ID_LABELLED_REF_RE = re.compile(r"\[(?:/reference/)?(CAL\d+)\]\(/reference/\1\)")
# ... or by a generic word ("PMID 42141906 - [link](/reference/CAL0000270529)")
GENERIC_LABELLED_REF_RE = re.compile(r"\[(?:link|here|source|reference|paper|article|CGD|PMID:?\s*\d+)\]"
                                     r"\(/reference/(CAL\d+)\)", re.IGNORECASE)


def _cites_lines(result: str) -> dict[str, str]:
    """A gene summary's "CGD's description cites" line (its newest and oldest description papers), by gene."""
    try:
        data = json.loads(result)
    except ValueError:
        return {}
    if not isinstance(data, dict):
        return {}
    entries = [(org, d) for org, d in data.items() if isinstance(d, dict) and d.get("description_references")]
    if not entries:
        return {}
    org, d = next(((o, x) for o, x in entries if o.startswith("Candida albicans")), entries[0])
    refs = [f"[{r['label']}]({r['link']})" for r in d["description_references"][:2]]
    gene = (d.get("gene_name") or d.get("systematic_name") or org).upper()
    return {gene: f"CGD's description cites: {', '.join(refs)}."}


# ... with or without brackets around the PMID ("Nobile et al. 2012 (PMID 22265407)", "Sun et al. 2023 PMID 36723430")
UNLINKED_PMID_CITATION_RE = re.compile(r"(?<!\[)\b([A-Z][\w'-]+ et al\.?,? \d{4}),? \(?PMID:? ?(\d+)\)?")


# A paper given by its title and PMID, unlinked ("cites: ACPR, a STE12 homologue ... (PMID 7802635) and ...")
UNLINKED_TITLE_PMID_RE = re.compile(r"(?:(?<=: )|(?<= and )|(?<=; ))([A-Z][^()\[\]\n]{10,250}?) \(PMID:? ?(\d+)\)")


def _with_pmid_links(db: Session, response: ChatResponse) -> ChatResponse:
    """A citation left unlinked ("Nobile et al. 2012 (PMID 22265407)") gets its CGD reference link by PMID."""
    found = UNLINKED_PMID_CITATION_RE.findall(response.reply)
    if not found and not UNLINKED_TITLE_PMID_RE.search(response.reply):
        return response
    try:
        refs = chat_tools.references_by_pmid(db, [int(pmid) for _, pmid in found])
    except Exception as exc:  # the citation stays as text
        logger.warning("chat: PMID links failed: %s", exc)
        return response

    def link(m):
        ref = refs.get(int(m.group(2)))
        return f"[{ref[1]}](/reference/{ref[0]})" if ref else m.group(0)

    reply = UNLINKED_PMID_CITATION_RE.sub(link, response.reply)
    titled = UNLINKED_TITLE_PMID_RE.findall(reply)
    if titled:
        try:
            refs.update(chat_tools.references_by_pmid(db, [int(pmid) for _, pmid in titled]))
        except Exception as exc:  # the titles stay as text
            logger.warning("chat: PMID title links failed: %s", exc)

        def link_title(m):  # "ACPR, a STE12 homologue ... (PMID 7802635)": the title links to the paper
            ref = refs.get(int(m.group(2)))
            return f"[{m.group(1).strip()}, PMID {m.group(2)}](/reference/{ref[0]})" if ref else m.group(0)

        reply = UNLINKED_TITLE_PMID_RE.sub(link_title, reply)
    return response.model_copy(update={"reply": reply})


def _with_reference_labels(db: Session, response: ChatResponse) -> ChatResponse:
    """
    Paper links the model labelled with a CGD reference ID get the paper's citation from CGD's reference table
    (papers from a site search come without one).
    """
    response = _with_pmid_links(db, response)
    ids = ID_LABELLED_REF_RE.findall(response.reply) + GENERIC_LABELLED_REF_RE.findall(response.reply)
    if not ids:
        return response
    try:
        labels = chat_tools.reference_labels(db, ids)
    except Exception as exc:  # the answer stands with ID labels
        logger.warning("chat: reference labels failed: %s", exc)
        return response

    def relabel(m):
        return f"[{labels[m.group(1)]}](/reference/{m.group(1)})" if m.group(1) in labels else m.group(0)

    reply = GENERIC_LABELLED_REF_RE.sub(relabel, ID_LABELLED_REF_RE.sub(relabel, response.reply))
    return response.model_copy(update={"reply": reply})


# "Which literature topic tags are associated with ... (such as fluconazole)?"
TOPIC_TAG_QUESTION_RE = re.compile(r"\b(?:literature )?topics?(?: tags?)?\b", re.IGNORECASE)
TERM_IN_QUESTION_RE = re.compile(r"such as ([\w-]+(?: [\w-]+)?)\)?|[\"\u201c]([^\"\u201d]{3,40})[\"\u201d]|"
                                 r"\(([\w-]{3,30})\)", re.IGNORECASE)


# "How do I use / how to ... <CGD tool>?": answered from the tool's own help page (the model added buttons, vectors
# and file formats the help pages do not have)
HOWTO_QUESTION_RE = re.compile(r"\bhow (?:do|can|should) (?:i|you|we)\b|\bhow to\b|\bsteps? (?:to|for)\b|"
                               r"\binstructions?\b|\bguide me\b", re.IGNORECASE)
TOOL_HELP_PAGES = (  # (question words, help page, tool page)
    (r"\bbatch download\b", "/help/batch-download", "/batch-download"),
    (r"\bgo term finder\b|\b(?:go|gene ontology)(?: terms?)? enrichment\b|\benriched (?:go|gene ontology) terms?\b|"
     r"\benrichment (?:for|of|in) (?:go|gene ontology)\b", "/help/go-term-finder", "/go-term-finder"),
    (r"\bcrispr\b|\bsgrnas?\b|\bguide rnas?\b", "/help/crispr", "/crispr"),
    (r"\bblast\b", "/help/blast", "/blast"),
    (r"\bpatmatch\b|\bpattern match", "/help/patmatch", "/patmatch"),
    (r"\bgene list workbench\b", "/help/gene-list-workbench", "/gene-list-workbench"),
    (r"\bwebprimer\b|\bprimer design\b|\bdesign primers?\b", "/help/webprimer", "/webprimer"),
)
HOWTO_INTRO_RE = re.compile(r"^(?:description|overview|background|uses & input)", re.IGNORECASE)
HOWTO_STEPS_RE = re.compile(r"quick start|^using\b|^step\b|query page|building|input|choosing|^\d+\.|"
                            r"dna source|primers\b", re.IGNORECASE)


def _sentences_upto(text: str, limit: int) -> str:
    """Whole sentences of a help text up to about ``limit`` characters."""
    out = ""
    for sentence in SENTENCE_SPLIT_RE.split(text.strip()):
        if out and len(out) + len(sentence) > limit:
            return out + " ..."
        out = f"{out} {sentence}".strip()
    return out


SENTENCE_SPLIT_RE = re.compile(r"(?<!\b[A-Z]\.)(?<=[.!?])\s+")
STEP_MARK_RE = re.compile(r"(?=\bStep \d+[:.]\s)")
# A short "Label:" heading run on after the previous step ("... a DNA sequence directly Select organism: Choose ...")
# (a capitalized word, not an acronym like PAM, then up to three more words)
RUN_ON_LABEL_RE = re.compile(r"\"?[A-Z][a-z][^\s:.]*(?:\s+[^\s:.]+){0,3}:\s")


def _howto_steps(text: str) -> tuple[str, list[str]]:
    """A help section's text as (text before the steps, steps), split at "Step N:" or at run-on "Label:" headings."""
    parts = [p.strip() for p in STEP_MARK_RE.split(text) if p.strip()]
    if len(parts) >= 3 or (len(parts) == 2 and parts[0].startswith("Step")):
        head = "" if parts[0].startswith("Step") else parts.pop(0)
        return head, parts
    starts = [m.start() for m in RUN_ON_LABEL_RE.finditer(text)
              if m.start() == 0 or re.match(r"[A-Za-z0-9)\"']\s", text[m.start() - 2:m.start()])]
    if starts and starts[0] != 0:
        starts.insert(0, 0)
    parts = [text[a:b].strip() for a, b in zip(starts, starts[1:] + [len(text)])]
    if len(parts) >= 3:
        return "", parts
    return text, []


LEAD_CONNECTIVE_RE = re.compile(r"^(?:However|Thus|Therefore|In addition|Additionally|Also|Moreover|Furthermore|"
                                r"Instead|Similarly|Hence),\s*")
# An opening sentence that already says what the tool does ("This resource allows simultaneous retrieval of ...")
DESCRIBES_TOOL_RE = re.compile(r"\b(?:allows?|lets you|enables?|is a tool|designed to|this (?:resource|tool))\b",
                               re.IGNORECASE)


def _howto_lead(text: str, tool: str) -> str:
    """
    What the tool does: the help intro from the first sentence that names the tool (with the sentence before it when
    that one says "allows you to do this"), else the intro's opening.
    """
    sentences = SENTENCE_SPLIT_RE.split(text.strip())
    i = next((n for n, x in enumerate(sentences) if tool.lower() in x.lower()), None)
    if i is None or i == 0 or DESCRIBES_TOOL_RE.search(sentences[0]):
        return _sentences_upto(text, 420)
    if re.search(r"\b(?:this|these|that|it)\.?$", sentences[i].rstrip(".")) or len(sentences[i]) < 60:
        i -= 1
    lead = _sentences_upto(" ".join(sentences[i:]), 420)
    # Started mid-paragraph: "However, for many purposes ..." -> "For many purposes ..."
    lead = LEAD_CONNECTIVE_RE.sub("", lead)
    return lead[:1].upper() + lead[1:]


def _workbench_enrichment_line() -> Optional[str]:
    """The Gene List Workbench's own sentence on its enrichment tabs, as the other way to test a gene list."""
    sec = next((x for x in chat_tools._help_sections()[0] if x.get("path") == "/help/gene-list-workbench"
                and x.get("section") == "Enrichment tabs" and x.get("text")), None)
    if not sec:
        return None
    first = SENTENCE_SPLIT_RE.split(sec["text"].strip())[0]
    link = f"/help/gene-list-workbench#{sec['anchor']}" if sec.get("anchor") else "/help/gene-list-workbench"
    return (f"Also: the [Gene List Workbench](/gene-list-workbench) tests a pasted list in its "
            f"[enrichment tabs]({link}): \"{first}\"")


def _answer_tool_howto(question: str) -> Optional[ChatResponse]:
    """
    "How to batch download ...", "How to use GO Term Finder ...", "How to design CRISPR sgRNA ...": the tool's help
    page in its own words (what the tool does, then its how-to sections), with links to the help page and the tool.
    """
    if not HOWTO_QUESTION_RE.search(question):
        return None
    matches = [(h, t) for pattern, h, t in TOOL_HELP_PAGES if re.search(pattern, question, re.IGNORECASE)]
    if re.search(r"\bmotifs?\b|\bpattern", question, re.IGNORECASE):
        # BLAST's own help: "best used for sequence similarity searching, rather than for motif searching"
        matches.sort(key=lambda m: m[0] != "/help/patmatch")
    match = matches[0] if matches else None
    if not match:
        return None
    help_path, tool_path = match
    sections = []
    for sec in chat_tools._help_sections()[0]:
        if sec.get("path") != help_path or not sec.get("text"):
            continue
        if sections and (sections[-1].get("section") or "") == (sec.get("section") or ""):
            # A section stored in pieces ("Using BLAST" three times): one entry
            sections[-1] = {**sections[-1], "text": f"{sections[-1]['text']} {sec['text']}"}
        else:
            sections.append(dict(sec))
    if not sections:
        return None
    pages = chat_tools.site_pages()
    title = pages.get(help_path, help_path)
    tool_title = pages.get(tool_path, title)
    intro = next((x for x in sections if HOWTO_INTRO_RE.match(x.get("section") or "")), None) or sections[0]
    steps, seen, total = [], set(), 0
    for sec in sections:
        name = (sec.get("section") or "").strip()
        if sec is intro or not HOWTO_STEPS_RE.search(name) or total > 2600:
            continue
        head, items = _howto_steps(sec["text"])
        head = _sentences_upto(head, 300 if items else 650)
        items = [_sentences_upto(x, 320) for x in items]
        if (head, tuple(items)) in seen:
            continue
        seen.add((head, tuple(items)))
        total += len(head) + sum(len(x) for x in items)
        link = f"{help_path}#{sec['anchor']}" if sec.get("anchor") else help_path
        label = f"**[{name}]({link}):**" if name else ""
        steps.append("\n".join([f"- {label} {head}".rstrip()] + [f"  - {x}" for x in items]))
    if not steps:
        return None
    lead = _howto_lead(intro["text"], tool_title)
    parts = [f"From CGD's [{tool_title} help page]({help_path}): {lead}", "\n".join(steps),
             f"The [help page]({help_path}) has the full instructions. Open the tool: [{tool_title}]({tool_path})."]
    sources = [Source(label=f"CGD help: {title}", link=help_path), Source(label=tool_title, link=tool_path)]
    if help_path == "/help/patmatch" and any(h == "/help/blast" for h, _ in matches):
        parts.append("For sequence similarity rather than an exact motif, use [BLAST](/blast) "
                     "([BLAST help](/help/blast)); its help notes it is best used for similarity searching, rather "
                     "than for motif searching.")
    if help_path == "/help/go-term-finder":
        alternative = _workbench_enrichment_line()
        if alternative:
            parts.append(alternative)
            sources.append(Source(label="CGD help: Gene List Workbench", link="/help/gene-list-workbench"))
    reply = "\n\n".join(parts)
    return ChatResponse(reply=reply, model=settings.llm_model, sources=sources,
                        tools_used=[ToolUse(name="search_help", arguments={"query": tool_title})])


# "Which gene corresponds to orf19.610, and what is its current Assembly 22 identifier?": written by the server (the
# model gave the CGDID as the Assembly 22 identifier)
OLD_NAME_RE = re.compile(r"\b(orf19\.\d+(?:\.\d+)?)\b", re.IGNORECASE)
NEW_NAME_QUESTION_RE = re.compile(r"assembly\s*22|\bA22\b|\bcurrent\b|\bnew (?:name|identifier|id)\b|systematic name|"
                                  r"\bidentifier\b|\bcorrespond|\b(?:which|what) gene\b|\brenamed\b|\bmaps? to\b",
                                  re.IGNORECASE)


def _answer_old_name(db: Session, question: str) -> Optional[ChatResponse]:
    """An Assembly 19 name (orf19.610) and what it is now: the gene, its Assembly 22 names (A and B alleles), CGDID,
    description, Main GO and the description's papers."""
    found = OLD_NAME_RE.search(question)
    if not found or not NEW_NAME_QUESTION_RE.search(question):
        return None
    old = found.group(1).lower()
    data = chat_tools.get_gene(db, old, "albicans")
    gene = next((v for k, v in data.items() if k.startswith("Candida albicans")), None) if not data.get("error") \
        else None
    if not gene or not gene.get("systematic_name"):
        return None
    name, systematic = gene.get("gene_name"), gene["systematic_name"]
    link = gene.get("link") or f"/locus/{systematic}"
    shown = f"**[{name}]({link})**" if name else f"**[{systematic}]({link})**"
    b_allele = (systematic[:-2] + "_B") if systematic.endswith("_A") else None
    b_allele = b_allele if b_allele and b_allele in (gene.get("aliases") or []) else None
    lines = [f"**{old}** is the Assembly 19 name of {shown}. Its current Assembly 22 systematic name is {systematic}"
             + (f" (allele B: {b_allele})" if b_allele else "")
             + (f"; its CGDID is {gene['cgdid']}." if gene.get("cgdid") else ".")]
    if gene.get("description"):
        lines.append(f"CGD's description: {gene['description']}")
    go = chat_tools.get_go_annotations(db, systematic, "albicans")
    main = next((v.get("main_go_processes") for v in go.values() if isinstance(v, dict)
                 and v.get("main_go_processes")), None) if isinstance(go, dict) and not go.get("error") else None
    if main:
        lines.append(main)
    refs = gene.get("description_references") or []
    if refs:
        lines.append("CGD's description cites: " + ", ".join(f"[{r['label']}]({r['link']})" for r in refs[:2]) + ".")
    label = name or systematic
    return ChatResponse(reply="\n\n".join(lines), model=settings.llm_model,
                        tools_used=[ToolUse(name="get_gene", arguments={"gene": old, "organism": "albicans"})],
                        sources=[Source(label=f"{label} gene summary", link=link)])


# "What are the orthologs of C. albicans TAC1 in C. auris, C. glabrata, and C. parapsilosis?": CGD's ortholog data,
# written by the server (the model named C. glabrata HAL9 after the S. cerevisiae ortholog; CGD's is ZCF15)
ORTHOLOG_QUESTION_RE = re.compile(r"\b(?:orthologs?|orthologues?|homologs?|homologues?|best hits?)\b", re.IGNORECASE)
# Questions that ask more than which genes they are stay with the model
ORTHOLOG_MORE_RE = re.compile(r"\b(?:function\w*|conserv\w*|differ\w*|compar\w*|role|similar\w*|why|how)\b",
                              re.IGNORECASE)
CEREVISIAE_RE = re.compile(r"\bcerevisiae\b|\bbudding yeast\b|\bSGD\b", re.IGNORECASE)


def _ortholog_line(db: Session, entry: dict) -> Optional[str]:
    """One ortholog as a list item: species, linked name, systematic name, status and CGD description."""
    org = entry.get("organism") or ""
    name, _, systematic = (entry.get("id") or "").rpartition("/")
    systematic = systematic or name
    words = org.split()
    species = f"*{words[0][0]}. {words[1]}* {' '.join(words[2:])}".strip() if len(words) > 1 else org
    if org.startswith("Saccharomyces cerevisiae"):
        link = f"/sc/locus/{systematic}"
        sgd = chat_tools.sgd_gene_summary(systematic)
        name = name or (sgd or {}).get("gene") if (sgd or {}).get("gene") != systematic else name
        shown = f"[{name}]({link}) ({systematic})" if name else f"[{systematic}]({link})"
        return f"- {species}: {shown}" + (f" - SGD: {sgd['description']}" if sgd and sgd.get("description") else "")
    if entry.get("source") != "CGD":
        return None
    shown = f"[{name}](/locus/{systematic}) ({systematic})" if name else f"[{systematic}](/locus/{systematic})"
    status = (entry.get("status") or "").capitalize()
    description = ""
    try:
        gene = chat_tools.get_gene(db, systematic, words[1] if len(words) > 1 else None)
        found = next((v for k, v in gene.items() if k == org), None) if isinstance(gene, dict) else None
        description = (found or {}).get("description") or ""
    except Exception as exc:  # the line stays without the description
        logger.warning("chat: no description for ortholog %s: %s", systematic, exc)
    return f"- {species}: {shown}" + (f", {status}" if status else "") + (f" - {description}" if description else "")


def _ortholog_lines(db: Session, question: str) -> Optional[tuple[str, list[str], str]]:
    """The named C. albicans gene, its orthologs as list items (the species asked about, else all CGD species and
    S. cerevisiae) and its Homology tab."""
    names = [n for n in GENE_NAME_RE.findall(question) if not STRAIN_NAME_RE.fullmatch(n)]
    if len(set(names)) != 1:
        return None
    data = chat_tools.get_orthologs(db, names[0], "albicans")
    entry = next((v for k, v in data.items() if k.startswith("Candida albicans")), None) \
        if isinstance(data, dict) and not data.get("error") else None
    if not entry:
        return None
    asked = {w.lower() for w in SPECIES_WORD_RE.findall(question)}
    if CEREVISIAE_RE.search(question):
        asked.add("cerevisiae")
    orthologs = entry.get("orthologs") or []
    if asked:
        lines = []
        for species in sorted(asked):
            match = next((o for o in orthologs if species in (o.get("organism") or "").lower()), None)
            line = _ortholog_line(db, match) if match else None
            label = "S. cerevisiae" if species == "cerevisiae" else f"C. {species}"
            lines.append(line or f"- *{label}*: no ortholog in CGD's ortholog data.")
    else:
        lines = [x for x in (_ortholog_line(db, o) for o in orthologs) if x]
    gene = names[0].upper()
    if LACKS_QUESTION_RE.search(question) or ONE_TO_ONE_RE.search(question):
        hits = _best_hits(db, names[0])
        if LACKS_QUESTION_RE.search(question):
            missing = [sp for sp in MAIN_SPECIES if not any(sp in (o.get("organism") or "").lower() and
                                                            o.get("source") == "CGD" for o in orthologs)]
            if missing:
                lines.append("- **No ortholog in CGD's data:** " + "; ".join(
                    f"*C. {sp}*" + (f" (BLAST best hit {hits[sp]}, not an ortholog)" if sp in hits else "")
                    for sp in missing) + ".")
        if ONE_TO_ONE_RE.search(question):
            differ = []
            for sp, hit in hits.items():
                ortholog = next((o for o in orthologs if sp in (o.get("organism") or "").lower()), None)
                if ortholog and ortholog.get("id", "").rpartition("/")[2] not in hit:
                    differ.append(f"*C. {sp}* {hit}")
            # A same-named gene in an asked species that lists this gene among its own orthologs (C. glabrata
            # FKS1 for C. albicans FKS1, whose CGOB ortholog there is FKS2): not 1-to-1 in that species
            extra = []
            for sp in sorted({w.lower() for w in SPECIES_WORD_RE.findall(question)}):
                ortholog = next((o for o in orthologs if sp in (o.get("organism") or "").lower()), None)
                try:
                    other = chat_tools.get_orthologs(db, names[0], sp)
                except Exception:  # noqa: BLE001 - the line stays without it
                    other = None
                found = next(((k, v) for k, v in (other or {}).items() if isinstance(v, dict) and sp in k.lower()),
                             None) if isinstance(other, dict) and not other.get("error") else None
                if not found:
                    continue
                org, data = found
                own = (data.get("homology_page") or "").split("/locus/")[-1].split("?")[0]
                if ortholog and own and own in (ortholog.get("id") or ""):
                    continue
                lists_back = any((o.get("organism") or "").startswith("Candida albicans SC5314")
                                 for o in data.get("orthologs") or [])
                if lists_back:
                    extra.append(f"*C. {sp}* {names[0].upper()} ({own}) also lists *C. albicans* {gene} among its "
                                 "orthologs")
            one = not extra
            lines.append(("- CGD's CGOB data lists **one ortholog per species** for " + gene + "." if one else
                          "- **Not 1-to-1 in every species:** " + "; ".join(extra) + ", besides the ortholog above.")
                         + (" BLAST best hits that differ from the ortholog: " + "; ".join(differ) + "."
                            if differ else ""))
    return (gene, lines, entry.get("homology_page") or f"/locus/{gene}?tab=homology") if lines else None


LACKS_QUESTION_RE = re.compile(r"\b(?:do not|don't|lack\w*|without|missing|absent|no ortholog)", re.IGNORECASE)
ONE_TO_ONE_RE = re.compile(r"\b(?:1[- ]to[- ]1|one[- ]to[- ]one|1:1)\b", re.IGNORECASE)
MAIN_SPECIES = ("auris", "glabrata", "parapsilosis", "tropicalis", "dubliniensis")


def _best_hits(db: Session, gene: str) -> dict[str, str]:
    """Species word -> the C. albicans gene's BLAST best hit there ("FKS1 (CAGL0G01034g)"), from its Homology tab."""
    try:
        # by systematic name: the homology lookup does not resolve aliases (FKS1 -> GSC1)
        info = chat_tools.get_gene(db, gene, "albicans")
        name = next((v.get("systematic_name") for k, v in info.items() if k.startswith("Candida albicans")
                     and isinstance(v, dict)), None) if isinstance(info, dict) and not info.get("error") else None
        results, _ = chat_tools._per_gene(db, chat_tools.locus_service.get_locus_homology_details, name or gene,
                                          "albicans")
    except Exception as exc:  # no best hits shown
        logger.warning("chat: no best hits for %s: %s", gene, exc)
        return {}
    entry = next((v for k, v in (results or {}).items() if k.startswith("Candida albicans")), {}) or {}
    out = {}
    for org, hits in ((entry.get("best_hits_cgd") or {}).get("by_species") or {}).items():
        sp = next((w for w in MAIN_SPECIES if w in org.lower()), None)
        if sp and hits:
            h = hits[0]
            out[sp] = f"{h['gene_name']} ({h['feature_name']})" if h.get("gene_name") else h["feature_name"]
    return out


def _answer_orthologs(db: Session, question: str) -> Optional[ChatResponse]:
    """The orthologs of a named C. albicans gene in the species asked about (all CGD species and S. cerevisiae when
    none is named), from the gene's homology data."""
    # (a 1-to-1 question is answered from the data alone: the model contradicted CGD's ortholog groups)
    if not ORTHOLOG_QUESTION_RE.search(question) or (ORTHOLOG_MORE_RE.search(question)
                                                     and not ONE_TO_ONE_RE.search(question)):
        return None
    found = _ortholog_lines(db, question)
    if not found:
        return None
    gene, lines, homology = found
    reply = (f"Orthologs of *C. albicans* **[{gene}](/locus/{gene})** in CGD's ortholog data (CGOB ortholog groups):"
             f"\n\n" + "\n".join(lines) + f"\n\nAll of {gene}'s orthologs and best hits are on its "
             f"[Homology tab]({homology}).")
    return ChatResponse(reply=reply, model=settings.llm_model,
                        tools_used=[ToolUse(name="get_orthologs", arguments={"gene": gene})],
                        sources=[Source(label=f"{gene} orthologs", link=homology)])


def _with_ortholog_block(db: Session, response: ChatResponse, question: str) -> ChatResponse:
    """
    An ortholog question that asks more ("... and is its function conserved?") keeps the model's answer, with the
    orthologs from CGD's data after its opening; its claims that CGD lacks the ortholog's page or data go (CGD has
    S. cerevisiae gene pages).
    """
    if not ORTHOLOG_QUESTION_RE.search(question) or not ORTHOLOG_MORE_RE.search(question):
        return response
    try:
        found = _ortholog_lines(db, question)
    except Exception as exc:  # the model's answer stands
        logger.warning("chat: no ortholog block: %s", exc)
        return response
    if not found:
        return response
    gene, lines, homology = found
    block = (f"**Orthologs of {gene} in CGD's data:**\n" + "\n".join(lines)
             + f"\n\nAll of {gene}'s orthologs and best hits are on its [Homology tab]({homology}).")
    text = _drop_missing_claims(response.reply)
    if ONE_TO_ONE_RE.search(question):
        # "C. glabrata - two orthologs, FKS1 and FKS2": CGD's ortholog data has one per species
        many = re.compile(r"\b(?:two|multiple|several|2)\s+(?:co-?)?orthologs?\b", re.IGNORECASE)
        text = "\n".join(line for line in text.split("\n") if not many.search(line))
    paragraphs = text.split("\n\n")
    # The model's own pointer to the Homology tab repeats the block's line
    paragraphs = [p for p in paragraphs if not (re.search(r"Homology tab", p) and len(p) < 220
                                                and not p.lstrip().startswith(("-", "*")))]
    first = paragraphs[0] if paragraphs else ""
    if first and not re.search(r"[.!?:)]\s*$", first.strip()) and "\n" not in first and len(first) < 120:
        # A heading fragment ("Saccharomyces cerevisiae ortholog of Candida albicans TUP1"): the block's own
        # heading says it, so the fragment goes
        paragraphs = paragraphs[1:]
    reply = "\n\n".join(paragraphs[:1] + [block] + paragraphs[1:]) if paragraphs and first in paragraphs[:1] \
        else "\n\n".join([block] + paragraphs)
    return response.model_copy(update={"reply": reply})


# "What does the S. cerevisiae ortholog of CPH1 do, and is its function conserved?": CGD's description of the Candida
# gene beside SGD's of its CGOB ortholog (the model judged conservation itself and said CGD had no STE12 page)
SC_ORTHOLOG_QUESTION_RE = re.compile(r"\b(?:cerevisiae|budding yeast|baker'?s yeast|SGD)\b", re.IGNORECASE)
SC_FUNCTION_RE = re.compile(r"\b(?:do|does|doing|function\w*|role|conserv\w*|compar\w*|differ\w*|similar\w*|"
                            r"phenotypes?|what is known|tell me about|counterpart)\b", re.IGNORECASE)


def _answer_sc_ortholog_function(db: Session, question: str) -> Optional[ChatResponse]:
    """The S. cerevisiae ortholog of a named Candida gene (CGD's ortholog data) and what each gene does, side by side:
    CGD's description of the Candida gene and SGD's description and phenotype summary of the yeast gene."""
    if not (SC_ORTHOLOG_QUESTION_RE.search(question) and ORTHOLOG_QUESTION_RE.search(question)
            and SC_FUNCTION_RE.search(question)) or ONE_TO_ONE_RE.search(question):
        return None
    names = [n.upper() for n in GENE_NAME_RE.findall(question) if not STRAIN_NAME_RE.fullmatch(n)]
    if len(set(names)) != 1:
        return None
    species = SPECIES_WORD_RE.search(question)
    organism = species.group(1).lower() if species else "albicans"
    gene_data = chat_tools.get_gene(db, names[0], organism)
    gene = next((v for k, v in gene_data.items() if isinstance(v, dict)), None) \
        if isinstance(gene_data, dict) and not gene_data.get("error") and gene_data.get("found") is not False else None
    orthologs = chat_tools.get_orthologs(db, names[0], organism)
    entry = next((v for k, v in orthologs.items() if isinstance(v, dict)), None) \
        if isinstance(orthologs, dict) and not orthologs.get("error") else None
    if not gene or entry is None:
        return None
    label = gene.get("gene_name") or gene.get("systematic_name") or names[0]
    systematic = gene.get("systematic_name") or names[0]
    words = (next(iter(gene_data)) if gene_data else "Candida albicans").split()
    species_label = f"*{words[0][0]}. {words[1]}*" if len(words) > 1 else ""
    sc = next((o for o in entry.get("orthologs") or [] if (o.get("organism") or "").startswith("Saccharomyces")), None)
    homology = entry.get("homology_page") or f"/locus/{systematic}?tab=homology"
    parts = [f"{species_label} **[{label}](/locus/{systematic})** ({systematic}) - CGD's description: "
             f"{gene.get('description') or 'none'}"]
    sources = [Source(label=f"{label} gene summary", link=f"/locus/{systematic}"),
               Source(label=f"{label} orthologs", link=homology)]
    if sc:
        sc_id = (sc.get("id") or "").rpartition("/")[2] or sc.get("id")
        sgd = chat_tools.sgd_gene_summary(sc_id)
        if sgd:
            sc_label = (sgd["gene"] if sgd["gene"] == sgd["systematic_name"]
                        else f"{sgd['gene']} ({sgd['systematic_name']})")
            parts.append(f"**S. cerevisiae ortholog in CGD's data (CGOB): [{sc_label}]({sgd['link']})**"
                         + (f", {sgd['qualifier']}" if sgd.get("qualifier") else "")
                         + f" - SGD's description: {sgd['description'] or 'none'}")
            if sgd.get("phenotypes"):
                parts.append(f"**SGD's phenotype summary for {sgd['gene']}:** {sgd['phenotypes']}")
            parts.append(f"The two descriptions are each database's own; how far {label}'s function matches "
                         f"{sgd['gene']}'s is for the papers to say. {sgd['gene']}'s full record is on its "
                         f"[CGD page]({sgd['link']}) (SGD data) and at [SGD]({sgd['sgd_link']}); {label}'s orthologs "
                         f"and best hits are on its [Homology tab]({homology}).")
            sources.append(Source(label=f"SGD: {sgd['gene']}", link=sgd["link"]))
        else:
            parts.append(f"**S. cerevisiae ortholog in CGD's data (CGOB):** [{sc_id}](/sc/locus/{sc_id}); SGD's record "
                         "could not be read just now.")
    else:
        hits = _best_hits_sgd(db, systematic)
        parts.append(f"**No S. cerevisiae ortholog** for {label} in CGD's ortholog data (CGOB)."
                     + (f" Its BLAST best hit in *S. cerevisiae* is {hits}, a sequence match rather than an ortholog."
                        if hits else "")
                     + f" See its [Homology tab]({homology}).")
    return ChatResponse(reply="\n\n".join(parts), model=settings.llm_model, sources=sources,
                        tools_used=[ToolUse(name="get_orthologs", arguments={"gene": label})])


def _best_hits_sgd(db: Session, systematic: str) -> Optional[str]:
    """A Candida gene's BLAST best hit(s) in S. cerevisiae from its Homology tab ("SAG1"), linked."""
    try:
        results, _ = chat_tools._per_gene(db, chat_tools.locus_service.get_locus_homology_details, systematic, None)
    except Exception as exc:  # no best hit shown
        logger.warning("chat: no SGD best hit for %s: %s", systematic, exc)
        return None
    entry = next((v for v in (results or {}).values() if isinstance(v, dict)), {}) or {}
    hits = (((entry.get("best_hits_fungal") or {}).get("by_source") or {}).get("SGD")) or []
    names = [h.get("display_name") for h in hits if h.get("display_name")]
    return ", ".join(f"[{n}](/sc/locus/{n})" for n in names[:3]) or None


# "Which C. albicans genes have no ortholog in S. cerevisiae?" (a description search for "ortholog")
NO_SC_ORTHOLOG_RE = re.compile(r"\b(?:no|without|lack\w*|absent|missing)\b[^?]*\b(?:orthologs?|homologs?|"
                               r"counterparts?)\b[^?]*\b(?:cerevisiae|budding yeast|SGD)\b|\b(?:not|absent) in "
                               r"(?:S\. )?cerevisiae\b|\b(?:cerevisiae|budding yeast)\b[^?]*\b(?:no|without|lack\w*)"
                               r"\b[^?]*\borthologs?\b", re.IGNORECASE)


def _answer_no_sc_ortholog(db: Session, question: str) -> Optional[ChatResponse]:
    """ORFs with no S. cerevisiae ortholog in CGD's ortholog data, with the count and a table."""
    if not NO_SC_ORTHOLOG_RE.search(question) or any(not STRAIN_NAME_RE.fullmatch(n)
                                                     for n in GENE_NAME_RE.findall(question)):
        return None
    species = SPECIES_WORD_RE.search(question)
    data = chat_tools.genes_without_sgd_ortholog(db, species.group(1).lower() if species else None)
    genes = data["genes"]
    if not genes:
        return None
    words = (data.get("organism") or "Candida albicans").split()
    label = f"*{' '.join(words[:2])}* {' '.join(words[2:])}".strip()
    allele = " (haplotype A)" if words[1:2] == ["albicans"] else ""
    examples = [f"- [{g['gene'] or g['feature_name']}](/locus/{g['feature_name']})"
                + (f" ({g['feature_name']})" if g["gene"] else "")
                + (f" - {chat_tools._brief(g['description'], chat_tools.EXAMPLE_DESCRIPTION_CHARS)}"
                   if g["description"] else "") for g in genes[:5]]
    reply = (f"Of the {data['total_orfs']:,} ORFs of {label}{allele}, **{len(genes):,} have no S. cerevisiae "
             "ortholog** in CGD's ortholog data (CGOB ortholog groups and SGD cross-references). A gene without an "
             "ortholog may still have a BLAST best hit in *S. cerevisiae*; its Homology tab shows both.\n\n"
             "Examples, the most-studied first:\n" + "\n".join(examples))
    table = chat_tools._gene_table(db, f"{' '.join(words[:2])} ORFs with no S. cerevisiae ortholog",
                                   data.get("organism"), genes)
    return ChatResponse(reply=reply, model=settings.llm_model, tables=[GeneTable(**table)] if table else [],
                        tools_used=[ToolUse(name="get_orthologs", arguments={"species": "S. cerevisiae"})],
                        sources=[Source(label="CGD ortholog data (S. cerevisiae)", link="/download/homology/")])


# "Where can I download the GO annotation, phenotype, and GFF files for C. parapsilosis?"
FILES_QUESTION_RE = re.compile(r"\b(?:download|get|obtain|where)\b[^?]*\b(?:GO annotation|GAF|gene association|"
                               r"phenotypes?(?: data| files?)?|GFF|GTF|feature files?|annotation files?)\b",
                               re.IGNORECASE)
SPECIES_FILES = {  # species word -> (abbrev, GAF file or None, phenotype file, GFF path)
    "albicans": ("C_albicans_SC5314", "cgd_C_albicans_SC5314.gaf.gz", "C_albicans_SC5314_phenotype_data.tab",
                 "C_albicans_SC5314/Assembly22/C_albicans_SC5314_A22_current_features.gff"),
    "auris": ("C_auris_B8441", "cgd_C_auris_B8441.gaf.gz", "C_auris_B8441_phenotype_data.tab",
              "C_auris_B8441/C_auris_B8441_current_features.gff"),
    "glabrata": ("C_glabrata_CBS138", "cgd_C_glabrata_CBS138.gaf.gz", "C_glabrata_CBS138_phenotype_data.tab",
                 "C_glabrata_CBS138/C_glabrata_CBS138_current_features.gff"),
    "parapsilosis": ("C_parapsilosis_CDC317", "cgd_C_parapsilosis_CDC317.gaf.gz",
                     "C_parapsilosis_CDC317_phenotype_data.tab",
                     "C_parapsilosis_CDC317/C_parapsilosis_CDC317_current_features.gff"),
    "dubliniensis": ("C_dubliniensis_CD36", "cgd_C_dubliniensis_CD36.gaf.gz", "C_dubliniensis_CD36_phenotype_data.tab",
                     "C_dubliniensis_CD36/C_dubliniensis_CD36_current_features.gff"),
    "tropicalis": ("C_tropicalis_MYA-3404", None, "C_tropicalis_phenotype_data.tab",
                   "C_tropicalis_MYA-3404/C_tropicalis_MYA-3404_features.gff"),
}


def _answer_species_files(db: Session, question: str) -> Optional[ChatResponse]:
    """The species' GO annotation (GAF), phenotype and GFF files in CGD's download directories, linked."""
    asked = FILES_QUESTION_RE.search(question)
    species = SPECIES_WORD_RE.search(question) or re.search(r"\b(albicans)\b", question, re.IGNORECASE)
    if not asked or not species:
        return None
    word = species.group(1).lower()
    abbrev, gaf, pheno, gff = SPECIES_FILES[word]
    want_go = bool(re.search(r"\bGO\b|GAF|gene association", question, re.IGNORECASE))
    want_pheno = bool(re.search(r"phenotype", question, re.IGNORECASE))
    want_gff = bool(re.search(r"GFF|GTF|feature|annotation file", question, re.IGNORECASE))
    if not (want_go or want_pheno or want_gff):
        want_go = want_pheno = want_gff = True
    name = abbrev.replace("_", " ", 1).replace("_", " ")
    lines = []
    if want_go:
        lines.append(f"- **GO annotations (GAF):** [{gaf}](/download/go/{gaf}), in the [GO directory](/download/go/)"
                     if gaf else "- **GO annotations:** there is no per-species GAF file for this species; the "
                     "[GO directory](/download/go/) has the combined gene_association.cgd.gz and a GPI file.")
    if want_pheno:
        lines.append(f"- **Phenotypes:** [{pheno}](/download/phenotype/{pheno}), in the "
                     "[phenotype directory](/download/phenotype/)")
    if want_gff:
        folder = gff.rsplit("/", 1)[0]
        lines.append(f"- **GFF (current features):** [{gff.rsplit('/', 1)[1]}](/download/gff/{gff}), in the "
                     f"[GFF directory](/download/gff/{folder}/), with GTF and archived versions")
    reply = (f"CGD's download files for *{name.split()[0][0]}. {name.split()[1]}* {' '.join(name.split()[2:])}:"
             "\n\n" + "\n".join(lines) + "\n\nAll download directories are listed on the "
             "[Download Data](/download) page.")
    return ChatResponse(reply=reply, model=settings.llm_model,
                        sources=[Source(label="CGD download directories", link="/download")])


# "How do I cite CGD, and how do I report an error in a gene record?"
# (CGD as what is cited: "cite CGD", "citing CGD", "CGD citation"; not "Does CGD cite it?")
CITE_QUESTION_RE = re.compile(r"\bcit(?:e|ing)\s+(?:the\s+)?CGD\b|\bCGD(?:'s)?\s+(?:citation|reference)\b|"
                              r"\bhow (?:do|should|can) (?:i|we|you) cite\b(?![^?]*\b(?:paper|gene|data)\b)",
                              re.IGNORECASE)
REPORT_QUESTION_RE = re.compile(r"\b(?:report|correct|fix|submit|suggest)\w*\b[^?]*\b(?:error|mistake|problem|"
                                r"correction|wrong|update)|\bcontact\b[^?]*\bcurators?\b", re.IGNORECASE)
CGD_CITATION = ("Lew-Smith J, Weng S, Sherlock G. The Candida Genome Database: New Interface and New Tools. "
                "Genetics. 2026 Dec 2; iyag286. doi:10.1093/genetics/iyag286 (PMID 43121227)")


def _answer_cite_and_report(db: Session, question: str) -> Optional[ChatResponse]:
    """How to cite CGD and how to send corrections, from CGD's How to Cite page, FAQ and contact form."""
    cite, report = CITE_QUESTION_RE.search(question), REPORT_QUESTION_RE.search(question)
    if not cite and not report:
        return None
    parts = []
    if cite:
        parts.append(f"**Citing CGD:** the current reference for CGD is {CGD_CITATION}. Other CGD papers are listed on "
                     "[CGD Publications](/cgd-publications), and the [How to Cite CGD](/how-to-cite) page gives the "
                     "format for citing CGD pages. CGD's FAQ adds: \"For references to the data contained within CGD, "
                     "original references should be cited wherever possible.\"")
    if report:
        parts.append("**Reporting an error in a gene record:** use [Send a Message to the CGD Curators](/contact) "
                     "(linked at the bottom of every page). Name the gene (standard or systematic name) and say what "
                     "is wrong and, if you can, the paper that supports the correction. CGD's FAQ: \"CGD curators may "
                     "be contacted via our suggestion form.\"")
    sources = ([Source(label="How to Cite CGD", link="/how-to-cite")] if cite else []) + \
        ([Source(label="Contact the CGD curators", link="/contact")] if report else [])
    return ChatResponse(reply="\n\n".join(parts), model=settings.llm_model, sources=sources)


# "Which genes help C. albicans acquire iron from the host?" (a description search for "iron" found genes only
# regulated by iron)
IRON_QUESTION_RE = re.compile(r"\b(?:acquir\w*|acquisition|uptake|import\w*|obtain\w*|scaveng\w*|captur\w*|"
                              r"transport\w*|assimilat\w*)\b[^?]*\b(?:iron|heme|haem|hemoglobin|siderophores?|"
                              r"ferritin|transferrin)\b|\b(?:iron|heme|haem|siderophore)\b[^?]*\b(?:acquisition|uptake|"
                              r"import|transport)\b", re.IGNORECASE)
IRON_GO_TERMS = ("iron import into cell", "iron ion transmembrane transport", "iron ion transport",
                 "high-affinity iron permease complex", "iron ion transmembrane transporter activity",
                 "siderophore transport", "siderophore uptake transmembrane transporter activity",
                 "heme transport", "heme import into cell", "cellular response to iron ion starvation")


def _answer_iron_acquisition(db: Session, question: str) -> Optional[ChatResponse]:
    """Genes annotated to CGD's iron and heme uptake GO terms, combined, each with its terms."""
    if not IRON_QUESTION_RE.search(question) or any(not STRAIN_NAME_RE.fullmatch(n)
                                                    for n in GENE_NAME_RE.findall(question)):
        return None
    species = SPECIES_WORD_RE.search(question)
    data = chat_tools.genes_with_go_terms_named(db, IRON_GO_TERMS, species.group(1).lower() if species else None)
    genes = data["genes"]
    if not genes:
        return None
    words = (data.get("organism") or "Candida albicans").split()
    label = f"*{' '.join(words[:2])}*"
    terms = ", ".join(f"[{t}](/go/{goid})" for t, goid in sorted(data["terms"].items()))
    examples = [f"- [{g['gene'] or g['feature_name']}](/locus/{g['feature_name']})"
                + (f" ({g['feature_name']})" if g["gene"] else "") + f" - {g['go_terms']}" for g in genes[:8]]
    reply = (f"{label} has **{len(genes)} genes** annotated to CGD's GO terms for iron and heme uptake: {terms}.\n\n"
             "Genes with the most of these terms first:\n" + "\n".join(examples)
             + "\n\nThe table lists them all with their terms. A broader set, the genes whose CGD descriptions "
               "mention iron, includes genes that are only regulated by iron.")
    table = chat_tools._gene_table(db, "Genes annotated to iron and heme uptake GO terms", data.get("organism"),
                                   genes, [("go_terms", "GO terms")])
    return ChatResponse(reply=reply, model=settings.llm_model, tables=[GeneTable(**table)] if table else [],
                        tools_used=[ToolUse(name="genes_with_go_term", arguments={"terms": list(IRON_GO_TERMS)})],
                        sources=[Source(label="CGD GO annotations: iron and heme uptake terms")])


# "Which genes are reported as essential in C. albicans, and how was essentiality tested?" (a description search
# for "essential" found "nonessential" genes and ECE1's "essential for mucosal infection")
ESSENTIAL_GENES_RE = re.compile(r"\b(?:which|what|list|how many)\b[^?]*\bgenes?\b[^?]*\b(?:essential|inviable|"
                                r"lethal)\b|\bessential genes\b", re.IGNORECASE)


def _answer_essential_genes(db: Session, question: str) -> Optional[ChatResponse]:
    """Genes with inviable null mutants in CGD's phenotype annotations, by how the mutants were made."""
    if not ESSENTIAL_GENES_RE.search(question) or any(not STRAIN_NAME_RE.fullmatch(n)
                                                      for n in GENE_NAME_RE.findall(question)):
        return None
    species = SPECIES_WORD_RE.search(question)
    organism = species.group(1).lower() if species else "albicans"
    data, tables = chat_tools.run_tool_with_tables(db, "genes_with_phenotype", {
        "observable": "inviable", "mutant_type": "null", "organism": organism})
    table = next((t for t in tables if t.get("total")), None)
    if not table:
        return None
    methods = chat_tools.phenotype_experiment_types(db, "inviable", "null", organism)
    label = table.get("organism") or organism
    words = label.split()
    species_label = f"*{' '.join(words[:2])}* {' '.join(words[2:])}".strip()
    listed = "\n".join(f"- {kind}: {n:,} gene{'s' if n != 1 else ''}" for kind, n in methods)
    examples = table.get("examples") or []
    reply = (f"{species_label} has **{table['total']:,} genes whose null mutants are inviable** in CGD's curated "
             f"phenotype annotations.\n\n**How it was tested** (the experiment type recorded with each annotation; a "
             f"gene can have more than one):\n{listed}\n\nA large-scale survey of haploid mutants and homozygous "
             "diploid null mutants made one gene at a time are different tests; each gene's Phenotype tab gives the "
             "strain, the experiment and the paper."
             + ("\n\nExamples:\n" + "\n".join(examples) if examples else ""))
    for t in tables:
        t.pop("source_title", None)
    return ChatResponse(reply=reply, model=settings.llm_model, tables=[GeneTable(**t) for t in tables[:MAX_TABLES]],
                        tools_used=[ToolUse(name="genes_with_phenotype", arguments={"observable": "inviable"})],
                        sources=[Source(label="CGD curated phenotypes: inviable null mutants")])


# "Which transcription factors regulate white-opaque switching?" (the model looked up two genes and showed one)
TFS_FOR_PROCESS_RE = re.compile(r"\b(?:which|what|list)\b[^?]*\btranscription(?:al)? (?:factors?|regulators?)\b"
                                r"[^?]*\b(?:regulate|control|involved|required|in|for)\b\s+(.+?)\??$", re.IGNORECASE)


def _answer_tfs_for_process(db: Session, question: str) -> Optional[ChatResponse]:
    """Transcription factors whose CGD description mentions the process, with the table (the TF list answer)."""
    found = TFS_FOR_PROCESS_RE.search(question.strip())
    if not found or any(not STRAIN_NAME_RE.fullmatch(n) for n in GENE_NAME_RE.findall(question)):
        return None
    words = re.sub(r"\b(?:in|of|the|a|an|candida|albicans|c\.)\b", " ", found.group(1), flags=re.IGNORECASE)
    words = " ".join(re.findall(r"[A-Za-z][\w-]+", words))
    if not words:
        return None
    species = SPECIES_WORD_RE.search(question)
    args = {"keywords": words, "transcription_factors": True,
            **({"organism": species.group(1).lower()} if species else {})}
    _, tables = chat_tools.run_tool_with_tables(db, "find_genes", args)
    table = next((t for t in tables if t.get("opening") and t.get("total")), None)
    if not table:
        return None
    for t in tables:
        t.pop("source_title", None)
    return ChatResponse(reply=_compose_list_answer(table), model=settings.llm_model,
                        tables=[GeneTable(**t) for t in tables[:MAX_TABLES]],
                        tools_used=[ToolUse(name="find_genes", arguments=args)],
                        sources=[Source(label=f"gene description search: {words} (transcription factors)")])


# "Which genes are at the mating-type-like (MTL) locus, and how do the a and alpha alleles differ?"
MTL_QUESTION_RE = re.compile(r"\bMTL\b|\bmating[- ]type[- ]like\b|\bmating[- ]type locus\b", re.IGNORECASE)
MTL_GENES = (("a", ("MTLA1", "MTLA2", "PAP1", "OBPA", "PIKA")),
             ("alpha", ("MTLALPHA1", "MTLALPHA2", "PAPALPHA", "OBPALPHA", "PIKALPHA")))


def _answer_mtl_locus(db: Session, question: str) -> Optional[ChatResponse]:
    """The genes of the MTLa and MTLalpha idiomorphs from CGD's gene records (a description search for "mtl" found
    genes that only mention it)."""
    if not MTL_QUESTION_RE.search(question) or re.search(r"\bMTL[A-Z0-9]*\d", question.upper().replace("MTL ", "")):
        return None
    parts = []
    for label, genes in MTL_GENES:
        lines = []
        for name in genes:
            data = chat_tools.get_gene(db, name, "albicans")
            entry = next((v for k, v in data.items() if isinstance(v, dict)), None) \
                if isinstance(data, dict) and not data.get("error") and data.get("found") is not False else None
            if entry and entry.get("systematic_name"):
                sys_name = entry["systematic_name"]
                lines.append(f"- [{entry.get('gene_name') or name}](/locus/{sys_name}) ({sys_name}) - "
                             f"{entry.get('description') or ''}".rstrip(" -"))
        if lines:
            parts.append(f"**MTL{label} genes:**\n" + "\n".join(lines))
    if len(parts) < 2:
        return None
    reply = ("The *C. albicans* mating-type-like (MTL) locus is on chromosome 5. SC5314 is a/alpha: its haplotype A "
             "carries the MTLa idiomorph and haplotype B the MTLalpha idiomorph, so the a genes end in _A and the "
             "alpha genes in _B.\n\n" + "\n\n".join(parts) + "\n\n**How they differ:** each idiomorph has its own "
             "mating-type regulators (MTLA1 and MTLA2 in a; MTLALPHA1 and MTLALPHA2 in alpha) and its own, "
             "non-identical copies of three non-sex genes (PAP, OBP and PIK). CGD's descriptions note that the a1 and "
             "alpha2 proteins together repress white-opaque switching and mating.")
    return ChatResponse(reply=reply, model=settings.llm_model,
                        sources=[Source(label="CGD gene summaries: MTL genes", link="/locus/MTLA1")])


# "How can I retrieve 1 kb of sequence upstream of WOR1?" (the model described the old locus-page pull-down)
FLANK_QUESTION_RE = re.compile(r"\b(\d+(?:\.\d+)?)\s*(kb|bp)\b[^?]*\b(upstream|downstream|flanking|promoter)|"
                               r"\b(upstream|downstream|flanking|promoter)\b[^?]*\bsequence", re.IGNORECASE)


def _answer_flanking_sequence(db: Session, question: str) -> Optional[ChatResponse]:
    """Flanking sequence of a gene: Batch Download (upstream/downstream by gene) and a Gene/Sequence Resources link
    with the flank on the gene's 5' or 3' side for its strand."""
    asked = FLANK_QUESTION_RE.search(question)
    names = [n for n in GENE_NAME_RE.findall(question) if not STRAIN_NAME_RE.fullmatch(n)]
    if not asked or len(set(names)) != 1:
        return None
    size = 1000
    if asked.group(1):
        size = int(float(asked.group(1)) * (1000 if asked.group(2).lower() == "kb" else 1))
    side = (asked.group(3) or asked.group(4) or "upstream").lower()
    side = "downstream" if side == "downstream" else "upstream"
    data = chat_tools.get_gene(db, names[0], "albicans")
    entry = next((v for k, v in data.items() if isinstance(v, dict)), None) \
        if isinstance(data, dict) and not data.get("error") and data.get("found") is not False else None
    if not entry or not entry.get("location"):
        return None
    gene = entry.get("gene_name") or names[0].upper()
    strand = entry["location"]["strand"]
    left = (side == "upstream") == (strand == "Watson")  # 5' of a Watson gene is to its left
    flank = f"flankl={size}" if left else f"flankr={size}"
    tool = f"/seq-tools?type=gene&query={entry['systematic_name']}&{flank}"
    size_label = f"{size / 1000:g} kb" if size >= 1000 else f"{size} bp"
    reply = (f"Two ways to get {size_label} {side} of **[{gene}](/locus/{entry['systematic_name']})** "
             f"({entry['systematic_name']}, {entry['location']['strand']} strand):\n\n"
             f"1. **[Batch Download](/batch-download):** enter {gene}, choose \"Genomic DNA plus flanking sequence\" "
             f"and set {side} to {size}. Its help: \"Genomic DNA plus flanking sequence - any desired length (in "
             f"basepairs) of upstream and/or downstream flanking sequence for each feature\" "
             f"([help](/help/batch-download)).\n"
             f"2. **[Gene/Sequence Resources]({tool}):** this link opens {gene} with {size} bp on the "
             f"{'left' if left else 'right'} flank, which is {side} for a gene on the {strand} strand; the tool's left "
             "and right flanks are on the chromosome, not relative to the gene.\n\n"
             + (f"Either gives the gene with its flank as FASTA; the {side} region is the first {size:,} bp."
                if side == "upstream" else "Either gives the gene with its flank as FASTA."))
    return ChatResponse(reply=reply, model=settings.llm_model,
                        sources=[Source(label="CGD help: Batch Download", link="/help/batch-download"),
                                 Source(label="Gene/Sequence Resources", link="/seq-tools")])


# "What is the standard name for C1_13700W_A, and what does the "_A" suffix mean?" (the model said a fragment)
SUFFIX_QUESTION_RE = re.compile(r"[\"'\u201c]?_[AB][\"'\u201d]?\s*(?:suffix|ending|letter)|\b(?:suffix|ending|last "
                                r"letter)\b[^?]*\b(?:_?[AB]\b|haplotype)", re.IGNORECASE)
SYSTEMATIC_A22_RE = re.compile(r"\b(C[1-7R]_\d{5}[WC])_([AB])\b", re.IGNORECASE)


def _answer_suffix(db: Session, question: str) -> Optional[ChatResponse]:
    """What the _A / _B of an Assembly 22 name means (the haplotype), from CGD's Nomenclature page, with the gene."""
    if not SUFFIX_QUESTION_RE.search(question):
        return None
    rule = None
    for sec in chat_tools._help_sections()[0]:
        if sec.get("path") == "/nomenclature" and sec.get("text"):
            for sentence in SENTENCE_SPLIT_RE.split(sec["text"]):
                if "haplotype" in sentence and re.search(r"systematic name|C4_03570W_A", sentence):
                    rule = (rule + " " + sentence.strip()) if rule else sentence.strip()
            if rule:
                break
    if not rule:
        return None
    parts = []
    named = SYSTEMATIC_A22_RE.search(question)
    if named:
        name = f"{named.group(1).upper()}_{named.group(2).upper()}"
        other = f"{named.group(1).upper()}_{'B' if named.group(2).upper() == 'A' else 'A'}"
        data = chat_tools.get_gene(db, name, "albicans")
        entry = next((v for k, v in data.items() if isinstance(v, dict)), None) \
            if isinstance(data, dict) and not data.get("error") and data.get("found") is not False else None
        if entry:
            gene = entry.get("gene_name")
            systematic = entry.get("systematic_name") or name
            shown = f"**[{gene}](/locus/{systematic})**" if gene else f"[{systematic}](/locus/{systematic})"
            parts.append(f"**{name}** is {shown} in *C. albicans* SC5314; its other allele is {other}.")
    parts.append(f"**What the _A means:** the letter at the end of an Assembly 22 systematic name is the haplotype "
                 f"(allele) of the diploid genome, A or B. From CGD's [Gene Nomenclature Guide](/nomenclature): {rule}")
    return ChatResponse(reply="\n\n".join(parts), model=settings.llm_model,
                        sources=[Source(label="CGD help: Gene Nomenclature Guide", link="/nomenclature")])


# "How many C. albicans ORFs are verified, uncharacterized, or dubious?" (the model said CGD gives no counts)
ORF_COUNT_QUESTION_RE = re.compile(r"\bhow many\b[^?]*\b(?:orfs?|genes?)\b[^?]*\b(?:verified|uncharacteri[sz]ed|"
                                   r"dubious)|\b(?:number|count)s? of\b[^?]*\b(?:verified|uncharacteri[sz]ed|dubious)",
                                   re.IGNORECASE)


def _answer_orf_counts(db: Session, question: str) -> Optional[ChatResponse]:
    """ORF counts by class from the Genome Snapshot's data, for the species asked about (C. albicans by default)."""
    if not ORF_COUNT_QUESTION_RE.search(question):
        return None
    from cgd.api.services import genome_snapshot_service
    species = SPECIES_WORD_RE.search(question)
    word = species.group(1).lower() if species else "albicans"
    organisms = genome_snapshot_service.get_available_organisms(db).organisms
    abbrevs = [o["organism_abbrev"] if isinstance(o, dict) else o.organism_abbrev for o in organisms]
    abbrev = next((a for a in abbrevs if word in a.lower()), None)
    if not abbrev:
        return None
    snap = genome_snapshot_service.get_genome_snapshot(db, abbrev)
    if not getattr(snap, "success", False) or not snap.total_orfs:
        return None
    name = f"*{snap.organism_name}* {snap.strain or ''}".strip()
    haploid = (f" Both haplotypes of the diploid genome are counted ({snap.haploid_orfs:,} ORFs per haploid set)."
               if snap.haploid_orfs and snap.haploid_orfs != snap.total_orfs else "")
    link = f"/genome-snapshot/{abbrev}"
    reply = (f"{name} has **{snap.total_orfs:,} ORFs** in CGD: **{snap.verified_orfs:,} Verified**, "
             f"**{snap.uncharacterized_orfs:,} Uncharacterized** and **{snap.dubious_orfs:,} Dubious**.{haploid}\n\n"
             "Verified ORFs have curated GO terms with experimental evidence codes; Uncharacterized ORFs have no "
             "experimental evidence yet but are likely genes; Dubious ORFs are unlikely to encode a protein "
             "([ORF classification](/help/sequence)).\n\n"
             f"These are the counts on CGD's [Genome Snapshot]({link}), which also gives the other feature types.")
    label = f"Genome Snapshot: {snap.organism_name} {snap.strain or ''}".strip()
    return ChatResponse(reply=reply, model=settings.llm_model, sources=[Source(label=label, link=link)])


# "What is the function of gene XYZ123?" for a name CGD does not have (a description search answered "function")
NAMED_GENE_RE = re.compile(r"\bgene\s+([A-Za-z][A-Za-z0-9_.-]{1,20}\d[A-Za-z0-9_]*)\b|"
                           r"\b([A-Z][A-Z0-9]{1,5}\d+[A-Z]?)\s+gene\b")


def _answer_unknown_gene(db: Session, question: str) -> Optional[ChatResponse]:
    """A gene named in the question that is in no species of CGD (not a name, alias or systematic name)."""
    found = NAMED_GENE_RE.search(question)
    name = (found.group(1) or found.group(2)) if found else None
    if not name or STRAIN_NAME_RE.fullmatch(name):
        return None
    data = chat_tools.get_gene(db, name)
    if not isinstance(data, dict) or data.get("found") is not False:
        return None
    reply = (f"CGD has no gene named **{name}**: it is not a standard name, alias or systematic name of any gene in "
             f"CGD's species. Check the spelling, or search for it with CGD's "
             f"[Quick Search](/search/results?query={name}); if it is a name from a paper, the paper's gene list "
             "or the organism's systematic name will find the gene.")
    return ChatResponse(reply=reply, model=settings.llm_model,
                        tools_used=[ToolUse(name="get_gene", arguments={"gene": name})],
                        sources=[Source(label=f"CGD gene lookup: {name}")])


# "I have a sequence from C. parapsilosis with no name. How can CGD help me identify its ortholog in C. albicans?"
SEQUENCE_ORTHOLOG_RE = re.compile(r"\bsequence\b[^?]*\b(?:ortholog|homolog|counterpart|equivalent)", re.IGNORECASE)


def _answer_sequence_ortholog(db: Session, question: str) -> Optional[ChatResponse]:
    """The route from an unnamed sequence to its ortholog in another species: BLAST, then the gene's Homology tab or
    the Ortholog Converter (the model invented assembly numbers and species names)."""
    if not SEQUENCE_ORTHOLOG_RE.search(question) or GENE_NAME_RE.search(question.replace("C. albicans", "")):
        return None
    species_re = r"\b(albicans|auris|glabrata|parapsilosis|tropicalis|dubliniensis)\b"
    species = [w.lower() for w in re.findall(species_re, question, re.IGNORECASE)]
    source = species[0] if species else None
    target = next((sp for sp in species[1:] if sp != source), "albicans" if source != "albicans" else None)
    names = _blast_genome_names()
    strain = next((n for n in names[0] if source and source in n.lower()), None) if names else None
    source_label = f"*C. {source}*" if source else "its species"
    target_label = f"*C. {target}*" if target else "the other species"
    steps = [
        f"1. **Find the gene:** BLAST the sequence against {strain or source_label} with [BLAST](/blast) "
        "([help](/help/blast)): in Step 2, \"Select one or more target genomes\", choose that genome. The best hit "
        "is the gene your sequence comes from; its name links to its CGD gene page.",
        f"2. **Find its ortholog:** on that gene's page, the Homology tab lists its orthologs from CGD's ortholog data "
        f"(CGOB ortholog groups), including the {target_label} gene if there is one. For several genes at once, use "
        f"the [Ortholog Converter](/ortholog-converter).",
        f"BLASTing the sequence directly against {target_label} finds its best match there, which is a sequence "
        "similarity hit, not necessarily the ortholog.",
    ]
    parts = [f"CGD can take an unnamed {source_label} sequence to its {target_label} ortholog in two steps:",
             "\n".join(steps[:2]), steps[2]]
    if names:
        parts.append("**Genomes the [BLAST](/blast) tool searches:** " + "; ".join(names[0]) + ".")
    return ChatResponse(reply="\n\n".join(parts), model=settings.llm_model,
                        sources=[Source(label="CGD help: BLAST Searches", link="/help/blast"),
                                 Source(label="Ortholog Converter", link="/ortholog-converter")])


# "A paper from 2024 reports ... Does CGD cite it, and what references does CGD list for RIM101?"
YEAR_PAPERS_RE = re.compile(r"\b((?:19|20)\d{2})\b")
PAPERS_WORD_RE = re.compile(r"\b(?:papers?|cites?|cited|references?|publications?|articles?|literature)\b",
                            re.IGNORECASE)
SUBJECT_RE = re.compile(r"\b(?:in|on|about)\s+([A-Za-z][\w-]*(?:\s+[a-z][\w-]*){0,2})")


def _answer_papers_by_year(db: Session, question: str) -> Optional[ChatResponse]:
    """A gene's papers in CGD from the year the question names, with whether their titles mention its subject."""
    year = YEAR_PAPERS_RE.search(question)
    names = [n for n in GENE_NAME_RE.findall(question) if not STRAIN_NAME_RE.fullmatch(n)]
    if not year or not PAPERS_WORD_RE.search(question) or len(set(names)) != 1:
        return None
    gene, year = names[0].upper(), int(year.group(1))
    data = chat_tools.get_references(db, gene, "albicans", limit=25, year=year)
    entry = next((v for k, v in data.items() if isinstance(v, dict)), None) \
        if isinstance(data, dict) and not data.get("error") else None
    if not entry:
        return None
    papers = entry.get("recent_papers") or []
    count = entry.get("reference_count") or 0
    tab = entry.get("literature_page") or f"/locus/{gene}?tab=literature"
    subject_match = SUBJECT_RE.search(question.replace(gene, ""))
    subject = subject_match.group(1).strip() if subject_match else None
    subject_words = [w for w in re.findall(r"[A-Za-z]{2,}", subject or "")
                     if w.lower() not in {"the", "and", "of", "a", "an", "new"}]
    lines, mentioning = [], []
    topics_of = chat_tools.reference_topics(db, [p["link"].rsplit("/", 1)[-1] for p in papers if p.get("link")])
    for p in papers:
        citation = p.get("citation") or ""
        title = re.sub(r"^.*?\(\d{4}\)\s*", "", citation).strip()
        label = chat_tools._short_citation(citation) + (f", PMID {p['pmid']}" if p.get("pmid") else "")
        topics = topics_of.get((p.get("link") or "").rsplit("/", 1)[-1], [])  # literature topics only
        if subject_words and any(re.search(rf"\b{re.escape(w)}", title, re.IGNORECASE) for w in subject_words):
            mentioning.append(label)
        lines.append(f"- [{label}]({p['link']}) - {title}" + (f"\n  - Topics: {'; '.join(topics)}" if topics else "")
                     if p.get("link") else f"- {label} - {title}")
    if papers:
        opening = (f"CGD links **{len(papers)} paper{'s' if len(papers) != 1 else ''} from {year}** to **[{gene}]"
                   f"(/locus/{gene})** (of its {count:,} papers):")
        if subject:
            opening_tail = (f"Of these, {len(mentioning)} mention{'s' if len(mentioning) == 1 else ''} "
                            f"\"{subject}\" in the title: {'; '.join(mentioning)}." if mentioning else
                            f"None of their titles mentions \"{subject}\"; the paper you mean may not be in CGD yet, "
                            f"or its title may use other words.")
        else:
            opening_tail = ""
        parts = [opening, "\n".join(lines)] + ([opening_tail] if opening_tail else [])
    else:
        parts = [f"CGD links no paper from {year} to **[{gene}](/locus/{gene})** (of its {count:,} papers)."]
    parts.append(f"All {count:,} papers, with their topics, are on {gene}'s [Literature tab]({tab}).")
    return ChatResponse(reply="\n\n".join(parts), model=settings.llm_model,
                        tools_used=[ToolUse(name="get_references", arguments={"gene": gene, "year": year})],
                        sources=[Source(label=f"{gene} references ({count:,} papers)", link=tab)])


# "What are the most recent papers curated for NDT80, and what topics do they cover?": CGD's references, written by the
# server (the model laid the list out differently each time and showed the High Priority curation status as a topic)
RECENT_PAPERS_RE = re.compile(r"\b(?:recent|latest|newest|new)\b[^.?]*\b(?:papers?|literature|references?|"
                              r"publications?|articles?)\b|\b(?:papers?|literature|references?|publications?)\b"
                              r"[^.?]*\b(?:recent|latest|newest)\b", re.IGNORECASE)
RECENT_PAPERS_SHOWN = 8
CURATED_PAPERS_SHOWN = 5


def _answer_recent_papers(db: Session, question: str) -> Optional[ChatResponse]:
    """A gene's most recent papers in CGD, each with its literature topics (or "not yet curated") and preprints
    marked; for a question about curated papers the curated ones first."""
    if not RECENT_PAPERS_RE.search(question):
        return None
    names = [n for n in GENE_NAME_RE.findall(question) if not STRAIN_NAME_RE.fullmatch(n)]
    if len(set(names)) != 1:
        return None
    species = SPECIES_WORD_RE.search(question)
    organism = species.group(1).lower() if species else "albicans"
    curated_question = bool(CURATED_QUESTION_RE.search(question))
    # A question about curated papers looks further back, so the newest curated ones are found past uncurated ones
    data = chat_tools.get_references(db, names[0], organism, limit=25 if curated_question else RECENT_PAPERS_SHOWN)
    org, entry = next(((k, v) for k, v in data.items() if isinstance(v, dict)), (None, None)) \
        if isinstance(data, dict) and not data.get("error") else (None, None)
    if not entry or not entry.get("recent_papers"):
        return None
    papers = [p for p in entry["recent_papers"] if p.get("link")]
    papers.sort(key=lambda p: int(p.get("pmid") or 0), reverse=True)  # newest first within a year
    ids = [p["link"].rsplit("/", 1)[-1] for p in papers]
    status = chat_tools.reference_status(db, ids)
    topics_of = chat_tools.reference_topics(db, ids)

    def item(p: dict) -> str:
        ref_id = p["link"].rsplit("/", 1)[-1]
        found = status.get(ref_id, set())
        label = chat_tools._short_citation(p.get("citation")) + (f", PMID {p['pmid']}" if p.get("pmid") else "")
        title = re.sub(r"^.*?\(\d{4}\)\s*", "", p.get("citation") or "").strip()
        topics = topics_of.get(ref_id, [])
        tags = [w for w, key in (("preprint", "preprint"),) if key in found]
        about = "not yet curated" if "triage" in found or not topics else "Topics: " + "; ".join(topics)
        return (f"- [{label}]({p['link']})" + (f" ({', '.join(tags)})" if tags else "")
                + (f" - {title}" if title else "") + f"\n  - {about}")

    curated = [p for p in papers if "triage" not in status.get(p["link"].rsplit("/", 1)[-1], set())]
    gene = names[0].upper()
    count = entry.get("reference_count") or len(papers)
    words = org.split() if org else []
    label = f" (*{words[0][0]}. {words[1]}*)" if len(words) > 1 else ""
    gene_label = f"**[{gene}](/locus/{gene})**{label}"
    if curated_question and curated:
        shown = curated[:CURATED_PAPERS_SHOWN]
        newest = int(shown[0].get("pmid") or 0)
        newer = [p for p in papers if p not in curated and int(p.get("pmid") or 0) > newest]
        parts = [f"The {len(shown)} most recent curated papers of the {count:,} CGD links to {gene_label}, newest "
                 f"first, with the literature topics curators assigned:", "\n".join(item(p) for p in shown)]
        if newer:
            parts.append(f"**Newer, not yet curated** ({len(newer)}; triaged for curation; preprints are not used as "
                         "references): " + "; ".join(
                             f"[{chat_tools._short_citation(p.get('citation'))}, PMID {p['pmid']}]({p['link']})"
                             + (" (preprint)" if "preprint" in status.get(p["link"].rsplit("/", 1)[-1], set())
                                else "") for p in newer) + ".")
    else:
        papers = papers[:RECENT_PAPERS_SHOWN]
        parts = [f"The {len(papers)} most recent of the {count:,} papers CGD links to {gene_label}, newest first, "
                 f"with the literature topics curators assigned:", "\n".join(item(p) for p in papers)]
    parts.append(f"All {count:,} papers, with their topics, are on {gene}'s "
                 f"[Literature tab]({entry.get('literature_page') or f'/locus/{gene}?tab=literature'}).")
    go = chat_tools.get_go_annotations(db, gene, organism)
    main = next((v.get("main_go_processes") for v in go.values() if isinstance(v, dict)
                 and v.get("main_go_processes")), None) if isinstance(go, dict) and not go.get("error") else None
    if main:
        parts.append(main)
    info = chat_tools.get_gene(db, gene, organism)
    refs = next((v.get("description_references") for v in info.values() if isinstance(v, dict)), None) \
        if isinstance(info, dict) and not info.get("error") else None
    if refs:
        parts.append("CGD's description cites: " + ", ".join(f"[{r['label']}]({r['link']})" for r in refs[:2]) + ".")
    return ChatResponse(reply="\n\n".join(parts), model=settings.llm_model,
                        tools_used=[ToolUse(name="get_references", arguments={"gene": gene})],
                        sources=[Source(label=f"{gene} references ({count:,} papers)",
                                        link=entry.get("literature_page"))])


# "Which C. albicans gene families, such as ALS or SAP, are expanded relative to S. cerevisiae?": the genes CGD names
# with each prefix and their S. cerevisiae orthologs (the description search matched "als" inside "antifungals")
FAMILY_QUESTION_RE = re.compile(r"\bfamil(?:y|ies)\b", re.IGNORECASE)
PARALOG_QUESTION_RE = re.compile(r"\bparalog", re.IGNORECASE)
FAMILY_PREFIX_RE = re.compile(r"\b([A-Z]{2,5})\b")
NOT_FAMILY = {"DNA", "RNA", "GO", "CGD", "SGD", "ORF", "ORFS", "ABC", "MFS", "TF", "TFS", "PMID", "ID", "CTG", "CUG",
              "GPI", "AND", "OR", "THE", "NCBI", "WGD", "UTR"}
MAX_FAMILY_GENES = 40


def _answer_gene_family(db: Session, question: str) -> Optional[ChatResponse]:
    """Genes named with a family prefix (ALS1, ALS2 ...), current assembly allele A, with S. cerevisiae orthologs."""
    exclude = None
    if PARALOG_QUESTION_RE.search(question):
        # "List the paralogs of ALS3": CGD records no paralogs; the genes sharing its name prefix
        named = [n for n in GENE_NAME_RE.findall(question) if not STRAIN_NAME_RE.fullmatch(n)]
        prefix = re.match(r"[A-Z]{2,5}(?=\d)", named[0].upper()) if named else None
        if not prefix:
            return None
        prefixes, exclude = [prefix.group(0)], named[0].upper()
    elif FAMILY_QUESTION_RE.search(question):
        prefixes = [p for p in dict.fromkeys(FAMILY_PREFIX_RE.findall(question)) if p not in NOT_FAMILY]
    else:
        return None
    if not prefixes:
        return None
    organism_no = chat_tools._organism_no("albicans")
    F = chat_tools.Feature
    rows, organisms = [], {}
    for prefix in prefixes:
        # The species that has the family: C. albicans when it has it, else the one with most (EPA: C. glabrata)
        candidates = (db.query(F.organism_no, F.feature_name, F.gene_name, F.headline)
                      .filter(chat_tools.func.regexp_like(F.gene_name, f"^{prefix}[0-9]+$"), F.feature_type == "ORF",
                              ~chat_tools.func.upper(F.feature_name).like("ORF19.%"),
                              ~F.feature_name.like("%\\_B", escape="\\"))
                      .all())
        by_org: dict = defaultdict(list)
        for r in candidates:
            by_org[r.organism_no].append(r)
        org = organism_no if by_org.get(organism_no) else max(by_org, key=lambda o: len(by_org[o]), default=None)
        found = by_org.get(org, []) if org is not None else []
        if org == organism_no:
            found = [r for r in found if re.fullmatch(r"C[1-7R]_\d{5}[WC]_A", r.feature_name)]
        found.sort(key=lambda r: int(re.sub(r"\D", "", r.gene_name) or 0))
        found = [r for r in found if r.gene_name.upper() != exclude]
        if org is not None:
            organisms[prefix] = org
        rows.append((prefix, found[:MAX_FAMILY_GENES]))
    if not any(found for _, found in rows):
        return None
    lines, table_rows = [], []
    species_of = {}
    for prefix, found in rows:
        if not found:
            lines.append(f"- **{prefix}:** no genes named {prefix} with a number in CGD's species.")
            continue
        org_name = chat_tools.organism_label(db, organisms[prefix]) or ""
        words = org_name.split()
        species_of[prefix] = f"*{words[0][0]}. {words[1]}*" if len(words) > 1 else org_name
        with_sc = []
        for r in found:
            sc = None
            try:
                results = chat_tools._as_dict(chat_tools.locus_service.get_locus_by_organism(db, r.feature_name))
                d = next((v for k, v in results.get("results", {}).items() if k.startswith(" ".join(words[:2]))),
                         {})
                sgd = d.get("sgd_ortholog") or {}
                sc = sgd.get("gene_name") or sgd.get("feature_name")
            except Exception as exc:  # the row stays without the ortholog
                logger.warning("chat: no S. cerevisiae ortholog for %s: %s", r.feature_name, exc)
            if sc:
                with_sc.append(f"{r.gene_name} ({sc})")
            table_rows.append({"feature_name": r.feature_name, "gene": r.gene_name, "description": r.headline or "",
                               "sc_ortholog": sc or "none"})
        named = ", ".join(r.gene_name for r in found)
        lines.append(f"- **{prefix}** ({species_of[prefix]}): {len(found)} genes ({named}); "
                     + (f"{len(with_sc)} with an *S. cerevisiae* ortholog in CGD's data: {', '.join(with_sc)}."
                        if with_sc else "none has an *S. cerevisiae* ortholog in CGD's data."))
    shown_orgs = {organisms[p] for p, f in rows if f}
    organism = chat_tools.organism_label(db, next(iter(shown_orgs))) if len(shown_orgs) == 1 else None
    table = chat_tools._gene_table(db, f"Genes named {' or '.join(p for p, f in rows if f)} + a number", organism,
                                   table_rows, [("sc_ortholog", "S. cerevisiae")])
    if exclude:
        reply = (f"CGD does not record paralogs. Paralogs are genes related by duplication within one genome; "
                 f"orthologs are the corresponding genes in different species, which CGD records (see {exclude}'s "
                 f"[Homology tab](/locus/{exclude}?tab=homology)). What CGD has: the other *C. albicans* genes named "
                 f"{prefixes[0]} with a number (current assembly), with their *S. cerevisiae* orthologs. A shared "
                 f"name suggests, but does not prove, common descent; their descriptions are in the table.\n\n"
                 + "\n".join(lines))
    else:
        reply = ("CGD does not record gene families or their expansion. What it has: the genes named with each family "
                 "prefix, in the species that has them (current assembly), and, from its ortholog data, which have an "
                 "*S. cerevisiae* ortholog. Some genes share a prefix by name only; their descriptions are in the "
                 "table.\n\n" + "\n".join(lines))
    return ChatResponse(reply=reply, model=settings.llm_model, tables=[GeneTable(**table)] if table else [],
                        tools_used=[ToolUse(name="find_genes", arguments={"keywords": " ".join(prefixes)})],
                        sources=[Source(label="CGD gene names and ortholog data")])


# "How does the CUG codon reassignment affect translation of C. albicans genes?": CGD's help pages on the genetic code
# (the model added a codon-usage claim no CGD page makes)
GENETIC_CODE_RE = re.compile(r"\bCUG\b|\bCTG clade\b|\bgenetic code\b|\bcodon reassignment\b|\btranslation table\b|"
                             r"\bnon-?standard code\b|\balternative yeast nuclear code\b", re.IGNORECASE)
GENETIC_CODE_HELP = (  # (help page, section, anchor when the index has none)
    ("/pathogenic-yeast-comparison/species-comparisons", "CUG codon usage", "cug-codon-usage"),
    ("/help/code-tables", "", None),
)


def _answer_genetic_code(db: Session, question: str) -> Optional[ChatResponse]:
    """The CUG reassignment and the genetic code tables, in the help pages' own words (no gene named)."""
    if not GENETIC_CODE_RE.search(question) or GENE_NAME_RE.search(question) or OLD_NAME_RE.search(question):
        return None
    sections = chat_tools._help_sections()[0]
    pages = chat_tools.site_pages()
    items, sources = [], []
    for path, name, anchor in GENETIC_CODE_HELP:
        text = " ".join(sec["text"] for sec in sections
                        if sec.get("path") == path and (sec.get("section") or "") == name and sec.get("text"))
        if not text:
            continue
        anchor = next((sec.get("anchor") for sec in sections if sec.get("path") == path
                       and (sec.get("section") or "") == name and sec.get("anchor")), anchor)
        text = re.sub(r"^Notes:\s*", "", text.strip())
        body, _, refs = text.partition("References:")
        # Stop before the page's pointers to its own table ("For a complete description ... The table below shows")
        body = re.split(r"\s(?=For a complete description\b|The table below\b)", body.strip())[0]
        quoted = _sentences_upto(body.strip(), 1300)
        if refs.strip():
            # "Kawaguchi et al., 1989 Santos and Tuite, 1995" -> "Kawaguchi et al., 1989; Santos and Tuite, 1995"
            quoted += " References: " + re.sub(r"(\d{4})\s+(?=\S)", r"\1; ", refs.strip()) + "."
        title = pages.get(path, name or path)
        link = f"{path}#{anchor}" if anchor else path
        items.append(f"- **[{name or title}]({link})** ({title}): {quoted}" if name else f"- **[{title}]({link})**: "
                     f"{quoted}")
        sources.append(Source(label=f"CGD help: {title}", link=path))
    if not items:
        return None
    reply = "From CGD's help pages on the genetic code of *Candida* species:\n\n" + "\n".join(items)
    return ChatResponse(reply=reply, model=settings.llm_model, sources=sources,
                        tools_used=[ToolUse(name="search_help", arguments={"query": "CUG codon genetic code"})])


# "What is the difference between the A and B alleles of a C. albicans gene?" (no gene named): CGD's help pages on
# the diploid genome's two haplotypes (the model picked a gene whose description mentions alleles)
ALLELE_CONCEPT_RE = re.compile(r"\bA and B alleles?\b|\balleles? A and B\b|\bA\s*/\s*B alleles?\b|\bhaplotypes?\b|"
                               r"\b_A and _B\b|\bdiploid\b|\btwo alleles\b", re.IGNORECASE)
ALLELE_HELP = (  # (help page, sentences to quote, what the passage is about)
    ("/nomenclature", r"haplotype", "Gene names"),
    ("/help/jbrowse", r"haplotype", "Genome browser"),
    ("/help/crispr", r"diploid|allel", "CRISPR Guide RNA Designer"),
    ("/help/enrichment-methodology", r"A and B alleles", "Enrichment analysis"),
)


def _answer_alleles_concept(db: Session, question: str) -> Optional[ChatResponse]:
    """A and B alleles / haplotypes in general: the help pages' own sentences, linked."""
    if not ALLELE_CONCEPT_RE.search(question) or GENE_NAME_RE.search(question) or OLD_NAME_RE.search(question):
        return None
    sections = chat_tools._help_sections()[0]
    pages = chat_tools.site_pages()
    items, sources = [], []
    for path, pattern, topic in ALLELE_HELP:
        quoted, anchor = [], None
        for sec in sections:
            if sec.get("path") != path or not sec.get("text") or not sec.get("section"):
                continue  # (a page's unnamed first section is its table of contents)
            # Split before a capital only: "haplotype A. Feature numbers ..." is two sentences, "C. albicans" one
            for sentence in re.split(r"(?<=[.!?])\s+(?=[A-Z])(?<!\b[A-Z]\. )|(?<=[a-z0-9)][.!?])\s+(?=[A-Z])",
                                     sec["text"].strip()):
                if re.search(pattern, sentence, re.IGNORECASE) and sentence not in quoted and len(quoted) < 3:
                    quoted.append(sentence)
                    anchor = anchor or sec.get("anchor")
        if quoted:
            title = pages.get(path, topic)
            link = f"{path}#{anchor}" if anchor else path
            items.append(f"- **{topic}** ([{title}]({link})): {' '.join(quoted)}")
            sources.append(Source(label=f"CGD help: {title}", link=path))
    if not items:
        return None
    reply = ("From CGD's help pages on the two haplotypes of *C. albicans* SC5314:\n\n" + "\n".join(items)
             + "\n\nTo see how a particular gene's alleles differ, ask about that gene by name.")
    return ChatResponse(reply=reply, model=settings.llm_model, sources=sources,
                        tools_used=[ToolUse(name="search_help", arguments={"query": "A and B alleles haplotypes"})])


# "Which genes lie within 10 kb of CDR1?": the genes around it from CGD's coordinates (the model said CGD could not
# tell)
NEAR_QUESTION_RE = re.compile(r"\bwithin\s+(\d+(?:\.\d+)?)\s*(kb|kbp|bp)\b|\bgenes?\s+(?:near|nearby|close to|"
                              r"adjacent to|surrounding|next to)\b|\bnearby genes\b", re.IGNORECASE)


def _answer_nearby(db: Session, question: str) -> Optional[ChatResponse]:
    """The genes within a distance of a named gene (10 kb unless the question gives one), written by the server."""
    asked = NEAR_QUESTION_RE.search(question)
    found = GENE_NAME_RE.search(question) or OLD_NAME_RE.search(question)
    if not asked or not found:
        return None
    distance = 10000
    if asked.group(1):
        distance = int(float(asked.group(1)) * (1 if asked.group(2).lower() == "bp" else 1000))
    data = chat_tools.genes_near(db, found.group(1), distance)
    if data.get("error"):
        return None
    where, window = data["location"], data["window"]
    gene = f"**[{data['gene']}]({data['link']})**" if data.get("link") else f"**{data['gene']}**"
    sys_name = f"{data['systematic_name']}; " if data["systematic_name"] != data["gene"] else ""
    browser = f" ([genome browser]({data['genome_browser']}))" if data.get("genome_browser") else ""
    count = data["total"]
    lines = [f"**{count} gene{'' if count == 1 else 's'}** lie{'s' if count == 1 else ''} within {data['distance']} "
             f"of {gene} ({sys_name}{where['chromosome']}, {where['start']:,}-{where['stop']:,}, {where['strand']} "
             f"strand). The window searched is {where['chromosome']}, {window['start']:,}-{window['stop']:,}"
             f"{browser}."]
    if data["genes"]:
        shown = []
        for g in data["genes"][:10]:
            label = g.get("gene") or g["feature_name"]
            named = f"[{label}](/locus/{g['feature_name']})" + (f" ({g['feature_name']})" if g.get("gene") else "")
            shown.append(f"- {named}: {g['distance']}, {g['strand']} strand")
        lines.append("Nearest first:\n" + "\n".join(shown)
                     + ("\n\nThe table below lists them all." if count > 10 else ""))
    table = data.get("table")
    return ChatResponse(reply="\n\n".join(lines), model=settings.llm_model,
                        tools_used=[ToolUse(name="genes_near", arguments={"gene": found.group(1),
                                                                          "distance_bp": distance})],
                        sources=[Source(label=f"{data['gene']} gene summary", link=data.get("link"))],
                        tables=[GeneTable(**table)] if table and count >= chat_tools.MIN_TABLE_ROWS else [])


# "How do I download the protein sequences for all C. albicans SC5314 ORFs?": CGD's ready-made files (the model
# invented Batch Download steps and a file name)
BULK_VERB_RE = re.compile(r"\b(?:download|get|obtain|retrieve|fasta)\b", re.IGNORECASE)
BULK_ALL_RE = re.compile(r"\b(?:all|every|whole[- ]genome|genome[- ]wide|entire|complete)\b", re.IGNORECASE)
BULK_KIND_RE = re.compile(r"\b(protein|translations?|coding|cds|genomic|dna|chromosomes?|orfs?|sequences?)\b",
                          re.IGNORECASE)
STRAIN_NAME_RE = re.compile(r"SC5314|B8441|B11221|CBS138|CDC317|CD36|WO1|MYA3404", re.IGNORECASE)
BULK_LIST_RE = re.compile(r"\b(?:my|a|these|those) (?:gene )?list\b|\blist of (?:genes|names)\b", re.IGNORECASE)
# Species -> (download folder, file prefix, protein file): checked against the download directory
BULK_DOWNLOADS = (
    (r"\balbicans\b", "C_albicans_SC5314", "C_albicans_SC5314/Assembly22/current", "C_albicans_SC5314_A22_current_",
     "orf_trans_all"),
    (r"\bauris\b", "C_auris_B8441", "C_auris_B8441/current", "C_auris_B8441_current_", "orf_trans_all"),
    (r"\bglabrata\b|\bNakaseomyces\b", "C_glabrata_CBS138", "C_glabrata_CBS138/current", "C_glabrata_CBS138_current_",
     "orf_trans_all"),
    (r"\bparapsilosis\b", "C_parapsilosis_CDC317", "C_parapsilosis_CDC317/current",
     "C_parapsilosis_CDC317_current_", "orf_trans_all"),
    (r"\bdubliniensis\b", "C_dubliniensis_CD36", "C_dubliniensis_CD36/current", "C_dubliniensis_CD36_current_",
     "orf_trans_all"),
    (r"\btropicalis\b", "C_tropicalis_MYA-3404", "C_tropicalis_MYA-3404/current", "C_tropicalis_current_",
     "default_protein"),
)


def _answer_bulk_download(db: Session, question: str) -> Optional[ChatResponse]:
    """Sequences of all of a species' genes: the FASTA files in CGD's download directory, linked."""
    if not (BULK_VERB_RE.search(question) and BULK_ALL_RE.search(question) and BULK_KIND_RE.search(question)) \
            or BULK_LIST_RE.search(question) \
            or any(not STRAIN_NAME_RE.fullmatch(n) for n in GENE_NAME_RE.findall(question)):
        return None
    species = next((b for b in BULK_DOWNLOADS if re.search(b[0], question, re.IGNORECASE)), BULK_DOWNLOADS[0])
    _, strain, folder, prefix, protein = species
    kinds = {k.lower() for k in BULK_KIND_RE.findall(question)}
    files = []
    if kinds & {"protein", "translation", "translations"}:
        files.append(("Protein sequences of all ORFs", f"{prefix}{protein}.fasta.gz"))
    if kinds & {"coding", "cds"}:
        files.append(("Coding sequences of all ORFs", f"{prefix}orf_coding.fasta.gz"))
    if kinds & {"genomic", "dna"}:
        files.append(("Genomic sequences of all ORFs", f"{prefix}orf_genomic.fasta.gz"))
    if kinds & {"chromosome", "chromosomes"}:
        files.append(("Chromosome sequences", f"{prefix}chromosomes.fasta.gz"))
    if not files:  # "all sequences" / "all ORFs": the main ones
        files = [("Protein sequences of all ORFs", f"{prefix}{protein}.fasta.gz"),
                 ("Coding sequences of all ORFs", f"{prefix}orf_coding.fasta.gz"),
                 ("Chromosome sequences", f"{prefix}chromosomes.fasta.gz")]
    base = f"/download/sequence/{folder}/"
    words = strain.split("_")
    label = f"*{words[0]}. {words[1]}* {' '.join(words[2:])}"
    lines = [f"CGD has ready-made FASTA files for {label} in its sequence download directory, "
             f"[{folder}]({base}):",
             "\n".join(f"- **{what}:** [{name}]({base}{name})" for what, name in files),
             "The directory also has the other sequence sets and earlier versions; other species are in the "
             "[sequence download directory](/download/sequence/). For the sequences of your own list of genes, use "
             "[Batch Download](/batch-download)."]
    return ChatResponse(reply="\n\n".join(lines), model=settings.llm_model,
                        sources=[Source(label=f"Sequence downloads: {folder}", link=base)])


SYNTENY_QUESTION_RE = re.compile(r"\bsynten\w*|\bgene order\b|\bneighbou?ring genes\b|\bflanking genes\b",
                                 re.IGNORECASE)


def _answer_synteny(db: Session, question: str) -> Optional[ChatResponse]:
    """
    "Which genes share conserved synteny with KAR9?": the Synteny Browser's data for the named gene, written by the
    server (the model said CGD had no synteny data).
    """
    if not SYNTENY_QUESTION_RE.search(question):
        return None
    for gene in dict.fromkeys(GENE_NAME_RE.findall(question)):
        found = chat_tools.get_conserved_synteny(db, gene)
        block = chat_tools.synteny_block(found)
        if block:
            return ChatResponse(reply=block, model=settings.llm_model,
                                tools_used=[ToolUse(name="get_conserved_synteny", arguments={"gene": gene})],
                                sources=[Source(label=f"{found['gene']} synteny", link=found["synteny_browser"])])
    return None


def _answer_topics_for_term(db: Session, question: str) -> Optional[ChatResponse]:
    """
    A question about the literature topics of a term (a chemical, process or condition) and no gene: the topics
    curators tagged most often on papers whose title mentions it, written by the server (the model described CGD
    search features that do not exist).
    """
    if not TOPIC_TAG_QUESTION_RE.search(question) or GENE_NAME_RE.search(question):
        return None
    found = TERM_IN_QUESTION_RE.search(question)
    term = next((g for g in found.groups() if g), None) if found else None
    if not term:
        return None
    data = chat_tools.literature_topics_for_term(db, term)
    if data.get("error") or not data.get("topics"):
        return None
    listed = "; ".join(f"{t['topic']} ({t['papers']:,})" for t in data["topics"])
    pages = chat_tools.site_pages()
    guide = ("/help/literature-topics" if "/help/literature-topics" in pages else None)
    reply = (f"Of the {data['papers']:,} CGD papers with \"{data['term']}\" in the title, the literature topics "
             f"curators tagged most often (papers per topic): {listed}."
             + (f" The [Literature Guide help]({guide}) describes each topic." if guide else ""))
    sources = [Source(label=f"literature topics of papers on {data['term']}")]
    if guide:
        sources.append(Source(label="Literature Guide help", link=guide))
    return ChatResponse(reply=reply, model=settings.llm_model, sources=sources,
                        tools_used=[ToolUse(name="literature_topics_for_term", arguments={"term": data["term"]})])


# A follow-up about the previous answer's genes ("Do any studies identify members of this set ...")
FOLLOWUP_SET_RE = re.compile(r"\b(?:this|these|those|that|the above) (?:set|list|genes?|group)\b|\b(?:of|among|any of|"
                             r"which of|none of|all of) (?:them|these|those)\b|\bmembers of (?:this|that|the)\b",
                             re.IGNORECASE)
# A question about drugs, answered from the chemicals of CGD's "resistance to chemicals" phenotypes
DRUG_QUESTION_RE = re.compile(r"\b(?:drugs?|antifungals?|azoles?|echinocandins?|polyenes?|fluconazole|voriconazole|"
                              r"itraconazole|posaconazole|ketoconazole|caspofungin|micafungin|anidulafungin|"
                              r"amphotericin|nystatin|flucytosine|terbinafine)\b", re.IGNORECASE)
PREVIOUS_LIST_NOTE = ("These come from CGD's curated phenotype annotations; papers may report more, and each gene's "
                      "phenotype tab has the conditions and references.")


def _summarize(annotations: set, chemicals: Optional[set] = None) -> str:
    """Annotations as text: by chemical ("fluconazole: decreased (null)") or as changes ("decreased (null)")."""
    def change(qual, mutant):
        return f"{qual or 'changed'} ({mutant})" if mutant else (qual or "changed")

    if chemicals is None:
        return ", ".join(sorted({change(q, m) for q, m, _ in annotations}))
    by_chemical: dict[str, set] = defaultdict(set)
    for q, m, chem in annotations:
        if chem and chem.lower() in chemicals:
            by_chemical[chem].add(change(q, m))
    return "; ".join(f"{chem}: {', '.join(sorted(v))}" for chem, v in sorted(by_chemical.items()))


DRUG_BLOCK_START = "**Chemicals in CGD's phenotype annotations"
# The model's own drug section: a short heading line ("Drug responses", "**Drug resistance**")
DRUG_HEADING_RE = re.compile(r"^\W*(?:#+\s*)?(?:\*\*)?(?:drug|antifungal|chemical)s?\b[^.\n]{0,40}$", re.IGNORECASE)


def _with_drug_block_fallback(db: Session, response: ChatResponse, question: str) -> ChatResponse:
    """
    A drug question about one named gene answered without a gene lookup (the model only searched the site): the
    gene's chemicals line from its phenotype annotations, before the Main GO and cites lines.
    """
    names = [n.upper() for n in GENE_NAME_RE.findall(question) if not STRAIN_NAME_RE.fullmatch(n)]
    if (not DRUG_QUESTION_RE.search(question) or len(set(names)) != 1 or DRUG_BLOCK_START in response.reply
            or response.tables):
        return response
    compare = SPECIES_WORD_RE.search(question)
    try:
        block = _drug_block(db, names[0], None, compare.group(1) if compare else None)
    except Exception as exc:  # the answer stands without it
        logger.warning("chat: no fallback drug block for %s: %s", names[0], exc)
        return response
    if not block:
        return response
    paragraphs = response.reply.split("\n\n")
    at = next((i for i, p in enumerate(paragraphs) if MAIN_GO_LINE_RE.match(p) or CITES_START_RE.match(p)),
              len(paragraphs))
    head = _drop_missing_claims("\n\n".join(paragraphs[:at])).split("\n\n")
    reply = "\n\n".join(head + [block] + paragraphs[at:])
    return response.model_copy(update={"reply": reply})


def _drug_summary(db: Session, name: str) -> str:
    """A gene's chemicals from its "resistance to chemicals" phenotypes, antifungal drugs first."""
    phenotypes = chat_tools.phenotypes_of_genes(db, [name], "resistance to chemicals").get(name)
    if not phenotypes:
        return "none (no curated resistance-to-chemicals phenotypes)."
    annotations = phenotypes["annotations"]
    drugs = _summarize(annotations, chat_tools.ANTIFUNGALS)
    others = sorted({c for _, _, c in annotations if c and c.lower() not in chat_tools.ANTIFUNGALS})
    more = f", and {len(others) - 10} more" if len(others) > 10 else ""
    text = f"{drugs}." if drugs else "no antifungal drugs."
    return text + (f" Other chemicals: {', '.join(others[:10])}{more}." if others else "")


def _drug_block(db: Session, gene: str, organism: Optional[str] = None,
                compare: Optional[str] = None) -> Optional[str]:
    """
    One gene's chemicals from CGD's "resistance to chemicals" phenotypes, antifungal drugs first with direction
    and mutant type ("fluconazole: increased (gain of function)"), for drug questions about the gene. With
    ``compare`` (a species the question also names: "how does this differ in C. glabrata?"), the same for that
    species' gene of the same name (the model said CGD had no C. glabrata data).
    """
    found = chat_tools.get_gene(db, gene, organism)
    if not isinstance(found, dict) or found.get("found") is False or found.get("error") or not found:
        return None
    org = next((o for o in found if o.startswith("Candida albicans")), next(iter(found)))
    entry = found[org] if isinstance(found[org], dict) else {}
    name, label = entry.get("systematic_name"), entry.get("gene_name") or entry.get("systematic_name")
    if not name:
        return None
    if label and label.upper() != gene.upper() and not re.fullmatch(r"[\w.]*\d[\w.]*_[AB]|orf19\.\S+", gene):
        label = f"{label} ({gene.upper()})"  # CGD's name and the one asked about (GSC1 for FKS1)
    text = f"{DRUG_BLOCK_START} for {label}:** {_drug_summary(db, name)}"
    tail = " The gene's phenotype tab has the conditions and references."
    other = chat_tools.get_gene(db, gene, compare) if compare and compare.lower() not in org.lower() else None
    if isinstance(other, dict) and not other.get("error") and other.get("found") is not False:
        org2, entry2 = next(((o, e) for o, e in other.items() if compare.lower() in o.lower()), (None, None))
        if entry2 and entry2.get("systematic_name"):
            label2 = entry2.get("gene_name") or entry2["systematic_name"]
            if label2 != entry2["systematic_name"]:
                label2 += f" ({entry2['systematic_name']})"
            # Plain bold: the page cannot show italics inside bold
            text += f" **In C. {compare.lower()}, {label2}:** {_drug_summary(db, entry2['systematic_name'])}"
            tail = " The genes' phenotype tabs have the conditions and references."
    return text + tail


SENTENCE_END_RE = re.compile(r"(?<=[.!?])\s+")
NOT_SENTENCE_END_RE = re.compile(r"(?:\b[A-Z]|\bal|\be\.g|\bi\.e|\bvs|\bcf)\.$")


def _split_sentences(text: str) -> list[str]:
    """
    Sentences of a model answer: split after . ! or ?, but not after an initial or "et al." and never inside a link's
    [label] (cutting at "Russell et al." left half a link behind when one part was dropped).
    """
    parts, start = [], 0
    for m in SENTENCE_END_RE.finditer(text):
        before = text[start:m.start()]
        if NOT_SENTENCE_END_RE.search(before) or text[:m.start()].count("[") > text[:m.start()].count("]"):
            continue
        parts.append(before)
        start = m.end()
    parts.append(text[start:])
    return parts


def _drop_orphan_links(text: str) -> str:
    """The tail of a link whose [label start was cut off ("... cells. 2022, PMID 361](/reference/X), ...")."""
    lines = []
    for line in text.split("\n"):
        depth, cut = 0, []
        for m in re.finditer(r"\[|\]\((/[^)\s]*)\)", line):
            if m.group(0) == "[":
                depth += 1
            elif depth:
                depth -= 1
            else:  # from the sentence or clause start before it to the link's end
                begin = max(line.rfind(". ", 0, m.start()) + 2, line.rfind("(", 0, m.start()) + 1, 0)
                cut.append((begin, m.end()))
        for begin, end in reversed(cut):
            line = line[:begin] + line[end:]
        if cut:
            line = re.sub(r"\s+([,;.)])", r"\1", line)
            line = re.sub(r"(?<=[.(]) ?[,;] ?", " ", line).replace("( ", "(")
        lines.append(line)
    return "\n".join(lines)


# A model sentence saying CGD lacks something ("CGD does not provide a list of other genes ...")
MISSING_CLAIM_RE = re.compile(r"\b(?:does not|doesn't|do not|cannot|can't) (?:\w+ly )?"
                              r"(?:provide|list|include|contain|have|record|"
                              r"show|give|be identified)\b|"
                              r"\b(?:does not|doesn't) have an? (?:[\w-]+ ){0,2}page\b|"
                              r"\bno (?:CGD )?(?:locus |gene )?page\b|"
                              r"\bcannot (?:confirm|determine|evaluate|say)\b|\bprovides? no evidence\b|"
                              r"\bno (?:additional|other|further) genes?\b|"
                              r"\bnot (?:available|provided|listed|recorded)\b|\bcannot be (?:identified|determined)\b|"
                              r"\b(?:has|have|contains?|holds?) no (?:[\w-]+ ){0,2}"
                              r"(?:studies|papers|data|records?|information|evidence|annotations?)\b|"
                              r"\bno (?:\w+ )?(?:studies|papers) (?:that )?(?:\w+ )?(?:link|associate|connect|tie)|"
                              r"\bsearch(?:es)?\b[^.]*\b(?:returned|gave|found|yielded) (?:no|nothing|zero)\b|"
                              r"\b(?:returned|gave|yielded) no (?:results|hits|matches)\b",
                              re.IGNORECASE)


def _drop_missing_claims(text: str) -> str:
    """The model's sentences saying CGD lacks data, in an answer the server adds that data to."""
    lines = []
    for line in text.split("\n"):
        if LIST_ITEM_RE.match(line):
            lines.append(line)
            continue
        parts = _split_sentences(line)
        kept = [x for x in parts if not MISSING_CLAIM_RE.search(x)]
        if line.strip() and not "".join(kept).strip():
            continue
        lines.append(" ".join(kept))
    return re.sub(r"\n{3,}", "\n\n", "\n".join(lines)).strip()


def _drop_drug_section(text: str) -> str:
    """The model's own drug section (a drug heading and what follows, up to the Main GO or cites line)."""
    lines = text.split("\n")
    start = next((i for i, line in enumerate(lines) if DRUG_HEADING_RE.match(line.strip())), None)
    if start is None:
        return text
    end = next((i for i in range(start + 1, len(lines)) if MAIN_GO_LINE_RE.match(lines[i])
                or CITES_START_RE.match(lines[i])), len(lines))
    return re.sub(r"\n{3,}", "\n\n", "\n".join(lines[:start] + lines[end:])).strip()


def _answer_about_previous_list(db: Session, history: list[ChatMessage]) -> Optional[ChatResponse]:
    """
    A follow-up about the previous answer's gene list ("Do any studies identify members of this set as important for
    drug resistance?"), answered for every gene in it from CGD's curated phenotypes, written by the server: drug
    questions from the chemicals of "resistance to chemicals" annotations, others from the phenotype the question
    names. None when the question is not such a follow-up or names nothing CGD's phenotypes record.
    """
    question = history[-1].content
    previous = next((m for m in reversed(history[:-1]) if m.role == "assistant"), None)
    if not previous or not previous.genes or not FOLLOWUP_SET_RE.search(question):
        return None
    drug = bool(DRUG_QUESTION_RE.search(question))
    if drug:
        observable, qualifier = "resistance to chemicals", None
    else:
        terms = chat_tools.phenotype_terms(db, question)
        if not terms:
            return None
        observable, qualifier = terms["observable"], terms["qualifier"]
    found = chat_tools.phenotypes_of_genes(db, previous.genes, observable, qualifier)
    n = len(previous.genes)
    title = previous.gene_list or "the previous list"
    where = f"the {n:,} genes in the previous answer's list ({title[:1].lower() + title[1:]})"
    order = [g for g in previous.genes if g in found]
    antifungal = [g for g in order if drug and _summarize(found[g]["annotations"], chat_tools.ANTIFUNGALS)]
    others = [g for g in order if g not in antifungal]
    change = (f"{qualifier} {observable}" if qualifier
              else f"altered {observable} (decreased, increased, absent or abnormal)")
    if drug:
        opening = (f"Of {where}, {len(antifungal):,} {'has' if len(antifungal) == 1 else 'have'} a curated mutant "
                   f"phenotype of altered resistance to an antifungal drug in CGD"
                   + (f"; {len(others):,} more {'has' if len(others) == 1 else 'have'} one for other chemicals only"
                      if others else "") + ".")
    else:
        opening = (f"Of {where}, {len(order):,} {'has' if len(order) == 1 else 'have'} a curated mutant phenotype of "
                   f"{change} in CGD.")
    opening += f" {PREVIOUS_LIST_NOTE}"
    ranked = antifungal + others

    def summary(g):
        annotations = found[g]["annotations"]
        if not drug:
            return _summarize(annotations)
        named = _summarize(annotations, chat_tools.ANTIFUNGALS)
        rest = sorted({c for _, _, c in annotations if c and c.lower() not in chat_tools.ANTIFUNGALS})
        more = f", and {len(rest) - 8} more" if len(rest) > 8 else ""
        return named or (f"other chemicals: {', '.join(rest[:8])}{more}" if rest else "resistance to chemicals")

    rows = []
    for g in ranked:
        entry = found[g]
        row = {"feature_name": g, "gene": entry["gene"], "description": entry["description"]}
        if drug:
            rest = sorted({c for _, _, c in entry["annotations"] if c and c.lower() not in chat_tools.ANTIFUNGALS})
            row.update({"antifungals": _summarize(entry["annotations"], chat_tools.ANTIFUNGALS),
                        "other_chemicals": ", ".join(rest)})
        else:
            row["phenotype"] = _summarize(entry["annotations"])
        rows.append(row)
    organism = chat_tools.organism_label(db, found[ranked[0]]["organism_no"]) if ranked else None
    columns = ([("antifungals", "Antifungal drugs"), ("other_chemicals", "Other chemicals")] if drug
               else [("phenotype", observable[:1].upper() + observable[1:])])
    table_title = ("Genes of the previous list with altered resistance to chemicals" if drug
                   else f"Genes of the previous list whose mutants show {change}")
    table = chat_tools._gene_table(db, table_title, organism, rows, columns) if rows else None
    examples = [f"- [{found[g]['gene'] or g}](/locus/{g})" + (f" ({g})" if found[g]["gene"] else "")
                + f" - {summary(g)}" for g in ranked[:chat_tools.EXAMPLE_GENES]]
    reply = opening + ("\n\nExamples, in the previous list's order:\n" + "\n".join(examples) if examples else "")
    return ChatResponse(reply=reply, model=settings.llm_model,
                        tools_used=[ToolUse(name="genes_with_phenotype", arguments={"observable": observable})],
                        sources=[Source(label=f"CGD curated phenotypes of the previous list's {n:,} genes")],
                        tables=[GeneTable(**table)] if table else [])


# A message that is only thanks, a greeting or an acknowledgement
PLEASANTRY_RE = re.compile(r"^\s*(?:(?:thanks?(?: you)?(?: (?:so|very) much)?|thx|ty|many thanks|great|perfect|"
                           r"ok(?:ay)?|got it|cool|nice|awesome|hi|hello|hey|good (?:morning|afternoon|evening)|"
                           r"bye|goodbye)[\s,]*)+[.!]*\s*$", re.IGNORECASE)
PLEASANTRY_REPLY = ("You're welcome. Ask me anything else about Candida genes, GO terms, phenotypes, regulation or "
                    "papers in CGD.")


def chat(db: Session, history: list[ChatMessage]) -> ChatResponse:
    """Answer the last user message, letting the model call CGD lookups first."""
    if not is_enabled():
        raise ChatUnavailable("The chat assistant is not configured on this server.")
    if PLEASANTRY_RE.match(history[-1].content):
        # "thank you", "ok", "hi": nothing to look up (a required lookup made the model repeat its last answer)
        return ChatResponse(reply=PLEASANTRY_REPLY, model=settings.llm_model)
    topics = _answer_topics_for_term(db, history[-1].content)
    if topics:
        return topics
    for server_answer in (_answer_nearby, _answer_bulk_download):
        try:
            answered = server_answer(db, history[-1].content)
        except Exception as exc:  # the model answers instead
            logger.warning("chat: %s failed: %s", server_answer.__name__, exc)
            answered = None
        if answered:
            return answered
    synteny = _answer_synteny(db, history[-1].content)
    if synteny:
        return synteny
    tool_help = _answer_tool_howto(history[-1].content)
    if tool_help:
        return _with_blast_genomes(tool_help, history[-1].content)
    for server_answer in (_answer_sc_ortholog_function, _answer_cite_and_report, _answer_species_files,
                          _answer_no_sc_ortholog,
                          _answer_iron_acquisition, _answer_essential_genes, _answer_mtl_locus,
                          _answer_flanking_sequence, _answer_suffix, _answer_orf_counts,
                          _answer_unknown_gene, _answer_sequence_ortholog,
                          _answer_papers_by_year,
                          _answer_alleles_concept, _answer_genetic_code, _answer_old_name, _answer_orthologs,
                          _answer_gene_family, _answer_recent_papers):
        try:
            answered = server_answer(db, history[-1].content)
        except Exception as exc:  # the model answers instead
            logger.warning("chat: %s failed: %s", server_answer.__name__, exc)
            answered = None
        if answered:
            return answered
    try:
        followup = _answer_about_previous_list(db, history)
    except Exception as exc:  # the model answers instead
        logger.warning("chat: follow-up on the previous list failed: %s", exc)
        followup = None
    if followup:
        return followup
    cache_key = (settings.llm_model, _question_key(history[-1].content)) if len(history) == 1 else None
    if cache_key:
        cached = answer_cache.get(cache_key)
        if cached is not None:
            return cached.model_copy(update={"cached": True})
    response = _with_fallback_list(db, _answer(db, history), history[-1].content)
    if not response.tables:
        # A transcription-factor question the model answered without the gene list (it looked up two genes)
        tfs = _answer_tfs_for_process(db, history[-1].content)
        response = tfs or response
    response = _with_reference_labels(db, response)
    response = _with_second_list(db, response, history[-1].content)
    response = _with_conservation(db, response, history[-1].content)
    response = _with_qualifier_evidence(db, response, history[-1].content)
    response = _with_gene_phenotypes(db, response, history[-1].content)
    response = _with_drug_block_fallback(db, response, history[-1].content)
    response = _with_ortholog_block(db, response, history[-1].content)
    response = _with_paper_status(db, response, history[-1].content)
    response = _with_domain_block(db, response, history[-1].content)
    response = _with_same_gene_answer(db, response, history[-1].content)
    response = _with_gene_structure(db, response, history[-1].content)
    response = _with_go_evidence_split(db, response, history[-1].content)
    response = _with_sequence_block(db, response, history[-1].content)
    response = _with_named_gene_block(db, response, history[-1].content)
    response = _with_regulation_both_ways(db, response, history[-1].content)
    response = _with_regulation_targets_line(response, history[-1].content)
    response = _with_gene_source_labels(response)
    response = _with_blast_genomes(response, history[-1].content)
    reply = re.sub(r"\s*\(\s*link\s*:\s*(?=\[)", " (", response.reply)  # "resistance(link:[Barker ...](...))"
    # "[Srikantha et al. 2013](/reference/X)))": closing brackets with no opening one before the link
    reply = re.sub(r"(\]\([^)\s]+\))\)+", lambda m: m.group(1) if not _opened_before(reply, m.start()) else m.group(0),
                   reply)
    # "the NDT80 literature page ([NDT80](/locus/NDT80))": the link goes to the gene's Literature tab
    reply = re.sub(r"(literature (?:page|tab)[^\n\[]{0,20}\[[^\]\n]+\]\(/locus/[^)?\s]+)\)", r"\1?tab=literature)",
                   reply, flags=re.IGNORECASE)
    # A stub left at a paragraph's end after a cleanup dropped the rest of its sentence ("... responses. Its")
    reply = _drop_trailing_stubs(reply)
    # Italics inside bold ("**2,265 have no *S. cerevisiae* ortholog**") show as stray asterisks on the page
    reply = re.sub(r"\*\*([^*\n]*?)\*([^*\n]+?)\*([^*\n]*?)\*\*", r"**\1\2\3**", reply)
    # Two links side by side with only a space between them ("[GO Term Finder](...) [GO Slim Mapper](...)")
    reply = re.sub(r"(\]\([^)\s]+\)) (?=\[[^\]\n]+\]\(/)", r"\1 and ", reply)
    reply = re.sub(r"\bCG D(?=['\u2019]s\b|\b)", "CGD", reply)  # a stray space the model put in the name
    reply = _drop_duplicate_lines(reply)
    # "BCR1 (systematic name not shown) is ...": a note about the model's own lookup
    reply = re.sub(r"\s*\((?:systematic name|CGDID|CGD ID) (?:not shown|not given|not available|not listed|unknown)\)",
                   "", reply)
    # A paper link labelled with a gene name ("STE12 (YHR084W) /[STE12](/reference/CAL0081944)") points to a paper,
    # not the gene: it goes
    reply = re.sub(r"[ \t]*/?[ \t]*\[([A-Za-z][A-Za-z0-9]{1,5}\d[A-Za-z]?)\]\(/reference/[^)\s]+\)", "", reply)
    # "STE12 (no CGD locus page for STE12 in S. cerevisiae)": CGD has S. cerevisiae gene pages
    reply = re.sub(r"\s*\([^()\n]*\bno (?:CGD )?(?:locus |gene )?page\b[^()\n]*\)", "", reply)
    # "CGD's description of the STE12 homologue cites: <papers>" describes no gene's description
    reply = re.sub(r"CGD['\u2019]s description of (?:the )?[\w.-]+ (?:homologue|homolog|orthologue|ortholog)s? cites:",
                   "Papers:", reply)
    reply = _with_paper_species(_drop_orphan_links(_drop_main_go_bullets(_drop_repeated_systematic_line(reply))),
                                history[-1].content, response)
    if not any(t.name == "get_gene" for t in response.tools_used):
        # No gene description behind the answer: its "CGD's description cites:" line lists pages, not papers
        reply = DESCRIPTION_CITES_LABEL_RE.sub("See:", reply)
    if "**Location of " in reply:
        located = _with_location_opening(db, reply, history[-1].content)
        reply = located if located != reply else _drop_model_location(reply)
    seen_sources, sources = set(), []
    for src in response.sources:  # one line per source (the model looked the gene up several times)
        if (src.label, src.link) not in seen_sources:
            seen_sources.add((src.label, src.link))
            sources.append(src)
    response = response.model_copy(update={"reply": _comma_numbers(reply), "sources": sources})
    if cache_key and response.reply not in (NO_ANSWER, UNFINISHED):
        answer_cache.set(cache_key, response, settings.chat_cache_seconds)
    return response


# "What phenotypes have been reported for efg1 null mutants, and in which strain backgrounds?": the annotations
# themselves, written by the server (the model said all were in SC5314 and mixed other mutant types into the list)
# Phenotypes a question can single out ("specifically for filamentation and virulence"): (label, observable pattern)
PHENOTYPE_FOCUS = (
    ("filamentation", r"filament|hyph|pseudohyph|germ tube|invasive growth"),
    ("virulence", r"virulen|host"),
    ("biofilm formation", r"biofilm"),
    ("adhesion", r"adhesi|adherence"),
    ("drug resistance", r"resistance to chemicals|antifungal|drug"),
    ("cell wall", r"cell wall"),
    ("white-opaque switching", r"switching|opaque"),
)
ESSENTIAL_QUESTION_RE = re.compile(r"\bessential\b|\bviab\w*|\binviab\w*|\blethal\b", re.IGNORECASE)
GENE_PHENOTYPES_RE = re.compile(r"\bphenotypes?\b", re.IGNORECASE)
LOOSE_GENE_RE = re.compile(r"\b([A-Za-z]{2,5}\d{1,3}[A-Za-z]?|[A-Za-z]\d_\d{5}[CW]_[AB])\b")
NULL_WORDS_RE = re.compile(r"\b(?:null|delet\w*|knock[- ]?outs?|homozygous)\b", re.IGNORECASE)
MAX_PHENOTYPE_LINES = 25


def _with_gene_phenotypes(db: Session, response: ChatResponse, question: str) -> ChatResponse:
    """
    A question about one gene's mutant phenotypes: each phenotype (observable and direction) of the mutant type
    asked for, with its annotation count, strain backgrounds and conditions or chemicals as CGD records them, a line
    of strain backgrounds, and the Phenotype tab. The model's opening, Main GO line and description papers stay.
    """
    if not GENE_PHENOTYPES_RE.search(question) or not any(t.name == "get_phenotypes" for t in response.tools_used):
        return response
    names = [n.upper() for n in LOOSE_GENE_RE.findall(question) if not STRAIN_NAME_RE.fullmatch(n)]
    if not names:
        return response
    try:
        results, gene = chat_tools._per_gene(db, chat_tools.locus_service.get_locus_phenotype_details, names[0], None)
    except Exception as exc:  # the model's answer stands
        logger.warning("chat: no phenotype list for %s: %s", names[0], exc)
        return response
    if not results:
        return response
    org = next((o for o in results if o.startswith("Candida albicans")), next(iter(results)))
    asked = "null" if NULL_WORDS_RE.search(question) else next(
        (m for m in chat_tools.MUTANT_TYPES[1:] if m in question.lower()), None)
    annotations = [a for a in results[org].get("annotations") or []
                   if asked is None or (a.get("mutant_type") or "").lower() == asked]
    if not annotations:
        return response
    groups: dict = {}
    strains: Counter = Counter()
    for ann in annotations:
        key = (ann["phenotype"]["display_name"], ann.get("qualifier"), ann.get("mutant_type"))
        group = groups.setdefault(key, {"n": 0, "strains": Counter(), "conditions": set(), "chemicals": set()})
        group["n"] += 1
        strain = ann.get("strain") or "Not recorded"
        group["strains"][strain] += 1
        strains[strain] += 1
        for detail in ann.get("details") or []:
            if detail.get("property_type") in ("Condition", "virulence_model") and detail.get("property_value"):
                group["conditions"].add(detail["property_value"])
        group["chemicals"].update(c["property_value"] for c in ann.get("chemicals") or [] if c.get("property_value"))

    def strain_list(counter: Counter) -> str:
        known = [f"{s} ({n})" for s, n in counter.most_common() if s != "Not recorded"]
        missing = counter.get("Not recorded")
        return ", ".join(known + ([f"not recorded ({missing})"] if missing else []))

    lines, focus_lines = [], []
    focus = [(label, re.compile(pattern, re.IGNORECASE)) for label, pattern in PHENOTYPE_FOCUS
             if re.search(pattern, question, re.IGNORECASE)]
    for (observable, qualifier, mutant), g in sorted(groups.items(), key=lambda kv: -kv[1]["n"])[:MAX_PHENOTYPE_LINES]:
        label = f"{observable}: {qualifier}" if qualifier else observable
        extra = [f"strains: {strain_list(g['strains'])}"]
        if g["chemicals"]:
            extra.append("chemicals: " + ", ".join(sorted(g["chemicals"])[:6]))
        if g["conditions"]:
            shown = sorted(g["conditions"])
            more_conditions = f" (and {len(shown) - 3} more)" if len(shown) > 3 else ""
            extra.append("conditions: " + "; ".join(shown[:3]) + more_conditions)
        count = f"{g['n']} annotation{'s' if g['n'] != 1 else ''}"
        line = f"- **{label}** ({'' if asked else mutant + '; '}{count}); " + "; ".join(extra)
        (focus_lines if any(rx.search(observable) for _, rx in focus) else lines).append(line)
    more = len(groups) - MAX_PHENOTYPE_LINES
    tab = f"/locus/{gene}?tab=phenotype"
    mutants = f"{asked} mutants" if asked else "mutants"
    head = (f"CGD has {len(annotations):,} curated phenotype annotations for **{gene}** {mutants} "
            f"({len(groups)} phenotype{'s' if len(groups) != 1 else ''}). Strain backgrounds: {strain_list(strains)}.")
    if ESSENTIAL_QUESTION_RE.search(question):
        nulls = [a for a in results[org].get("annotations") or [] if (a.get("mutant_type") or "").lower() == "null"]
        viable = sum(1 for a in nulls if a["phenotype"]["display_name"].lower() == "viable")
        inviable = sum(1 for a in nulls if a["phenotype"]["display_name"].lower() == "inviable")
        n = lambda k: f"{k} annotation{'s' if k != 1 else ''}"  # noqa: E731
        if viable and not inviable:
            verdict = f"**{gene} null mutants are viable** in CGD's phenotype annotations ({n(viable)}), so it is " \
                      "not essential."
        elif inviable and not viable:
            verdict = f"**{gene} null mutants are inviable** in CGD's phenotype annotations ({n(inviable)}), so it " \
                      "is essential."
        elif viable and inviable:
            verdict = (f"CGD's phenotype annotations differ for **{gene}** null mutants: viable ({n(viable)}) and "
                       f"inviable ({n(inviable)}); the Phenotype tab gives the strains and conditions.")
        else:
            verdict = f"CGD has no viable or inviable annotation for **{gene}** null mutants."
        head = f"{verdict}\n\n{head}"
    tail = (f"{more} more phenotypes are on the [Phenotype tab]({tab})." if more > 0
            else f"All annotations, with their papers, are on the [Phenotype tab]({tab}).")
    if focus:
        named = " and ".join(dict.fromkeys(label for label, _ in focus))
        body = (f"**{named[:1].upper() + named[1:]}:**\n" + ("\n".join(focus_lines) if focus_lines else
                                                             "- none among these annotations")
                + ("\n\n**Other phenotypes:**\n" + "\n".join(lines) if lines else "") + "\n\n" + tail)
    else:
        body = "\n".join(lines) + "\n\n" + tail
    paragraphs = response.reply.split("\n\n")
    opening = paragraphs[0] if not re.search(r"phenotyp|strain", paragraphs[0], re.IGNORECASE) else ""
    kept = [p for p in paragraphs[1:] if p.lstrip("*").startswith(("Main GO", "CGD"))]
    reply = "\n\n".join([p for p in (opening, head, body) if p] + kept)
    return response.model_copy(update={"reply": reply})


# "Is EFG1 a verified or uncharacterized ORF, and what evidence supports that?": CGD's rule and the gene's own
# experimental GO annotations, written by the server (the model said the description's papers verified it)
QUALIFIER_QUESTION_RE = re.compile(r"\b(?:verified|uncharacteri[sz]ed|dubious)\b", re.IGNORECASE)
# Codes that do not count as experimental for CGD's Verified label (the help pages' list, plus ND: no data)
NON_EXPERIMENTAL_CODES = {"IEA", "ISS", "RCA", "ISA", "ISM", "ISO", "NAS", "ND"}
QUALIFIER_HELP_PAGES = ("/help/locus", "/help/feature-search", "/help/sequence")
ALBICANS_NAME_RE = re.compile(r"C[1-7R]_\d{5}[WC]_[AB]|orf19\.\d+(?:\.\d+)?", re.IGNORECASE)
QUALIFIER_CLAIM_RE = re.compile(r"verif|evidence|uncharacteri|dubious", re.IGNORECASE)


def _qualifier_rule(qualifier: str) -> Optional[tuple[str, str]]:
    """CGD's help-page sentence saying when an ORF gets ``qualifier`` (Verified, Uncharacterized, Dubious)."""
    sections = chat_tools._help_sections()[0]
    for path in QUALIFIER_HELP_PAGES:
        for sec in sections:
            if sec.get("path") != path or not sec.get("text"):
                continue
            for sentence in SENTENCE_SPLIT_RE.split(sec["text"]):
                if re.search(rf"\b{qualifier}\b", sentence) and re.search(
                        r"labeled as|meaning|\bclassified (?:in CGD )?as|if there|\bare unlikely", sentence):
                    link = f"{path}#{sec['anchor']}" if sec.get("anchor") else path
                    return sentence.strip(), link
    return None


def _with_qualifier_evidence(db: Session, response: ChatResponse, question: str) -> ChatResponse:
    """A question whether a gene is Verified, Uncharacterized or Dubious: the model's evidence paragraph is
    replaced by CGD's rule (quoted from the help pages) and the gene's GO terms with experimental evidence codes."""
    found = GENE_NAME_RE.search(question)
    if not QUALIFIER_QUESTION_RE.search(question) or not found:
        return response
    try:
        data = chat_tools.get_gene(db, found.group(1))
        if not isinstance(data, dict) or data.get("error") or not data:
            return response
        org = next((o for o in data if o.startswith("Candida albicans")), next(iter(data)))
        gene = data[org]
        qualifier = (gene.get("qualifier") or "").split("|")[0].strip()
        rule = _qualifier_rule(qualifier) if qualifier else None
        go = chat_tools.get_go_annotations(db, gene.get("systematic_name") or found.group(1), org)
    except Exception as exc:  # the model's answer stands
        logger.warning("chat: no qualifier evidence for %s: %s", found.group(1), exc)
        return response
    if not rule or not isinstance(go, dict) or go.get("error"):
        return response
    go = go.get(org) or next(iter(go.values()), {})
    terms = [t for aspect in ("biological_process", "molecular_function", "cellular_component")
             for t in go.get(aspect) or []]
    experimental = [(t, [e for e in t.get("evidence") or [] if e not in NON_EXPERIMENTAL_CODES]) for t in terms]
    experimental = [(t, codes) for t, codes in experimental if codes]
    name = gene.get("gene_name") or gene.get("systematic_name") or found.group(1)
    go_tab = go.get("go_page") or f"{gene.get('link') or '/locus/' + name}?tab=go"
    if qualifier == "Dubious":
        evidence = ""  # GO evidence does not decide Dubious (comparative analysis does)
    elif not terms:
        evidence = f"**{name}'s experimental GO evidence:** it has no GO annotations yet; see its [GO tab]({go_tab})."
    elif experimental:
        process = [x for x in experimental if x[0] in (go.get("biological_process") or [])][:2]
        others = [x for x in experimental if x not in process][:1]
        shown = ", ".join(f"[{t['term']}]({t['link']}) ({', '.join(codes)})" for t, codes in process + others)
        evidence = (f"**{name}'s experimental GO evidence:** {len(experimental)} of its {len(terms)} GO terms have "
                    f"experimental evidence codes, such as {shown}; all are on its [GO tab]({go_tab}).")
    else:
        evidence = (f"**{name}'s experimental GO evidence:** none of its {len(terms)} GO terms has an experimental "
                    f"evidence code; see its [GO tab]({go_tab}).")
    block = f"**How CGD assigns {qualifier}:** {rule[0]} ([CGD help]({rule[1]}))"
    block += f"\n\n{evidence}" if evidence else ""
    # The whole answer is the server's: the model listed the description's papers with summaries of its own, as
    # if they were the evidence. CGD's Main GO line comes from the lookup; the description and its papers from
    # the gene record.
    species = org.split()
    label = f"*{' '.join(species[:2])}* {' '.join(species[2:])}".strip()
    shown = name if name == gene.get("systematic_name") or not gene.get("systematic_name") \
        else f"{name} ({gene['systematic_name']})"
    article = "an" if qualifier[:1] in "AEIOU" else "a"
    parts = [f"**{shown}** is {article} **{qualifier}** ORF in {label}.", block]
    if gene.get("description"):
        parts.append(f"CGD's description: {gene['description']}")
    if go.get("main_go_processes"):
        parts.append(go["main_go_processes"])
    refs = gene.get("description_references") or []
    if refs:
        parts.append("CGD's description cites: " + ", ".join(f"[{r['label']}]({r['link']})" for r in refs[:2]) + ".")
    reply = "\n\n".join(parts)
    sources = list(response.sources)
    if not any(src.link == rule[1].split("#")[0] for src in sources):
        sources.append(Source(label="CGD help: ORF classification", link=rule[1].split("#")[0]))
    return response.model_copy(update={"reply": reply, "sources": sources})


DESCRIPTION_CITES_LABEL_RE = re.compile(r"CGD[\u2019']s description cites:")
# The model's own location clause ("- is located on chromosome 4, positions 762 835-764 739 on the Watson strand")
MODEL_LOCATION_RE = re.compile(r"[ \t]*(?:[-\u2013\u2014,][ \t]*)?(?:and[ \t]+)?(?:is[ \t]+)?"
                               r"located on chromosome[^.\n]*?(?:strand|\d)(?=[.;])")
# ... or its own location bullet ("- Chromosome 4, positions 762 835 - 764 739 on the Watson strand.")
MODEL_LOCATION_LINE_RE = re.compile(r"^[ \t]*[-*\u2022][ \t]*(?:Location:[ \t]*)?chromosome[ \t]+\w+,?[ \t]+"
                                    r"(?:positions?[ \t]+)?\d[^\n]*\n?", re.IGNORECASE | re.MULTILINE)
SPACED_NUMBER_RE = re.compile(r"\b\d{1,3}(?:[ \u00a0\u202f\u2009]\d{3})+\b")


LOCATION_QUESTION_RE = re.compile(r"\bcoordinates?\b|\bstrand\b|\blocation\b|\bwhere is\b|\bchromosom|"
                                  r"\bpositions?\b|\blength\b|\bhow (?:long|big)\b", re.IGNORECASE)


def _with_location_opening(db: Session, text: str, question: str) -> str:
    """
    A question about a gene's location or length: the server's Location and Sequences lines answer it, so the
    model's opening (which restates the coordinates in a new wording each time) becomes the server's one-line
    opening.
    """
    found = GENE_NAME_RE.search(question) or OLD_NAME_RE.search(question)
    if not LOCATION_QUESTION_RE.search(question) or not found or "**Location of " not in text:
        return text
    try:
        data = chat_tools.get_gene(db, found.group(1))
    except Exception as exc:  # the model's opening stays
        logger.warning("chat: no gene for the location opening of %s: %s", found.group(1), exc)
        return text
    if not isinstance(data, dict) or data.get("error") or not data:
        return text
    org = next((o for o in data if o.startswith("Candida albicans")), next(iter(data)))
    gene = data[org]
    name, systematic = gene.get("gene_name"), gene.get("systematic_name")
    shown = f"**{name}** ({systematic})" if name and systematic and name != systematic else f"**{name or systematic}**"
    qualifier = (gene.get("qualifier") or "").split("|")[0].strip()
    species = org.split()
    label = f"*{' '.join(species[:2])}* {' '.join(species[2:])}".strip()
    if qualifier:
        article = "an" if qualifier[:1] in "AEIOU" else "a"
        opening = f"{shown} is {article} **{qualifier}** {gene.get('feature_type') or 'ORF'} in {label}."
    else:
        opening = f"{shown} in {label}:"
    return opening + "\n\n" + text[text.index("**Location of "):]


def _drop_model_location(text: str) -> str:
    """The model's coordinates in the opening when the server's Location line gives them ("HWP1 (C4_03570W_A) - a
    Verified ORF - is located on chromosome 4, positions ..." -> "HWP1 (C4_03570W_A) - a Verified ORF.")."""
    head, sep, rest = text.partition("**Location of ")
    head = MODEL_LOCATION_RE.sub("", head)
    head = re.sub(r"[ \t]*[-\u2013\u2014][ \t]*(?=[.;])", "", head)  # "a Verified ORF - ." left behind
    head = MODEL_LOCATION_LINE_RE.sub("", head)
    return re.sub(r"\n{3,}", "\n\n", head) + sep + rest


def _comma_numbers(text: str) -> str:
    """Numbers grouped with spaces ("1 146 044", "4 506 bp") written with commas."""
    return SPACED_NUMBER_RE.sub(lambda m: re.sub(r"[ \u00a0\u202f\u2009]", ",", m.group(0)), text)


def _opened_before(text: str, at: int) -> bool:
    """Whether a "(" opened on the same line before ``at`` (outside link targets) is still open."""
    line = text[text.rfind("\n", 0, at) + 1:at]
    line = re.sub(r"\]\([^)\s]*\)", "]", line)
    return line.count("(") > line.count(")")


def _drop_duplicate_lines(text: str) -> str:
    """
    A cites or Main GO line given twice (the model's and the server's, differing only in an apostrophe or "and"), and
    the model's unlinked Main GO wording inside a paragraph when the answer has no linked Main GO line of its own.
    """
    seen, out = set(), []
    for paragraph in text.split("\n\n"):
        key = re.sub(r"[\u2019']", "'", re.sub(r",? and ", ", ", paragraph.strip()))
        if re.match(r"\**(?:CGD's description cites|Main GO processes)", key) and key in seen:
            continue
        seen.add(key)
        out.append(paragraph)
    text = "\n\n".join(out)
    if "**Main GO processes:** [" not in text:
        text = re.sub(r"\s*\*\*Main GO processes:\*\*\s*(?!\[)[^\n]*?\.(?=\s|$)", "", text)
    return text


def _drop_trailing_stubs(text: str) -> str:
    """
    A stub left at a paragraph's end after a cleanup dropped the rest of its sentence ("... responses. Its"); a
    sentence ends only after a lower-case word, not an initial, so "(C. albicans)**" stays.
    """
    return re.sub(r"(?<=[a-z0-9)\"'\u201d][.!?])[ \t]+[A-Za-z]\S*(?:[ \t]+\S+){0,2}[ \t]*(?=\n\n|$)",
                  lambda m: m.group(0) if re.search(r"[.!?:)\]*]\s*$", m.group(0)) else "", text)


def _drop_main_go_bullets(text: str) -> str:
    """The model's bullet list right under the Main GO line repeating its terms ("- [hemolysis ...](/go/...)")."""
    lines = text.split("\n")
    for i, line in enumerate(lines):
        if not line.startswith("**Main GO processes:**"):
            continue
        shown = set(re.findall(r"\]\((/go/[^)\s]+)\)", line))
        j = i + 1
        # Each bullet names one of the line's terms ("- [hemolysis ...](/go/X)", "- hemolysis [GO:X](/go/X)" or
        # "- hemolysis (GO:X)")
        while j < len(lines) and re.match(r"\s*[-*\u2022]\s", lines[j]) \
                and {f"/go/{g}" for g in re.findall(r"GO:\d{7}", lines[j])} & shown:
            j += 1
        del lines[i + 1:j]
        break
    return "\n".join(lines)


DOMAIN_QUESTION_RE = re.compile(r"\bdomains?\b|\binterpro\b|\bpfam\b|\bmotifs?\b|\bprotein famil", re.IGNORECASE)


def _with_domain_block(db: Session, response: ChatResponse, question: str) -> ChatResponse:
    """
    A question about a gene's protein domains: its InterPro domains from CGD's protein data, linked, with the protein
    length and its Protein tab, after the answer's opening; the model's claims that CGD lists no domains go.
    """
    # (protein names too: "Als3")
    names = [n for n in LOOSE_GENE_RE.findall(question) if not STRAIN_NAME_RE.fullmatch(n)]
    if not DOMAIN_QUESTION_RE.search(question) or len(set(n.upper() for n in names)) != 1:
        return response
    try:
        data = chat_tools.protein_domains(db, names[0])
    except Exception as exc:  # the answer stands without the block
        logger.warning("chat: no protein domains for %s: %s", names[0], exc)
        return response
    if not isinstance(data, dict) or data.get("error"):
        return response
    domains = data["domains"]
    length = f"{data['protein_length']:,} aa; " if data.get("protein_length") else ""
    if domains:
        listed = "; ".join(f"[{d['accession']}]({d['link']}) {d['name']}" for d in domains)
        block = (f"**Protein domains of {data['gene']} (InterPro, {len(domains)}):** {listed}. Protein: {length}"
                 f"coordinates of each domain are on its [Protein tab]({data['protein_tab']}).")
    else:
        block = (f"**Protein domains of {data['gene']}:** no InterPro domains in CGD's protein data. Protein: "
                 f"{length}see its [Protein tab]({data['protein_tab']}).")
    kept = []
    for paragraph in response.reply.split("\n\n"):
        lines = [line for line in paragraph.split("\n")
                 if not (re.search(r"domain|interpro|pfam", line, re.IGNORECASE) and MISSING_CLAIM_RE.search(line))]
        if any(line.strip() for line in lines):
            kept.append("\n".join(lines))
    reply = "\n\n".join(kept[:1] + [block] + kept[1:])
    sources = list(response.sources) + [Source(label=f"{data['gene']} protein domains", link=data["protein_tab"])]
    return response.model_copy(update={"reply": reply, "sources": sources})


EVIDENCE_SPLIT_RE = re.compile(r"experiment\w*[^?]*\b(?:computation\w*|inferred|predicted|electronic|IEA)|"
                               r"(?:computation\w*|inferred|predicted|electronic|IEA)[^?]*\bexperiment\w*",
                               re.IGNORECASE)


def _with_go_evidence_split(db: Session, response: ChatResponse, question: str) -> ChatResponse:
    """
    "Which GO terms are experimentally supported vs computationally inferred?": the split by CGD's rule (codes other
    than IEA, ISS, RCA, ISA, ISM, ISO, NAS, ND are experimental) as the answer's opening, with the terms supported by
    computational codes only; the model's sentences about what the codes mean go.
    """
    names = [n for n in GENE_NAME_RE.findall(question) if not STRAIN_NAME_RE.fullmatch(n)]
    if not EVIDENCE_SPLIT_RE.search(question) or len(set(names)) != 1:
        return response
    try:
        go = chat_tools.get_go_annotations(db, names[0])
    except Exception as exc:  # the answer stands
        logger.warning("chat: no GO evidence split for %s: %s", names[0], exc)
        return response
    if not isinstance(go, dict) or go.get("error"):
        return response
    org = next((o for o in go if o.startswith("Candida albicans")), next(iter(go), None))
    data = go.get(org) or {}
    terms = [t for aspect in ("biological_process", "molecular_function", "cellular_component")
             for t in data.get(aspect) or []]
    if not terms:
        return response
    experimental = [t for t in terms if set(t.get("evidence") or []) - NON_EXPERIMENTAL_CODES]
    computed = [t for t in terms if t not in experimental]
    gene = names[0].upper()
    line = (f"**Experimental vs. computational evidence for {gene}:** {len(experimental)} of its {len(terms)} GO terms "
            f"have experimental evidence (codes such as IDA, IMP, IGI, IPI, IEP); {len(computed)} "
            f"{'is' if len(computed) == 1 else 'are'} supported only by computational or author-statement codes "
            f"(IEA, ISS, ISO, ISA, ISM, RCA, NAS)" + (": " + ", ".join(
                f"[{t['term']}]({t['link']}) ({', '.join(t.get('evidence') or [])})" for t in computed[:10])
                + (f", and {len(computed) - 10} more" if len(computed) > 10 else "") if computed else "") + ".")
    paragraphs = [p for p in response.reply.split("\n\n")
                  if not (re.search(r"\b(?:IEA|ISS|code)", p) and len(p) < 300
                          and not p.lstrip().startswith(("**", "-")))
                  and not re.fullmatch(r"\s*Gene page:\s*\[[^\]]+\]\([^)]+\)\.?\s*", p)]
    reply = "\n\n".join([line] + paragraphs)
    return response.model_copy(update={"reply": reply})


MECHANISM_QUESTION_RE = re.compile(r"\bmechanism|\bhow (?:do|does)\b|\brole of\b|\bwhat (?:do|does) .{1,40} do\b",
                                   re.IGNORECASE)


def _with_named_gene_block(db: Session, response: ChatResponse, question: str) -> ChatResponse:
    """
    A gene-list answer to a question that also asks about named genes ("... and what is the mechanism for ERG11,
    CDR1/CDR2, and MDR1?"): each named gene's CGD description after the list (the list answer had dropped them).
    """
    if not response.tables or not MECHANISM_QUESTION_RE.search(question):
        return response
    names = [n.upper() for n in dict.fromkeys(re.findall(r"\b([A-Z][A-Z0-9]{1,5}\d[A-Z]?)\b", question))
             if not STRAIN_NAME_RE.fullmatch(n)]
    if not names or len(names) > 8:
        return response
    lines = []
    for name in names:
        try:
            data = chat_tools.get_gene(db, name, "albicans")
        except Exception as exc:  # the gene is left out
            logger.warning("chat: no named-gene line for %s: %s", name, exc)
            continue
        entry = next((v for k, v in data.items() if k.startswith("Candida albicans") and isinstance(v, dict)), None) \
            if isinstance(data, dict) and not data.get("error") else None
        if entry and entry.get("description"):
            systematic = entry.get("systematic_name") or name
            label = entry.get("gene_name") or name
            lines.append(f"- [{label}](/locus/{systematic}) ({systematic}) - {entry['description']}")
    if not lines:
        return response
    block = "**The genes you named, in CGD's descriptions:**\n" + "\n".join(lines)
    return response.model_copy(update={"reply": f"{response.reply}\n\n{block}"})


TARGETS_QUESTION_RE = re.compile(r"\bwhat (?:genes )?does .{1,20} regulate|\btargets?\b|\bgenes (?:it|that it) "
                                 r"regulates|\bregulated by\b", re.IGNORECASE)


REGULATORS_QUESTION_RE = re.compile(r"\bwhat regulates\b|\bregulators?\b|\bregulated by\b|\bupstream\b",
                                    re.IGNORECASE)


def _with_regulation_both_ways(db: Session, response: ChatResponse, question: str) -> ChatResponse:
    """
    "What genes does BCR1 regulate, and what regulates BCR1?": the whole answer from CGD's regulation data (the
    model laid it out differently each time and once put the regulator examples under a targets heading): the
    gene's description, its regulators with examples, its targets with examples, and the description's papers.
    """
    if not (TARGETS_QUESTION_RE.search(question) and REGULATORS_QUESTION_RE.search(question)):
        return response
    regulators = next((t for t in response.tables if t.title.startswith("Transcription factors that regulate ")), None)
    targets = next((t for t in response.tables if t.title.startswith("Genes regulated by ")), None)
    names = [n.upper() for n in GENE_NAME_RE.findall(question) if not STRAIN_NAME_RE.fullmatch(n)]
    if (not regulators or not targets) and len(set(names)) == 1:
        # The model answered without the regulation lookup (a description search instead): run it
        try:
            _, found = chat_tools.run_tool_with_tables(db, "get_regulation", {"gene": names[0]})
        except Exception as exc:  # the model's answer stands
            logger.warning("chat: no regulation lookup for %s: %s", names[0], exc)
            return response
        for t in found:
            t.pop("source_title", None)
        tables = [GeneTable(**t) for t in found if t]
        regulators = next((t for t in tables if t.title.startswith("Transcription factors that regulate ")), None)
        targets = next((t for t in tables if t.title.startswith("Genes regulated by ")), None)
        if not regulators or not targets:
            return response
        response = response.model_copy(update={"tables": [regulators, targets]})
    if not regulators or not targets:
        return response
    gene = targets.title[len("Genes regulated by "):]
    try:
        data = chat_tools.get_gene(db, gene)
    except Exception as exc:  # the model's answer stands
        logger.warning("chat: no gene for the regulation answer of %s: %s", gene, exc)
        return response
    entry = next((v for k, v in data.items() if k.startswith("Candida albicans") and isinstance(v, dict)),
                 next((v for v in data.values() if isinstance(v, dict)), None)) \
        if isinstance(data, dict) and not data.get("error") else None
    if not entry:
        return response
    systematic = entry.get("systematic_name") or gene
    parts = [f"**[{gene}](/locus/{systematic})** ({systematic})"
             + (f" - CGD's description: {entry['description']}" if entry.get("description") else "")]
    opening = next((p for p in response.reply.split("\n\n") if p.startswith("In *") and "transcription factors that "
                    "regulate" in p), None)
    examples = "\n".join(chat_tools._regulator_bullet(r) for r in regulators.rows[:chat_tools.REGULATION_EXAMPLES])
    count = (opening.split(" Examples")[0] if opening
             else f"CGD documents {regulators.total:,} transcription factors that regulate {gene}.")
    parts.append(f"**Regulators of {gene}:** {count} {chat_tools.REGULATION_EXAMPLES_INTRO}\n{examples}")
    target_bullets = []
    for row in targets.rows[:chat_tools.REGULATION_EXAMPLES]:
        name = row.get("gene") or row.get("systematic_name")
        link = f"[{name}]({row['link']})" if row.get("link") else name
        sys_name = f" ({row['systematic_name']})" if row.get("systematic_name") and row["systematic_name"] != name \
            else ""
        facts = [row.get("role") or "direction not recorded"] + ([f"evidence: {row['evidence']}"]
                                                                 if row.get("evidence") else [])
        target_bullets.append(f"- {link}{sys_name} - {'; '.join(facts)}")
    parts.append(f"**Targets of {gene}:** CGD documents {targets.total:,} genes regulated by {gene}. The first "
                 f"{len(target_bullets)}, in alphabetical order:\n" + "\n".join(target_bullets)
                 + ("\n\nAll of them can be opened in the [Gene List Workbench]"
                    f"({targets.workbench})." if targets.workbench else ""))
    parts.append(f"Both lists are in the tables below; {gene}'s [Regulation tab](/locus/{systematic}?tab=regulation) "
                 "gives each experiment's condition.")
    refs = entry.get("description_references") or []
    if refs:
        parts.append("CGD's description cites: " + ", ".join(f"[{r['label']}]({r['link']})" for r in refs[:2]) + ".")
    return response.model_copy(update={"reply": "\n\n".join(parts)})


def _with_regulation_targets_line(response: ChatResponse, question: str) -> ChatResponse:
    """A regulation answer to a question that also asks what the factor regulates: a line pointing to the targets
    table (the answer was about its regulators only)."""
    table = next((t for t in response.tables if t.title.startswith("Genes regulated by ")), None)
    if not table or not TARGETS_QUESTION_RE.search(question) or "Genes regulated by" in response.reply \
            or "**Targets of " in response.reply:
        return response
    gene = table.title[len("Genes regulated by "):]
    line = (f"**Targets:** CGD documents {table.total:,} genes regulated by {gene}; they are in the \"Genes regulated "
            f"by {gene}\" table below" + (" and can be opened in the [Gene List Workbench]"
                                          f"({table.workbench})" if table.workbench else "") + ".")
    paragraphs = response.reply.split("\n\n")
    # After the regulator examples (a list whose heading may end the opening paragraph), not between them
    at = next((i + 1 for i, p in enumerate(paragraphs) if p.lstrip().startswith(("- ", "* "))), 1)
    reply = "\n\n".join(paragraphs[:at] + [line] + paragraphs[at:])
    return response.model_copy(update={"reply": reply})


SAME_GENE_RE = re.compile(r"\b(?:same gene|same locus|the same|identical|synonyms?|aliases? of each other)\b",
                          re.IGNORECASE)


def _with_same_gene_answer(db: Session, response: ChatResponse, question: str) -> ChatResponse:
    """
    "Are CZF1 and ZCF1 the same gene?": a direct yes or no first, from the two names' systematic names (the model
    sometimes only described both genes).
    """
    names = list(dict.fromkeys(n.upper() for n in GENE_NAME_RE.findall(question) if not STRAIN_NAME_RE.fullmatch(n)))
    if not SAME_GENE_RE.search(question) or len(names) != 2:
        return response
    found = {}
    for name in names:
        try:
            data = chat_tools.get_gene(db, name)
        except Exception as exc:  # the answer stands
            logger.warning("chat: no gene for the same-gene answer of %s: %s", name, exc)
            return response
        entry = next((v for k, v in data.items() if k.startswith("Candida albicans") and isinstance(v, dict)),
                     next((v for v in data.values() if isinstance(v, dict)), None)) \
            if isinstance(data, dict) and not data.get("error") and data.get("found") is not False else None
        if not entry or not entry.get("systematic_name"):
            return response
        found[name] = entry
    (a, ea), (b, eb) = found.items()
    sa, sb = ea["systematic_name"], eb["systematic_name"]
    if sa == sb:
        line = (f"**Yes.** {a} and {b} name the same gene, {ea.get('gene_name') or sa} ({sa}); "
                f"{b if (ea.get('gene_name') or '').upper() == a else a} is an alias.")
    else:
        line = f"**No.** {a} ({sa}) and {b} ({sb}) are two different genes."
    paragraphs = response.reply.split("\n\n")
    if paragraphs and len(paragraphs[0]) < 300 and (
            re.match(r"\W*(?:yes|no)\b", paragraphs[0], re.IGNORECASE)
            or re.search(r"\b(?:are|is) (?:two )?(?:different|distinct|separate|the same)\b", paragraphs[0])):
        paragraphs = paragraphs[1:]  # the model's own verdict sentence repeats the server's
    return response.model_copy(update={"reply": "\n\n".join([line] + paragraphs)})


STRUCTURE_QUESTION_RE = re.compile(r"\bintrons?\b|\bexons?\b|\bgene structure\b|\bsplic", re.IGNORECASE)


def _with_gene_structure(db: Session, response: ChatResponse, question: str) -> ChatResponse:
    """
    "Does ACT1 contain an intron, and where are its exon boundaries?": the gene's exons and introns from CGD's
    subfeatures (the model said the boundaries were not in the database); claims that they are missing go.
    """
    names = [n for n in GENE_NAME_RE.findall(question) if not STRAIN_NAME_RE.fullmatch(n)]
    if not STRUCTURE_QUESTION_RE.search(question) or len(set(names)) != 1:
        return response
    try:
        details = chat_tools._as_dict(chat_tools.locus_service.get_locus_sequence_details(db, names[0]))["results"]
    except Exception as exc:  # the answer stands
        logger.warning("chat: no gene structure for %s: %s", names[0], exc)
        return response
    org = next((o for o in details if o.startswith("Candida albicans")), next(iter(details), None))
    d = details.get(org) or {}
    parts = [x for x in d.get("subfeatures") or [] if x.get("feature_type") in ("Cds", "Intron", "Noncoding_exon")]
    if not parts:
        return response
    gene = names[0].upper()
    chrom = chat_tools._chromosome_name((d.get("jbrowse_info") or {}).get("chromosome") or "")
    introns = [x for x in parts if x["feature_type"] == "Intron"]
    exon_no = intron_no = 0
    lines = []
    for x in sorted(parts, key=lambda x: x["relative_start"]):
        length = x["relative_stop"] - x["relative_start"] + 1
        if x["feature_type"] == "Intron":
            intron_no += 1
            kind = f"Intron {intron_no}"
        else:
            exon_no += 1
            kind = f"Exon {exon_no}" + (" (coding)" if x["feature_type"] == "Cds" else "")
        lines.append(f"- **{kind}:** {chrom} {min(x['start_coord'], x['stop_coord']):,}-"
                     f"{max(x['start_coord'], x['stop_coord']):,} (positions {x['relative_start']:,}-"
                     f"{x['relative_stop']:,} of the gene; {length:,} bp)")
    verdict = (f"{gene} has {len(introns)} intron{'s' if len(introns) != 1 else ''}." if introns
               else f"{gene} has no intron.")
    block = (f"**Gene structure of {gene} ({d.get('feature_name')}):** {verdict}\n" + "\n".join(lines)
             + f"\n\nThe [Sequence tab](/locus/{d.get('feature_name')}?tab=sequence) shows them on the sequence.")
    paragraphs = [p for p in _drop_missing_claims(response.reply).split("\n\n") if p.strip()]
    reply = "\n\n".join(paragraphs[:1] + [block] + paragraphs[1:])
    return response.model_copy(update={"reply": reply})


def _with_gene_source_labels(response: ChatResponse) -> ChatResponse:
    """Source labels named after the old name the user typed ("ORF19.6844 GO annotations") use the gene's name."""
    gene = next((s.label[:-len(" gene summary")] for s in response.sources if s.label.endswith(" gene summary")), None)
    if not gene:
        return response
    sources = [s.model_copy(update={"label": re.sub(r"^ORF19\.\d+(?:\.\d+)?(?= )", gene, s.label,
                                                    flags=re.IGNORECASE)}) for s in response.sources]
    return response.model_copy(update={"sources": sources})


CURATED_QUESTION_RE = re.compile(r"\bcurated\b", re.IGNORECASE)
PAPER_LINE_RE = re.compile(r"^[ \t]*[-*\u2022][ \t].*\]\(/reference/([^)\s]+)\)")


def _with_paper_status(db: Session, response: ChatResponse, question: str) -> ChatResponse:
    """
    Paper links get "(preprint)" (bioRxiv and the like: curators do not use preprints) and "(not yet curated)" (its
    only literature topic is High Priority, CGD's triage tag). For a question about curated papers, list items for
    such papers go below the curated ones.
    """
    ids = set(re.findall(r"\]\(/reference/([^)\s]+)\)", response.reply))
    if not ids:
        return response
    try:
        status = chat_tools.reference_status(db, list(ids))
    except Exception as exc:  # the links stay as they are
        logger.warning("chat: no paper status: %s", exc)
        return response
    if not status:
        return response

    def tag(m: re.Match) -> str:
        found = status.get(m.group(2))
        if not found:
            return m.group(0)
        words = [w for w, key in (("preprint", "preprint"), ("not yet curated", "triage")) if key in found]
        return f"{m.group(0)} ({', '.join(words)})"

    reply = re.sub(r"\[([^\]\n]+)\]\(/reference/([^)\s]+)\)(?! \((?:preprint|not yet curated))", tag,
                   response.reply)
    # Inside the model's own brackets the tag joins them: "(Do et al. 2026 (not yet curated))" -> "(...; not yet ...)"
    reply = re.sub(r"(\(\[[^\]\n]+\]\(/reference/[^)\s]+\)) \(((?:preprint, )?(?:preprint|not yet curated))\)\)",
                   r"\1; \2)", reply)
    # On such a paper's line, "High Priority" is CGD's curation status, not a literature topic
    reply = "\n".join(re.sub(r"\bHigh Priority\b", "none yet (awaiting curation)", line)
                      if "not yet curated)" in line else line for line in reply.split("\n"))
    if CURATED_QUESTION_RE.search(question):
        lines = reply.split("\n")
        flagged = [i for i, line in enumerate(lines) if (m := PAPER_LINE_RE.match(line)) and m.group(1) in status]
        if flagged:
            blocks, i = [], 0  # list items with their continuation lines, so a moved item keeps its text
            while i < len(lines):
                j = i + 1
                if PAPER_LINE_RE.match(lines[i]):
                    while j < len(lines) and lines[j].strip() and not re.match(r"^[ \t]*[-*\u2022][ \t]", lines[j]) \
                            and not lines[j].startswith("**"):
                        j += 1
                blocks.append((i, lines[i:j]))
                i = j
            items = [b for b in blocks if PAPER_LINE_RE.match(b[1][0])]
            if items:
                first, last = items[0][0], items[-1][0]
                within = [b for b in blocks if first <= b[0] <= last]
                curated = [b for b in within if not (PAPER_LINE_RE.match(b[1][0]) and
                                                     PAPER_LINE_RE.match(b[1][0]).group(1) in status)]
                rest = [b for b in within if b not in curated]
                before = [line for b in blocks if b[0] < first for line in b[1]]
                after = [line for b in blocks if b[0] > last for line in b[1]]
                lines = before + [line for b in curated + rest for line in b[1]] + after
        reply = "\n".join(lines)
    return response.model_copy(update={"reply": reply})


BLAST_GENOMES_RE = re.compile(r"\b(?:strains?|genomes?|organisms?|species|datasets?|databases?)\b[^.?]*\b(?:"
                              r"available|offered|included|supported|can|which|what)\b|\b(?:which|what)\b[^.?]*\b"
                              r"(?:strains?|genomes?|organisms?|species|datasets?|databases?)\b", re.IGNORECASE)


def _blast_genome_names() -> Optional[tuple[list[str], list[str]]]:
    """The BLAST tool's target genomes: (current, earlier assemblies), full names."""
    try:
        from cgd.api.services import blast_service
        organisms = blast_service.get_blast_organisms()
    except Exception as exc:  # no list
        logger.warning("chat: no BLAST genome list: %s", exc)
        return None
    current, older = [], []
    for o in organisms:
        if o.full_name not in current and o.full_name not in older:
            (older if re.search(r"Assembly (?:19|21)\)", o.full_name) else current).append(o.full_name)
    return (current, older) if current else None


SEQUENCE_REQUEST_RE = re.compile(r"\b(?:give|show|print|send|paste|what is|get|need)\b[^?.]*\b(protein|amino acid|"
                                 r"coding|genomic|dna|nucleotide)\s+sequence", re.IGNORECASE)
DOWNLOAD_WORD_RE = re.compile(r"\bdownload", re.IGNORECASE)


def _with_sequence_block(db: Session, response: ChatResponse, question: str) -> ChatResponse:
    """
    "Give me the protein sequence for SAP2": the sequence itself as FASTA after the answer's opening (the model's
    copy was stripped, leaving empty code marks), and, when the question asks where to download sequences, the
    species' download directory.
    """
    asked = SEQUENCE_REQUEST_RE.search(question)
    names = [n for n in GENE_NAME_RE.findall(question) if not STRAIN_NAME_RE.fullmatch(n)]
    if not asked or len(set(names)) != 1:
        return response
    kind = "protein" if asked.group(1).lower() in ("protein", "amino acid") else "genomic"
    found = chat_tools.gene_sequence(db, names[0], kind)
    if not found:
        return response
    residues = found["residues"]
    gene = names[0].upper()
    unit = "aa" if kind == "protein" else "bp"
    header = f">{gene} {found['systematic_name']} {kind} ({len(residues):,} {unit})"
    fasta = "\n".join([header] + [residues[i:i + 60] for i in range(0, len(residues), 60)])
    block = f"**{kind.capitalize()} sequence of {gene}:**\n```\n{fasta}\n```"
    text = re.sub(r"^[ \t]*`{1,3}[ \t]*$\n?", "", response.reply, flags=re.MULTILINE)  # empty code marks
    text = re.sub(r"^[ \t]*>[^\n]*$\n?", "", text, flags=re.MULTILINE)  # the model's FASTA header left behind
    text = re.sub(r"^\**[^\n]{0,60}sequences?\**[^\n]{0,40}(?:available|found) at:\s*$\n?", "", text,
                  flags=re.MULTILINE | re.IGNORECASE)  # a heading with nothing under it
    paragraphs = [p for p in re.sub(r"\n{3,}", "\n\n", text).split("\n\n") if p.strip()]
    extra = []
    if DOWNLOAD_WORD_RE.search(question):
        species = next((b for b in BULK_DOWNLOADS if found["organism"] and b[1].split("_")[1] in
                        found["organism"].lower()), BULK_DOWNLOADS[0])
        folder = f"/download/sequence/{species[2]}/"
        extra.append(f"**Sequences of all genes:** ready-made FASTA files (genomic, coding, protein) are in CGD's "
                     f"sequence download directory, [{species[2]}]({folder}); for a list of genes, use "
                     "[Batch Download](/batch-download).")
    at = next((i for i, p in enumerate(paragraphs) if p.startswith("**Main GO")), len(paragraphs))
    reply = "\n\n".join(paragraphs[:1] + [block] + paragraphs[1:at] + extra + paragraphs[at:])
    return response.model_copy(update={"reply": reply})


def _with_blast_genomes(response: ChatResponse, question: str) -> ChatResponse:
    """A BLAST question asking which strains or genomes there are: the BLAST tool's own list of target genomes."""
    if not re.search(r"\bblast\b", question, re.IGNORECASE) or not BLAST_GENOMES_RE.search(question):
        return response
    try:
        from cgd.api.services import blast_service
        organisms = blast_service.get_blast_organisms()
    except Exception as exc:  # the answer stands without the list
        logger.warning("chat: no BLAST genome list: %s", exc)
        return response
    current, older = [], []
    for o in organisms:
        name = o.full_name
        if name in current or name in older:
            continue
        (older if re.search(r"Assembly (?:19|21)\)", name) else current).append(name)
    if not current:
        return response
    block = ("**Genomes the [BLAST](/blast) tool searches** (choose one or more in its target list): "
             + "; ".join(current) + "." + (f" Earlier assemblies: {'; '.join(older)}." if older else ""))
    paragraphs = response.reply.split("\n\n")
    at = next((i for i, p in enumerate(paragraphs) if p.startswith("The [help page]")), len(paragraphs))
    reply = "\n\n".join(paragraphs[:at] + [block] + paragraphs[at:])
    return response.model_copy(update={"reply": reply})


LINK_RE = re.compile(r"\[([^\]\n]+)\]\((/[^)\s]*)\)")
LABEL_SPECIES_RE = re.compile(r"\b(?:Candida|C\.)\s+(albicans|auris|glabrata|parapsilosis|tropicalis|dubliniensis)\b|"
                              r"\b(Nakaseomyces) glabrat", re.IGNORECASE)


def _with_paper_species(text: str, question: str, response: ChatResponse) -> str:
    """
    Link labels without markdown emphasis (the page shows "*Candida auris*" literally there), and in a gene answer a
    paper whose title names another Candida species than the one asked about gets that species ("(C. auris paper)"),
    so its findings are not read as the asked gene's.
    """
    asked = SPECIES_WORD_RE.search(question)
    target = asked.group(1).lower() if asked else "albicans"
    gene_answer = any(t.name in ("get_gene", "get_references", "get_phenotypes") for t in response.tools_used)

    def relabel(m: re.Match) -> str:
        label = m.group(1).replace("*", "")
        link = f"[{label}]({m.group(2)})"
        if not gene_answer or not m.group(2).startswith("/reference/"):
            return link
        named = {(x or y).lower() for x, y in LABEL_SPECIES_RE.findall(label)}
        named = {"glabrata" if n == "nakaseomyces" else n for n in named}
        other = sorted(named - {target})
        return f"{link} (*C. {other[0]}* paper)" if other and target not in named else link

    return LINK_RE.sub(relabel, text)


SYSTEMATIC_LINE_RE = re.compile(r"^\*\*Systematic name:\*\*[ \t]*(\w+(?:\.\d+)?)\.?[ \t]*$", re.MULTILINE)


def _drop_repeated_systematic_line(text: str) -> str:
    """A "Systematic name: C5_00660C_A" line under an opening that already shows the name ("ERG11 (C5_00660C_A)")."""
    opening = text.split("\n\n", 1)[0]
    out = SYSTEMATIC_LINE_RE.sub(lambda m: "" if m.group(1) in opening else m.group(0), text)
    return re.sub(r"\n{3,}", "\n\n", out).strip() if out != text else text


def _shorten_reply(text: str) -> str:
    """An earlier answer as sent back with a follow-up: cut at a line or word break."""
    if len(text) <= MAX_HISTORY_REPLY_CHARS:
        return text
    cut = text[:MAX_HISTORY_REPLY_CHARS]
    return cut[:max(cut.rfind("\n"), cut.rfind(" "), MAX_HISTORY_REPLY_CHARS // 2)].rstrip() + " …"


# A cites sentence after other text on the same line, and an ellipsis closing a quote
INLINE_CITES_RE = re.compile(r"(?<=[.!?])[ \t]+(\**CGD['\u2019]s description[^\n]*?\bcites\b)", re.IGNORECASE)
QUOTE_ELLIPSIS_RE = re.compile(r"[;,]?[ \t]*(?:\u2026|\.\.\.)[ \t]*(?=[\u201d\"])")
# The model's own pointers to what the server's lines link: the Sequence tab, the genome browser, the gene page alone
FACT_POINTER_RE = re.compile(r"\?tab=sequence\b|/jbrowse2?/|^\s*The gene page is \[[^\]]+\]\(/locus/[^)]+\)\.?\s*$",
                             re.IGNORECASE)
FACT_HEADING_RE = re.compile(r"^\s*(?:#{1,6}\s*|\*\*)(?:Sequences?|Location|Genomic location)(?:\*\*)?:?\s*$",
                             re.IGNORECASE)


def _drop_restated_facts(text: str, block: str) -> str:
    """
    The model's own version of the Location and Sequences lines: lines with FASTA links, sentences about FASTA
    files, and sentences giving two of their numbers (coordinates, lengths), so the server's lines say it once.
    """
    numbers = {n.replace(",", "") for n in re.findall(r"\b\d[\d,]{2,}\b", block)}
    kept = []
    for line in text.split("\n"):
        if "/api/sequence/fasta/" in line or FACT_POINTER_RE.search(line) or FACT_HEADING_RE.match(line):
            continue
        sentences = re.split(r"(?<=[.!?])\s+", line)
        sentences = [x for x in sentences if not re.search(r"\bFASTA\b", x, re.IGNORECASE)
                     and len(numbers & {n.replace(",", "") for n in re.findall(r"\b\d[\d,]{2,}\b", x)}) < 2]
        if line.strip() and not "".join(sentences).strip():
            continue
        kept.append(" ".join(sentences))
    return re.sub(r"\n{3,}", "\n\n", "\n".join(kept)).strip()


def _drop_main_go_restatement(text: str) -> str:
    """A gene answer without the model's unlinked bullet list of the terms the Main GO line already links."""
    line = MAIN_GO_LINE_RE.search(text)
    if not line:
        return text

    def key(term: str) -> str:
        return re.sub(r"[^a-z0-9]+", "", term.lower().replace("\u2192", "->").replace("\u03b2", "beta"))

    terms = {key(t) for t in re.findall(r"\[([^\]]+)\]\(/go/", line.group(0))}
    kept = [x for x in text.split("\n")
            if not (LIST_ITEM_RE.match(x) and key(LIST_ITEM_RE.sub("", x, count=1)) in terms)]
    # A sentence of the model's naming two or more of the terms ("Its protein participates in the cellular response
    # to xenobiotic stimulus, ... and the ... glucan biosynthetic process") restates the line
    out = []
    for x in kept:
        if MAIN_GO_LINE_RE.match(x) or LIST_ITEM_RE.match(x):
            out.append(x)
            continue
        sentences = _split_sentences(x)
        sentences = [y for y in sentences if sum(t in key(y) for t in terms) < 2]
        if x.strip() and not "".join(sentences).strip():
            continue
        out.append(" ".join(sentences))
    return re.sub(r"\n{3,}", "\n\n", "\n".join(out)).strip()


def _drop_conclusions(text: str) -> str:
    """
    A gene answer without the model's own conclusions ("Thus, ...", "Overall, ...", "These mutations are the ones
    CGD lists"): they went beyond what CGD says ("constitutive" efflux, a list CGD does not keep).
    """
    # After the last description-cites line the model added notes led by a mislabelled link ("[ALS3](/locus/
    # C1_02420C_A) (gene page) and the supporting references ..."): those go. Its answer may also continue there
    # (a list of ERG11 mutations after a cites sentence in the opening paragraph): that stays, and a single cites
    # line moves to the end, where the server's own lines (location, sequences, papers) follow it
    cites = list(CITES_LINE_RE.finditer(text))  # a two-gene answer has one per gene
    if cites:
        last = cites[-1]
        after = [x for x in text[last.end():].split("\n") if not LINK_LED_LINE_RE.match(x)]
        rest = "\n".join(after).strip()
        text = text[:last.end()] if not rest else (
            f"{text[:last.start()].rstrip()}\n\n{rest}\n\n{last.group(0).strip()}" if len(cites) == 1
            else f"{text[:last.end()]}\n\n{rest}")
    lines = []
    for line in text.split("\n"):
        if PAPERLESS_REFERENCES_RE.match(line) and not re.search(r"/reference/|\bPMID\b", line):
            continue  # "**References:** FKS1 | GO:0071466": gene and GO links the answer already shows
        line = CONCLUSION_CLAUSE_RE.sub(".", line)
        sentences = _split_sentences(line)
        # A sentence inferring something from what it quotes ("The protein is therefore a key target ...")
        kept = [x for x in sentences if not CONCLUSION_RE.search(x)
                and (LIST_ITEM_RE.match(x) or not INFERENCE_WORD_RE.search(x))]
        if line.strip() and not "".join(kept).strip():
            continue
        lines.append(" ".join(kept))
    return re.sub(r"\n{3,}", "\n\n", "\n".join(lines)).strip()


# A sentence that is prose leading into paper links only ("Its description in CGD cites: [A](...) and [B](...).")
CITING_SENTENCE_RE = re.compile(r"(?:(?<=^)|(?<=[.!?] ))(?P<prose>[^\[\]\n.!?]*?)"
                                r"(?:\[[^\]\n]+\]\(/reference/[^)\s]+\)[ ,;]*(?:and )?)+\)?\.?", re.MULTILINE)
# How a sentence leads into its paper links ("... in epithelial cells (CGD's description cites ")
CITING_LEAD_RE = re.compile(r"[\s(\u2014-]*(?:\(?\s*(?:CGD['\u2019]s description(?: of [\w-]+)? cites|see|cited in|"
                            r"as described in|described in|according to|from)\s*:?\s*)?\(?\s*$", re.IGNORECASE)


def _drop_repeated_cites(text: str) -> str:
    """
    A model sentence whose paper links all appear on the "CGD's description cites" line ("Its description in CGD
    cites: [Shirtliff et al. 2009](...) and [Alarco et al. 1999](...).") repeats that line: it goes.
    """
    cites = CITES_LINE_RE.search(text)
    if not cites:
        return text
    cited = set(re.findall(r"\]\((/reference/[^)\s]+)\)", cites.group(0)))
    if not cited:
        return text

    def drop(m):
        links = set(re.findall(r"\]\((/reference/[^)\s]+)\)", m.group(0)))
        repeats = links and links <= cited and not CITES_LINE_RE.match(m.group(0))
        if not repeats:
            return m.group(0)
        # Prose that says something ("The toxin forms pores in epithelial cells (see [..])") stays without its links
        prose = CITING_LEAD_RE.sub("", m.group("prose"))
        if re.search(r"\bcit(?:es|ed|ing)\b|\bsee\b|\breferences?\b|\bpapers?\b", prose, re.IGNORECASE):
            return ""  # a lead-in to the links ("Its description in CGD cites")
        return f"{prose.rstrip(' ,;:')}." if re.search(r"\w{3,}", prose) else ""

    head, tail = text[:cites.start()], text[cites.start():]
    head = re.sub(r"[ \t]+\n", "\n", CITING_SENTENCE_RE.sub(drop, head))
    return re.sub(r"\n{3,}", "\n\n", (head.rstrip() + "\n\n" + tail) if head.strip() else tail).strip()


def _tidy_gene_prose(text: str) -> str:
    """
    A gene answer in its usual order: a "CGD's description cites" sentence written at the end of a paragraph gets its
    own line (so the Location, Sequences and Main GO lines go before it), and a quoted description loses a trailing
    ellipsis the model adds ("... host transglutaminase substrate; ...").
    """
    text = INLINE_CITES_RE.sub(lambda m: f"\n\n{m.group(1)}", text)
    return QUOTE_ELLIPSIS_RE.sub("", text)


def _model_text_before_main_go(text: str) -> str:
    """
    The model's paragraphs written after the Main GO line (its answer to the question: "Amino-acid substitutions ...
    are:") go before it, so the server's blocks inserted before Main GO do not push the answer to the bottom. The
    cites line stays last.
    """
    paragraphs = text.split("\n\n")
    at = next((i for i, p in enumerate(paragraphs) if MAIN_GO_LINE_RE.match(p)), None)
    if at is None:
        return text
    after = paragraphs[at + 1:]
    moved = [p for p in after if not CITES_START_RE.match(p) and not p.startswith("**")]
    if not moved:
        return text
    kept = [p for p in after if p not in moved]
    return "\n\n".join(paragraphs[:at] + moved + [paragraphs[at]] + kept)


def _with_gene_facts(text: str, lines: Optional[set]) -> str:
    """
    The gene lookup's Location and Sequences lines, for questions that ask where a gene is or for its sequences
    (the model said CGD had no coordinates or sequences when the lookup lacked them): after the description,
    before the Main GO and cites lines. One gene's lines only (two of each would be several genes).
    """
    if not lines:
        return text
    ordered = sorted(lines, key=lambda line: not line.startswith("**Location"))
    kinds = [line.split(" ")[0] for line in ordered]
    if len(set(kinds)) != len(kinds):
        return text
    block = "\n\n".join(ordered)
    text = _drop_restated_facts(text, block)
    anchor = re.search(r"^\**Main GO processes|^[ \t]*\**CGD['\u2019]s description[^\n]*cites", text,
                       re.MULTILINE | re.IGNORECASE)
    if anchor:
        before = text[:anchor.start()].rstrip()
        return f"{before}\n\n{block}\n\n{text[anchor.start():]}" if before else f"{block}\n\n{text[anchor.start():]}"
    return f"{text}\n\n{block}" if text else block


# Per-gene lookups, and genes named in more than one way (alias, systematic name) count once
PER_GENE_TOOLS = {"get_gene", "get_go_annotations", "get_phenotypes", "get_references", "get_interactions",
                  "get_orthologs", "get_regulation"}


def _distinct_genes(names: set[str]) -> set[str]:
    """Gene names asked about, without the empty name."""
    return {n for n in names if n}


# A question asking for genes in two sets at once ("upregulated in X that are also upregulated in Y")
BOTH_SETS_RE = re.compile(r"\b(?:also|both|as well as|in common|overlap\w*|intersect\w*)\b", re.IGNORECASE)
# Expression wording, which a description search does not measure
EXPRESSION_RE = re.compile(r"\b(?:up-?regulated|down-?regulated|induced|repressed|expressed|expression|transcribed)\b",
                           re.IGNORECASE)


def _list_subject(table: dict) -> str:
    """A gene list's title as a phrase after "genes": 'annotated to hyphal growth (GO:0030448)'."""
    subject = re.sub(r"^Genes\s+", "", table.get("title") or "").split(" (the first")[0]
    return re.sub(r"\((GO:\d{7})\)", r"([\1](/go/\1))", subject)


def _narrow_search(table: dict, other: dict) -> dict:
    """
    A description search paired with another list, kept to the words the other list does not already cover: a search
    for "oxidative or hyphal" beside the oxidative-stress GO list counts for hyphal only (else nearly every
    oxidative-stress gene would be "in both").
    """
    title = table.get("title") or ""
    if not title.startswith("Genes whose description mentions "):
        return table
    words = title.removeprefix("Genes whose description mentions ").split(" (")[0].split(" or ")
    covered = (other.get("title") or "").lower()
    rest = [w for w in words if chat_tools._stem(w.lower()) not in covered]
    if not rest:  # every word is the other list's topic: the same set, not a second one
        return {**table, "same_set": True}
    if len(rest) == len(words):
        return table
    stems = [chat_tools._stem(w.lower()) for w in rest]
    rows = [r for r in table["rows"] if any(st in (r.get("description") or "").lower() for st in stems)]
    partial = len(table["rows"]) < table["total"]
    return {**table, "rows": rows, "total": len(rows), "partial": partial,
            "title": f"Genes whose description mentions {' or '.join(rest)}"}


def _two_lists_table(tables: list[dict], question: str) -> Optional[dict]:
    """
    The genes in both of the two gene lists a "genes in X that are also in Y" answer fetched (GO terms, phenotypes,
    description searches), as a list of its own with opening, intro and examples; None without two lists.
    """
    lists = [t for t in tables if t.get("rows") and (t.get("title") or "").startswith("Genes ")]
    if len(lists) < 2:
        return None
    first, second = _narrow_search(lists[0], lists[1]), _narrow_search(lists[1], lists[0])
    if first.get("same_set") or second.get("same_set"):
        return None  # two lists of one set (a GO term and a search for its own words)
    in_second = {r.get("systematic_name") for r in second["rows"]}
    rows = [r for r in first["rows"] if r.get("systematic_name") in in_second]
    species = f"*{' '.join((first.get('organism') or '').split()[:2])}*"
    partial = any(t.get("partial") or len(t["rows"]) < t["total"] for t in (first, second))
    count = f"at least {len(rows):,}" if partial and rows else f"{len(rows):,}"
    opening = (f"{species} has {count} gene{'' if len(rows) == 1 else 's'} in both lists: {_list_subject(first)} "
               f"({first['total']:,} genes) and {_list_subject(second)} ({second['total']:,} genes).")
    if EXPRESSION_RE.search(question):
        opening += (" These lists come from CGD's annotations and gene descriptions; CGD has no searchable "
                    "comparison of expression studies, so this is not a list of genes measured as regulated under "
                    "both conditions.")

    def name(r):
        return r.get("systematic_name") or r.get("feature_name")

    examples = [f"- [{r.get('gene') or name(r)}]({r['link']})" + (f" ({name(r)})" if r.get("gene") != name(r) else "")
                + (f" - {chat_tools._brief(r['description'], chat_tools.EXAMPLE_DESCRIPTION_CHARS)}"
                   if r.get("description") else "")
                for r in rows[:chat_tools.EXAMPLE_GENES] if r.get("link")]
    title = f"Genes in both: {_list_subject(first)} and {_list_subject(second)}"
    title = re.sub(r"\[(GO:\d{7})\]\(/go/GO:\d{7}\)", r"\1", title)
    first.pop("partial", None)
    return {**first, "title": title, "rows": rows, "total": len(rows), "workbench": None, "opening": opening,
            "examples": examples, "examples_intro": "Examples, in the first list's order:" if examples else None,
            "source_title": lists[0]["title"], "second_title": lists[1]["title"]}


def _all_words_table(tables: list[dict], question: str) -> Optional[dict]:
    """
    A description search's genes whose description mentions every searched word (the overlap the question asks
    for), as a list of its own with opening, intro and examples; None without such a search or overlap.
    """
    source = next((t for t in tables if (t.get("title") or "").startswith("Genes whose description mentions ")
                   and " or " in t["title"]), None)
    if not source:
        return None
    words = source["title"].removeprefix("Genes whose description mentions ").split(" (")[0].split(" or ")
    stems = [chat_tools._stem(w.lower()) for w in words]
    rows = [r for r in source["rows"] if all(st in (r.get("description") or "").lower() for st in stems)]
    if not rows:
        return None
    species = re.match(r"\*[^*]+\*", source.get("opening") or "")
    species = species.group(0) if species else f"*{' '.join((source.get('organism') or '').split()[:2])}*"
    listed = " and ".join(words)
    every = "both " if len(words) == 2 else "all of "
    opening = (f"{species} has {len(rows):,} gene{'' if len(rows) == 1 else 's'} whose CGD descriptions mention "
               f"{every}{listed} (of the {source['total']:,} that mention any of them).")
    if EXPRESSION_RE.search(question):
        opening += (" These are matched by CGD's gene descriptions, which record such findings; CGD has no "
                    "searchable comparison of expression studies, so this is not a list of genes measured as "
                    "regulated under both conditions.")

    def name(r):
        return r.get("systematic_name") or r.get("feature_name")

    examples = [f"- [{r.get('gene') or name(r)}]({r['link']})" + (f" ({name(r)})" if r.get("gene") != name(r) else "")
                + (f" - {chat_tools._matching_clauses(r['description'], stems, chat_tools.EXAMPLE_DESCRIPTION_CHARS)}"
                   if r.get("description") else "")
                for r in rows[:chat_tools.EXAMPLE_GENES] if r.get("link")]
    return {**source, "title": f"Genes whose description mentions {listed}", "rows": rows, "total": len(rows),
            "opening": opening, "examples": examples,
            "examples_intro": "Examples, those with the most CGD papers first:", "source_title": source["title"]}


def _compose_list_answer(table: dict) -> str:
    """A gene-list answer written from the list alone: its opening (with caveat), examples intro and bullets."""
    parts = [_opening_with_note(table["opening"], "")]
    if table.get("examples"):
        parts.append("\n".join(([table["examples_intro"]] if table.get("examples_intro") else []) + table["examples"]))
    return "\n\n".join(parts)


def _transcription_factor_table(tables: list[dict]) -> Optional[dict]:
    """
    The genes of a GO list whose CGD description calls them transcription factors (or names a transcription
    factor family), as a list of its own with opening, intro and example bullets; None without a GO list.
    """
    done = next((t for t in tables if re.search(r"has [\d,]+ transcription factors? among", t.get("opening") or "")),
                None)
    if done:  # a description search that already kept only the transcription factors
        return {**done, "source_title": done["title"]}
    source = next((t for t in tables if t.get("opening") and ("annotated to the GO process" in t["opening"]
                                                              or "whose CGD descriptions mention" in t["opening"])),
                  None)
    species = re.match(r"\*[^*]+\*", source["opening"]) if source else None
    if not species:
        return None
    rows = [r for r in source["rows"] if TF_DESCRIPTION_RE.search(r.get("description") or "")]
    count = f"at least {len(rows):,}" if len(source["rows"]) < source["total"] else f"{len(rows):,}"
    count += " transcription factor" if len(rows) == 1 else " transcription factors"
    which = chat_tools.TF_WHICH
    term = re.search(r"annotated to the GO process (\[[^\]]+\]\(/go/[^)]+\))( or its child terms)?",
                     source["opening"])
    words = re.search(r"whose CGD descriptions mention (.+?)[;.]", source["opening"])
    if term:
        opening = (f"{species.group(0)} has {count} annotated to the GO process "
                   f"{term.group(1)}{term.group(2) or ''} (of the {source['total']:,} genes annotated to it): "
                   f"{which}.")
    elif words:
        opening = (f"{species.group(0)} has {count} among the {source['total']:,} genes "
                   f"whose CGD descriptions mention {words.group(1)}: {which}.")
    else:
        return None

    def name(r):
        return r.get("systematic_name") or r.get("feature_name")

    examples = [f"- [{r.get('gene') or name(r)}]({r['link']})"
                + (f" ({name(r)})" if r.get("gene") and name(r) else "")
                + (f" - {chat_tools._brief(r['description'], chat_tools.EXAMPLE_DESCRIPTION_CHARS)}"
                   if r.get("description") else "")
                for r in rows[:chat_tools.EXAMPLE_GENES] if r.get("link")]
    title = re.sub(r"^Genes (annotated to|whose description)", r"Transcription factors \1", source["title"])
    return {**source, "title": title, "rows": rows, "total": len(rows), "workbench": None, "opening": opening,
            "examples": examples, "source_title": source["title"]}


def _with_go_block(text: str, blocks: Optional[list[str]]) -> str:
    """
    A "what GO annotations ..." answer about one gene is the model's opening paragraph (what the gene is), the
    server's GO block (counts per aspect, GO tab, terms with evidence) and the "CGD's description cites" line. All
    else the model writes goes: its own term lists, headings, Main GO line, GO tab pointers and summaries came in a
    new wording each run, and the block already says it.
    """
    if not blocks or len(blocks) != 1:
        return text
    paragraphs = [p.strip() for p in re.split(r"\n\s*\n", text) if p.strip()]
    cites = next((p for p in paragraphs if CITES_START_RE.match(p)), None)
    lead = None
    for paragraph in paragraphs:
        first = paragraph.split("\n")[0]
        if (paragraph is cites or LIST_ITEM_RE.match(first) or MAIN_GO_LINE_RE.match(first)
                or GO_HEADING_RE.match(first) or HEADING_LINE_RE.match(first) or GO_TAB_POINTER_RE.match(first)
                or paragraph.startswith("(")):
            continue
        # The paragraph up to any list in it, without a sentence introducing what follows ("Its GO terms are:")
        kept = []
        for line in paragraph.split("\n"):
            if LIST_ITEM_RE.match(line):
                break
            kept.append(line)
        sentences = _split_sentences(" ".join(kept).strip())
        # Sentences about the annotations themselves ("ALS3 is annotated to the following GO terms") are the block's
        sentences = [x for x in sentences if not GO_TALK_RE.search(x)]
        # nor one introducing what followed it, nor one the cut left unfinished ("... transcription factor and")
        while sentences and (re.search(r"(?::|\binclude[sd]?|\bare)\s*$", sentences[-1])
                             or not re.search(r"[.!?)\u201d\"]\s*$", sentences[-1])):
            sentences.pop()
        lead = " ".join(sentences).strip() or None
        if lead:
            break
    return "\n\n".join(part for part in (lead, blocks[0], cites) if part)


# Words of a papers question that are not its topic ("What are the five most recent publications in CGD ...")
PAPER_QUESTION_FILLER = {"what", "which", "are", "the", "five", "ten", "three", "most", "recent", "latest", "newest",
                         "publications", "publication", "papers", "paper", "references", "literature", "articles",
                         "studies", "cgd", "related", "relating", "about", "and", "gene", "genes", "please", "include",
                         "titles", "title", "years", "year", "publication", "pubmed", "ids", "pmids", "with", "their",
                         "support", "supporting", "function", "candida", "albicans", "list", "show", "give", "for",
                         "that", "this", "does", "have", "has", "been", "reported", "describe", "describing", "its",
                         "identify", "identified", "identifies", "members", "member", "important", "set", "any",
                         "these", "those", "them", "they", "show", "shown", "shows", "were", "there", "which",
                         "studies", "study", "role", "roles", "topic", "topics", "tag", "tags", "tagged",
                         "associated", "literature", "related", "linked", "connected", "curated", "link", "links"}


def _paper_topic(question: str, gene: str) -> Optional[list[str]]:
    """The topic words of a papers question beside the gene ("BCR1 and biofilm formation" -> biofilm, formation)."""
    words = [w for w in re.findall(r"[a-z][a-z-]{3,}", question.lower())
             if w not in PAPER_QUESTION_FILLER and w != gene.lower()]
    return words or None


def _with_papers(text: str, papers: Optional[list[str]]) -> str:
    """
    A "what papers ..." answer about one gene ends with the server's paper count, literature page and most recent
    papers, unless the model already listed most of them (it tends to answer from the description citations only).
    """
    if not papers or len(papers) != 1:
        return text
    if len(set(re.findall(r"\]\((/reference/[^)\s]+)\)", text))) >= 3:
        return text  # the model listed papers of its own (e.g. those on the topic asked about)
    if "tagged with the literature topic" in papers[0]:
        # The block gives the topic's paper counts; the model's own sentences about the topic had wrong ones
        lines = []
        for line in text.split("\n"):
            parts = _split_sentences(line)
            kept = [x for x in parts if not re.search(r"\btopics?\b", x, re.IGNORECASE)]
            if line.strip() and not "".join(kept).strip():
                continue
            lines.append(" ".join(kept))
        text = re.sub(r"\n{3,}", "\n\n", "\n".join(lines)).strip()
    paths = re.findall(r"\]\((/reference/[^)\s]+)\)", papers[0])
    if paths and sum(p in text for p in paths) * 2 > len(paths):
        return text
    # The papers asked for come right after the model's opening, before the chemical, Main GO and cites lines; first
    # when the model wrote no opening of its own (the block's "CGD links N papers to GENE" names the gene)
    first, _, rest = text.partition("\n\n")
    if not first.strip() or first.startswith(("**Chemicals", "**Main GO", "CGD's description", "CGD\u2019s description",
                                              "**Location", "**Sequences")):
        first, rest = "", text
    return "\n\n".join(part for part in (first, papers[0], rest) if part and part.strip())


def _drop_gene_link_lines(text: str) -> str:
    """A gene answer without lines holding only a link to a gene page, or a heading left with nothing under it."""
    lines = re.sub(r"\n{3,}", "\n\n", LOCUS_LINK_LINE_RE.sub("", text)).strip().split("\n")
    while lines and (not lines[-1].strip() or HEADING_LINE_RE.match(lines[-1])):
        lines.pop()
    return "\n".join(lines).strip()


# Per-gene lookups that bring the gene's summary when the model did not ask for it (not regulation: its answers
# keep their list layout)
SUMMARY_COMPANION_OF = {"get_phenotypes", "get_references", "get_interactions", "get_orthologs"}


def _with_go_lookups(calls: list[dict], used: list[ToolUse], question: str = "") -> list[dict]:
    """
    A gene summary lookup comes with the gene's GO lookup, so every gene answer gets the Main GO line (the model
    sometimes skips it), and, when the question asks for papers, with the gene's paper lookup (the model answered
    "what publications support EFG1" from the two description citations alone). Not in gene-list answers, and not
    when that lookup for the gene was already made.
    """
    names = [c.get("function", {}).get("name") for c in calls] + [t.name for t in used]
    if any(n in GENE_LIST_TOOLS for n in names):
        return calls
    # A gene's phenotypes, papers, interactions or orthologs looked up without its summary: the summary too, so the
    # answer names the gene from CGD (the model wrote "EFG1 (systematic name EFG1)") and gets Main GO and cites
    summarized = {str(t.arguments.get("gene", "")).upper() for t in used if t.name == "get_gene"} | {
        str(_parse_arguments(c.get("function", {}).get("arguments")).get("gene", "")).upper()
        for c in calls if c.get("function", {}).get("name") == "get_gene"}
    summaries = []
    for call in calls:
        if call.get("function", {}).get("name") not in SUMMARY_COMPANION_OF:
            continue
        args = _parse_arguments(call.get("function", {}).get("arguments"))
        gene = str(args.get("gene") or "").strip()
        if gene and gene.upper() not in summarized:
            summarized.add(gene.upper())
            summaries.append({"id": f"auto_s{len(used) + len(calls) + len(summaries)}", "type": "function",
                              "function": {"name": "get_gene", "arguments": json.dumps(
                                  {"gene": gene, **({"organism": args["organism"]} if args.get("organism") else {})})}})
    calls = calls + summaries
    companions = ["get_go_annotations"] + (["get_references"] if PAPERS_QUESTION_RE.search(question) else [])

    def made(tool: str) -> set[str]:
        genes = {str(t.arguments.get("gene", "")).upper() for t in used if t.name == tool}
        return genes | {str(_parse_arguments(c.get("function", {}).get("arguments")).get("gene", "")).upper()
                        for c in calls if c.get("function", {}).get("name") == tool}

    have = {tool: made(tool) for tool in companions}
    added = []
    for call in calls:
        if call.get("function", {}).get("name") != "get_gene":
            continue
        args = _parse_arguments(call.get("function", {}).get("arguments"))
        gene = str(args.get("gene") or "").strip()
        for tool in companions:
            if gene and gene.upper() not in have[tool]:
                have[tool].add(gene.upper())
                tool_args = {"gene": gene, **({"organism": args["organism"]} if args.get("organism") else {})}
                added.append({"id": f"auto_{len(used) + len(calls) + len(added)}", "type": "function",
                              "function": {"name": tool, "arguments": json.dumps(tool_args)}})
    return calls + added


def _final_answer(messages: list[dict], tools: list[dict]) -> Optional[str]:
    """
    The model's answer from the lookups so far, lookups forbidden. Bedrock's gpt-oss sometimes still answers with a
    lookup and no text, so an empty reply is asked for once more.
    """
    for _ in range(2):
        content = _call_model(messages, tools, "none").get("content")
        if THINK_RE.sub("", content or "").strip():
            return content
    return content


# A question about mutants ("which genes, when deleted, ..."), answered from curated phenotypes
GENES_QUESTION_RE = re.compile(r"\b(?:which|what|list|other|all)\b[^.?]*\bgenes\b|\bgenes (?:whose|with|that)\b",
                               re.IGNORECASE)
GENE_QUESTION_NOTE = ("Not looked up: the question is about the gene it names. Answer from that gene's own lookups "
                      "(get_gene, get_phenotypes, get_references).")


def _about_one_named_gene(question: str) -> bool:
    """A question naming a gene and not asking for a list of genes ("How do FKS1 mutations ...?")."""
    named = [n for n in GENE_NAME_RE.findall(question) if not STRAIN_NAME_RE.fullmatch(n)]
    return bool(named) and not GENES_QUESTION_RE.search(question)


MUTANT_QUESTION_RE = re.compile(r"\b(?:delet\w*|null|knock[- ]?outs?|mutants?|mutations?|disrupt\w*|"
                                r"overexpress\w*|deficien\w*|lacking)\b", re.IGNORECASE)
# Words of a "which genes ..." question that are not about the genes' descriptions, left out of a server search
FALLBACK_FILLER_RE = re.compile(r"\b(?:when|deleted|deletion|result|results|resulting|lead|leads|cause|causes|"
                                r"show|shows|reduced|increased|decreased|mutants?|null|does|do|in|of|a|an)\b",
                                re.IGNORECASE)
# A concluding clause inside a sentence ("...; thus, mutations in FKS1 can confer echinocandin resistance.")
CONCLUSION_CLAUSE_RE = re.compile(r"[;,]\s*(?:thus|hence|therefore|thereby|indicating|suggesting|implying|"
                                  r"reflecting)\b[^.\n]*\.",
                                  re.IGNORECASE)
# Words marking the model's own inference inside a sentence. Six CGD descriptions use "and thus" ("role in assembly
# of box H/ACA snoRNPs and thus pre-rRNA processing"), so "thus" counts only as "thus," (no description has it)
INFERENCE_WORD_RE = re.compile(r"\b(?:therefore|hence)\b|\bthus,", re.IGNORECASE)
# A "References:" or "See also:" line of the model's own
PAPERLESS_REFERENCES_RE = re.compile(r"^\s*\**(?:References?|See also|Links?)\**\s*:", re.IGNORECASE)
# A line led by a link that is not a list item ("[ALS3](/locus/...) (gene page) and ..."), or a parenthesized one
LINK_LED_LINE_RE = re.compile(r"^\s*\(?\[[^\]\n]+\]\([^)\s]+\)")
# The whole description-cites line of a gene answer
CITES_LINE_RE = re.compile(r"^[ \t]*\**CGD['\u2019]s description[^\n]*\bcites\b[^\n]*", re.IGNORECASE | re.MULTILINE)
# A concluding sentence of the model's own in a gene answer ("Thus, CDR1 provides a constitutive ..."), or one
# claiming to give CGD's whole list ("These mutations are the ones CGD currently lists ...")
CONCLUSION_RE = re.compile(r"^\W*(?:Thus|Hence|Therefore|Overall|In summary|In short|In sum|In conclusion|"
                           r"Taken together|Collectively|Together)\b|^\W*These\b[^.]*\b(?:are|is) the (?:ones|only)\b"
                           r"|^\W*(?:These|All(?: of)? the above|The above)\b[^.]*\bCGD\b"
                           r"|^\W*This (?:indicates|suggests|shows|means|implies)\b|^\W*In other words\b"
                           r"|^\W*(?:CGD )?sources?\**:", re.IGNORECASE)
# Lookups that return no gene list: site and help searches, and a GO term's name, definition and gene count
SITE_SEARCH_TOOLS = {"search_cgd", "search_help", "get_go_term"}
GENE_LIST_QUESTION_RE = re.compile(r"\b(?:which|what) (?:[\w-]+ ){0,4}genes?\b|\bgenes? (?:involved|associated|"
                                   r"required|needed|linked|related)\b|\blist (?:all )?(?:the )?genes\b", re.IGNORECASE)
SPECIES_WORD_RE = re.compile(r"\b(auris|glabrata|parapsilosis|tropicalis|dubliniensis)\b", re.IGNORECASE)


# A question about a gene's papers or literature topics ("Which genes in the GRP2 literature topic tags ...")
LITERATURE_QUESTION_RE = re.compile(r"\b(?:literature|topics?|papers?|publications?|references?)\b", re.IGNORECASE)
GENE_NAME_RE = re.compile(r"\b([A-Z][A-Z0-9]{1,5}\d[A-Z]?|[A-Z]\d_\d{5}[CW]_[AB])\b")


def _literature_fallback(db: Session, response: ChatResponse, question: str, used: set) -> Optional[ChatResponse]:
    """
    A literature question about a named gene answered without the gene's papers (the model only searched the site):
    the server's paper block for that gene, by the literature topic the question names.
    """
    if "get_references" in used or response.tables or not LITERATURE_QUESTION_RE.search(question):
        return None
    if not all(t.name in SITE_SEARCH_TOOLS | {"find_genes"} for t in response.tools_used):
        return None
    for gene in dict.fromkeys(GENE_NAME_RE.findall(question)):
        block = chat_tools.papers_block(db, gene, topic=_paper_topic(question, gene))
        if block:
            return response.model_copy(update={
                "reply": block, "tables": [],
                "tools_used": list(response.tools_used) + [ToolUse(name="get_references", arguments={"gene": gene})],
                "sources": [x for x in response.sources if x.link]
                + [Source(label=f"{gene} references", link=f"/locus/{gene}?tab=literature")]})
    return None


def _with_fallback_list(db: Session, response: ChatResponse, question: str) -> ChatResponse:
    """
    A "which genes ..." question answered without any gene list: unanswered, or answered by the model from site and
    help searches alone (it then lists genes of its own, unlinked, with claims no lookup makes). The server runs the
    gene search on the question's own words and answers with that list. Answers built on any other lookup (GO lists,
    regulation, orthologs, gene summaries) are left alone.
    """
    if not GENE_LIST_QUESTION_RE.search(question):
        return response
    used = {t.name for t in response.tools_used}
    literature = _literature_fallback(db, response, question, used)
    if literature:
        return literature
    species = SPECIES_WORD_RE.search(question)
    organism = {"organism": species.group(1).lower()} if species else {}
    # "Which genes, when deleted, ...": CGD's curated mutant phenotypes, unless the model already used them (or
    # answered from regulation, orthologs or a gene's own data)
    own_data = {"genes_with_phenotype", "get_regulation", "get_orthologs", "get_phenotypes"}
    # (not for a question about one named gene: "How do FKS1 mutations contribute to echinocandin resistance?")
    phenotype = (chat_tools.phenotype_terms(db, question, organism.get("organism"))
                 if MUTANT_QUESTION_RE.search(question) and not used & own_data
                 and not _about_one_named_gene(question) else None)
    if phenotype:
        name, args = "genes_with_phenotype", phenotype
    else:
        if response.tables:
            return response
        searches_only = all(t.name in SITE_SEARCH_TOOLS for t in response.tools_used)
        if response.reply not in (UNFINISHED, NO_ANSWER) and not searches_only:
            return response
        name, args = "find_genes", {"keywords": FALLBACK_FILLER_RE.sub(" ", question), **organism}
        if BOTH_SETS_RE.search(question):
            args["keywords"] = EXPRESSION_RE.sub(" ", BOTH_SETS_RE.sub(" ", args["keywords"]))
        if TF_QUESTION_RE.search(question):
            args["keywords"] = TF_SEARCH_WORDS_RE.sub(" ", args["keywords"])
            args["transcription_factors"] = True
    _, tables = chat_tools.run_tool_with_tables(db, name, args)
    first = next((t for t in tables if t.get("opening") and t.get("examples")), None)
    both = _all_words_table(tables, question) if BOTH_SETS_RE.search(question) else None
    if both:  # "genes in X that are also in Y": those whose description mentions every word
        tables, first = [both], both
    if not first:
        return response
    for table in tables:
        table.pop("source_title", None)
    label = (f"genes with mutant phenotype: {args['observable']}" if name == "genes_with_phenotype"
             else f"gene description search: {' '.join(args['keywords'].split())}")
    sources = [x for x in response.sources if x.link] + [Source(label=label)]
    return response.model_copy(update={
        "reply": _compose_list_answer(first), "tables": [GeneTable(**t) for t in tables[:MAX_TABLES]],
        "tools_used": list(response.tools_used) + [ToolUse(name=name, arguments=args)], "sources": sources})


def _answer(db: Session, history: list[ChatMessage]) -> ChatResponse:
    messages: list[dict] = [{"role": "system", "content": SYSTEM_PROMPT}]
    recent = history[-MAX_HISTORY_MESSAGES:]
    messages += [{"role": m.role, "content": _shorten_reply(m.content) if m.role == "assistant" else m.content}
                 for m in recent]
    tools = chat_tools.tool_schemas()
    asked = " ".join(m.content for m in recent if m.role == "user")
    question = history[-1].content if history else ""
    papers: list[str] = []  # server-written paper lists for "what papers ..." questions about one gene
    extras: set[str] = set()  # server-written Location / Sequences lines for questions asking for them
    cites_lines: dict[str, str] = {}  # gene -> its "CGD's description cites" line, for answers that leave it out
    go_blocks: list[str] = []  # server-written GO term lists for "what GO annotations ..." questions
    # Systematic names the answer may give: those the conversation or a lookup gave
    known_ids = {i.lower() for m in recent for i in SYSTEMATIC_ID_RE.findall(m.content)}
    used: list[ToolUse] = []
    links: set[str] = set()
    gene_links: dict[str, str] = {}
    tables: list[dict] = []
    sources: list[dict] = []
    references: dict[str, dict] = {}
    main_go: set[str] = set()
    openings: set[str] = set()
    intros: set[str] = set()

    for _ in range(MAX_TOOL_ROUNDS):
        message = _call_model(messages, tools)
        calls = message.get("tool_calls") or []
        if not calls and not used and OFF_TOPIC_REPLY not in (message.get("content") or ""):
            # An answer without lookups repeats an earlier reply or the model's own knowledge, without the tables,
            # links and checks a lookup brings: ask once more with a lookup required, keeping the first answer if
            # the model still makes none (Groq then refuses the reply), the call fails or the model is busy
            try:
                retry = _call_model(messages + [{"role": "user", "content": LOOKUP_REQUEST}], tools, "required")
            except (ChatUnavailable, ModelBusy):
                retry = {}
            if retry.get("tool_calls"):
                messages.append({"role": "user", "content": LOOKUP_REQUEST})
                message, calls = retry, retry["tool_calls"]
        if not calls:
            content = message.get("content")
            if not THINK_RE.sub("", content or "").strip() and used:
                # Some models end with only their hidden reasoning after the lookups: ask once for the answer
                messages.append({"role": "user", "content": FINAL_ANSWER_REQUEST})
                content = _final_answer(messages, tools)
            known_ids |= _real_ids(db, content, known_ids)
            return _response(content, NO_ANSWER, used, links, gene_links, tables, sources, references, main_go,
                             openings, intros, known_ids, papers, extras, go_blocks, question, cites_lines)
        calls = _with_go_lookups(calls, used, question)
        messages.append({"role": "assistant", "content": message.get("content") or "", "tool_calls": calls})
        for i, call in enumerate(calls):
            name = call.get("function", {}).get("name", "")
            args = _parse_arguments(call.get("function", {}).get("arguments"))
            if name == "genes_with_phenotype" and not args.get("chemical"):
                terms = chat_tools.phenotype_terms(db, question, args.get("organism"))
                if terms and terms.get("chemical"):
                    # "decrease resistance to fluconazole": CGD's observable plus the drug as its chemical
                    args.update({"observable": "resistance to chemicals", "chemical": terms["chemical"],
                                 "qualifier": args.get("qualifier") or terms["qualifier"]})
            if (isinstance(args.get("gene"), str) and args.get("organism")
                    and ALBICANS_NAME_RE.fullmatch(args["gene"].strip())):
                args["organism"] = "albicans"  # C1_00010W_A or orf19.610 is C. albicans (the model asked C. auris)
            if name == "find_genes" and isinstance(args.get("keywords"), str):
                # The words the user asked about, not ones the model added ("transporter" for drug resistance)
                args["keywords"] = chat_tools.asked_keywords(args["keywords"], asked)
                if BOTH_SETS_RE.search(question):
                    # "upregulated in X that are also upregulated in Y": a word both searches share ("upregulated")
                    # would put most genes in both lists; search the conditions alone
                    rest = EXPRESSION_RE.sub(" ", args["keywords"]).split()
                    args["keywords"] = " ".join(rest) or args["keywords"]
                if TF_QUESTION_RE.search(question):
                    # The server picks the transcription factors from the list, so search the process alone
                    rest = TF_SEARCH_WORDS_RE.sub(" ", args["keywords"]).split()
                    args["keywords"] = " ".join(rest) or args["keywords"]
                    args["transcription_factors"] = True  # the filter runs in the search, so counts are exact
            if name == "genes_with_phenotype" and _about_one_named_gene(question):
                # "How do FKS1 mutations contribute to echinocandin resistance?": a list of all genes with the
                # phenotype would replace the answer about FKS1
                messages.append({"role": "tool", "tool_call_id": call.get("id") or f"call_{len(used)}_{i}",
                                 "name": name, "content": json.dumps({"note": GENE_QUESTION_NOTE})})
                continue
            used.append(ToolUse(name=name, arguments=args))
            result, new_tables = chat_tools.run_tool_with_tables(db, name, args)
            if (name == "get_go_annotations" and args.get("gene")
                    and (GO_QUESTION_RE.search(question) or EVIDENCE_QUESTION_RE.search(question))):
                block = chat_tools.go_block(db, str(args["gene"]), args.get("organism"),
                                            with_papers=bool(PAPERS_QUESTION_RE.search(question)
                                                             or EVIDENCE_QUESTION_RE.search(question)))
                if block and block not in go_blocks:
                    go_blocks.append(block)
            if name == "get_references" and args.get("gene") and PAPERS_QUESTION_RE.search(question):
                block = chat_tools.papers_block(db, str(args["gene"]), args.get("organism"),
                                                topic=_paper_topic(question, str(args["gene"])))
                if block and block not in papers:
                    papers.append(block)
            links.update(TOOL_LINK_RE.findall(result))
            references.update(_reference_records(result))
            asked_genes = {n.upper() for n in GENE_NAME_RE.findall(question)}
            if not asked_genes or str(args.get("gene", "")).upper() in asked_genes:
                # (a lookup of the ortholog the model looked up too, STE12 for CPH1, would give a second Main GO
                # line, and with two the server shows none)
                main_go.update(json.loads(f'"{x}"') for x in MAIN_GO_RESULT_RE.findall(result))
            if name == "get_gene":
                cites_lines.update(_cites_lines(result))
            compare = SPECIES_WORD_RE.search(question)
            compared_species_call = bool(compare) and compare.group(1).lower() in str(args.get("organism", "")).lower()
            if (name in ("get_gene", "get_phenotypes") and args.get("gene") and DRUG_QUESTION_RE.search(question)
                    and not compared_species_call and not any(e.startswith(DRUG_BLOCK_START) for e in extras)):
                # One drug block per answer (two would both be dropped); the compared species is inside it
                try:
                    # The name the question uses (FKS1), not CGD's that the model looked up (GSC1): the label shows
                    # both, and the compared species' gene is found by it
                    named = list(dict.fromkeys(n.upper() for n in GENE_NAME_RE.findall(question)
                                               if not STRAIN_NAME_RE.fullmatch(n)))
                    gene = named[0] if len(named) == 1 else str(args["gene"])
                    block = _drug_block(db, gene, args.get("organism"), compare.group(1) if compare else None)
                except Exception as exc:  # the answer stands without it
                    logger.warning("chat: no drug block for %s: %s", args["gene"], exc)
                    block = None
                if block:
                    extras.add(block)
            if LOCATION_QUESTION_RE.search(question) and not LOCALIZATION_QUESTION_RE.search(question):
                extras.update(json.loads(f'"{x}"') for x in LOCATION_RESULT_RE.findall(result))
            if SEQUENCE_QUESTION_RE.search(question):
                extras.update(json.loads(f'"{x}"') for x in SEQUENCE_RESULT_RE.findall(result))
            openings.update(json.loads(f'"{x}"') for x in OPENING_RESULT_RE.findall(result))
            intros.update(json.loads(f'"{x}"') for x in EXAMPLES_INTRO_RESULT_RE.findall(result))
            _collect_tables(tables, new_tables, links, gene_links)
            known_ids.update(i.lower() for i in SYSTEMATIC_ID_RE.findall(result + json.dumps(new_tables)))
            # Each source once (the model may look a gene up several times, and alias lookups repeat it)
            # (by label: a gene looked up under its name, systematic name or alias gives one source)
            sources += [s for s in chat_tools.sources(name, args, result)
                        if s["label"] not in {x["label"] for x in sources}]
            messages.append({"role": "tool", "tool_call_id": call.get("id") or f"call_{len(used)}_{i}",
                             "name": name, "content": result})

    # Out of lookup rounds: ask for an answer from what has been gathered. Lookups are forbidden rather than left
    # out: without the tool list, Bedrock's gpt-oss still answers with a lookup call and no text
    messages.append({"role": "user", "content": FINAL_ANSWER_REQUEST})
    final = _final_answer(messages, tools)
    known_ids |= _real_ids(db, final, known_ids)
    return _response(final, UNFINISHED, used, links, gene_links, tables, sources, references,
                     main_go, openings, intros, known_ids, papers, extras, go_blocks, question, cites_lines)
