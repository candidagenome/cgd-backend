"""
Tests for the chat assistant loop (chat_service) and its lookup helpers
(chat_tools), with the model replaced by scripted replies.
"""
import json

import pytest

from cgd.api.services import chat_service, chat_tools
from cgd.schemas.chat_schema import ChatMessage


@pytest.fixture(autouse=True)
def empty_caches():
    chat_tools.tool_cache._items.clear()
    chat_service.answer_cache._items.clear()


@pytest.fixture
def enabled(monkeypatch):
    monkeypatch.setattr(chat_service.settings, "llm_base_url", "http://model.test/v1")
    monkeypatch.setattr(chat_service.settings, "llm_model", "test-model")


def scripted_model(monkeypatch, replies):
    """Replace the model call with ``replies`` in order; return the list of message lists it received."""
    seen = []

    def fake_call(messages, tools):
        seen.append(list(messages))
        return replies.pop(0)

    monkeypatch.setattr(chat_service, "_call_model", fake_call)
    return seen


def tool_call(name, args, call_id="c1"):
    return {"id": call_id, "type": "function", "function": {"name": name, "arguments": json.dumps(args)}}


def ask(text):
    return [ChatMessage(role="user", content=text)]


class TestChatLoop:
    def test_runs_lookups_then_answers(self, enabled, monkeypatch):
        monkeypatch.setattr(chat_tools, "run_tool",
                            lambda db, name, args: json.dumps({"gene_name": "ALS3", "link": "/locus/CR_07070C_A"}))
        seen = scripted_model(monkeypatch, [
            {"content": "", "tool_calls": [tool_call("get_gene", {"gene": "ALS3"})]},
            {"content": "<think>plan</think>ALS3 is an adhesin [ALS3](/locus/CR_07070C_A)."},
        ])
        result = chat_service.chat(None, ask("What is ALS3?"))
        assert result.reply == "ALS3 is an adhesin [ALS3](/locus/CR_07070C_A)."
        assert [(t.name, t.arguments) for t in result.tools_used] == [("get_gene", {"gene": "ALS3"})]
        tool_message = seen[1][-1]
        assert tool_message["role"] == "tool" and tool_message["tool_call_id"] == "c1"

    def test_links_no_lookup_returned_are_unlinked(self, enabled, monkeypatch):
        monkeypatch.setattr(chat_tools, "run_tool", lambda db, name, args: json.dumps({"link": "/locus/ALS3"}))
        scripted_model(monkeypatch, [
            {"content": "", "tool_calls": [tool_call("get_gene", {"gene": "ALS3"})]},
            {"content": "See [ALS3](/locus/ALS3) and [search](/search?query=x) or [PubMed](https://x.org/1)."},
        ])
        reply = chat_service.chat(None, ask("ALS3?")).reply
        assert reply == "See [ALS3](/locus/ALS3) and search or PubMed."

    def test_stops_after_max_rounds_and_asks_for_answer(self, enabled, monkeypatch):
        monkeypatch.setattr(chat_tools, "run_tool", lambda db, name, args: "{}")
        looping = {"content": "", "tool_calls": [tool_call("search_cgd", {"query": "x"})]}
        seen = scripted_model(monkeypatch, [looping] * chat_service.MAX_TOOL_ROUNDS + [{"content": "Done."}])
        result = chat_service.chat(None, ask("x"))
        assert result.reply == "Done."
        assert len(result.tools_used) == chat_service.MAX_TOOL_ROUNDS
        assert seen[-1][-1]["content"].startswith("Answer now")

    def test_only_recent_history_is_sent(self, enabled, monkeypatch):
        seen = scripted_model(monkeypatch, [{"content": "ok"}])
        history = [ChatMessage(role="user" if i % 2 == 0 else "assistant", content=f"m{i}") for i in range(15)]
        chat_service.chat(None, history)
        sent = seen[0]
        assert sent[0]["role"] == "system"
        assert [m["content"] for m in sent[1:]] == [f"m{i}" for i in range(5, 15)]

    def test_disabled_without_model_url(self, monkeypatch):
        monkeypatch.setattr(chat_service.settings, "llm_base_url", None)
        with pytest.raises(chat_service.ChatUnavailable):
            chat_service.chat(None, ask("x"))


class TestRateLimiter:
    def test_per_minute_limit(self):
        limiter = chat_service._RateLimiter()
        for _ in range(3):
            limiter.check("1.2.3.4", per_minute=3, per_day=100)
        with pytest.raises(chat_service.RateLimited):
            limiter.check("1.2.3.4", per_minute=3, per_day=100)
        limiter.check("5.6.7.8", per_minute=3, per_day=100)


class TestTools:
    def test_pick_organisms_matches_species_words(self):
        results = {"Candida albicans SC5314": 1, "Candida auris B8441": 2, "Candida glabrata CBS138": 3}
        assert chat_tools._pick_organisms(results, "C. auris") == {"Candida auris B8441": 2}
        assert chat_tools._pick_organisms(results, "Candida glabrata") == {"Candida glabrata CBS138": 3}
        assert chat_tools._pick_organisms(results, None) == results
        assert chat_tools._pick_organisms(results, "pombe") == {}

    def test_organism_number_defaults_to_albicans(self):
        assert chat_tools._organism_no(None) == 3
        assert chat_tools._organism_no("C. auris") == 11
        assert chat_tools._organism_no("pombe") is None

    def test_run_tool_rejects_unknown_tool_and_drops_unknown_arguments(self, monkeypatch):
        assert "Unknown tool" in chat_tools.run_tool(None, "drop_table", {})
        captured = {}
        spec = chat_tools.TOOLS["get_go_term"][1]
        monkeypatch.setitem(chat_tools.TOOLS, "get_go_term",
                            (lambda db, **kw: captured.update(kw) or {"ok": True}, spec))
        chat_tools.run_tool(None, "get_go_term", {"goid": "GO:0044010", "sql": "x"})
        assert captured == {"goid": "GO:0044010"}

    def test_run_tool_truncates_long_results(self, monkeypatch):
        spec = chat_tools.TOOLS["get_go_term"][1]
        monkeypatch.setitem(chat_tools.TOOLS, "get_go_term", (lambda db, **kw: {"x": "a" * 10000}, spec))
        out = chat_tools.run_tool(None, "get_go_term", {"goid": "GO:1"})
        assert len(out) < chat_tools.MAX_RESULT_CHARS + 20 and out.endswith("[truncated]")

    def test_tool_schemas_are_openai_functions(self):
        schemas = chat_tools.tool_schemas()
        assert {s["function"]["name"] for s in schemas} == set(chat_tools.TOOLS)
        assert all(s["type"] == "function" and "parameters" in s["function"] for s in schemas)


class FakeResponse:
    def __init__(self, status, headers=None, body=None):
        self.status_code = status
        self.headers = headers or {}
        self._body = body or {"choices": [{"message": {"content": "ok"}}]}

    def raise_for_status(self):
        pass

    def json(self):
        return self._body


class TestProviderRateLimit:
    def test_retry_after_parsing(self):
        parse = chat_service._retry_after_seconds
        assert parse(FakeResponse(429, {"retry-after": "7"})) == 7
        assert parse(FakeResponse(429, {"x-ratelimit-reset-tokens": "30.5s"})) == 30.5
        assert parse(FakeResponse(429, {"x-ratelimit-reset-tokens": "1m2s"})) == 62
        assert parse(FakeResponse(429, {})) > chat_service.MAX_RETRY_WAIT_SECONDS

    def test_short_wait_is_retried(self, enabled, monkeypatch):
        responses = [FakeResponse(429, {"retry-after": "2"}), FakeResponse(200)]
        monkeypatch.setattr(chat_service.httpx, "post", lambda *a, **kw: responses.pop(0))
        slept = []
        monkeypatch.setattr(chat_service.time, "sleep", slept.append)
        assert chat_service._call_model([], None) == {"content": "ok"}
        assert slept == [2.0]

    def test_long_wait_reports_busy(self, enabled, monkeypatch):
        monkeypatch.setattr(chat_service.httpx, "post", lambda *a, **kw: FakeResponse(429, {"retry-after": "120"}))
        monkeypatch.setattr(chat_service.time, "sleep", lambda s: None)
        with pytest.raises(chat_service.ModelBusy):
            chat_service._call_model([], None)


class TestCitations:
    def test_bare_citations_become_links_when_a_lookup_returned_them(self):
        allowed = {"/locus/B9J08_005344", "/locus/ALS3?tab=go"}
        text = ("CAP1 regulates MDR1【/locus/B9J08_005344】. GO terms [/locus/ALS3?tab=go]. "
                "Made up 【/locus/FAKE1】 and [ALS3](/locus/ALS3).")
        assert chat_service._clean_reply(text, allowed) == (
            "CAP1 regulates MDR1 ([B9J08_005344](/locus/B9J08_005344)). "
            "GO terms ([ALS3](/locus/ALS3?tab=go)). Made up and ALS3.")


class TestSearchHelp:
    @pytest.fixture
    def help_index(self, tmp_path, monkeypatch):
        sections = [
            {"path": "/help/batch-download", "title": "CGD Help: Batch Download", "section": "Description",
             "anchor": "", "text": "Batch Download retrieves sequences and annotation for a list of genes."},
            {"path": "/faq", "title": "CGD FAQ", "section": "How do I propose a gene name?", "anchor": "",
             "text": "Use the Gene Registry form to reserve a gene name before publication."},
            {"path": "/help/go-slim", "title": "CGD Help: GO Slim Mapper", "section": "Query Page",
             "anchor": "query", "text": "Enter a list of genes to map their GO annotations to broad slim terms."},
        ]
        path = tmp_path / "help-index.json"
        path.write_text(json.dumps({"sections": sections}))
        monkeypatch.setattr(chat_tools.settings, "help_index_path", str(path))
        return path

    def test_finds_the_matching_section_with_its_anchor(self, help_index):
        result = chat_tools.search_help(None, "How do I propose a new gene name?")
        assert result["results"][0]["link"] == "/faq"
        slim = chat_tools.search_help(None, "GO slim mapper query")["results"][0]
        assert slim["link"] == "/help/go-slim#query"

    def test_title_words_count(self, help_index):
        assert chat_tools.search_help(None, "batch download")["results"][0]["link"] == "/help/batch-download"

    def test_no_match_and_missing_index(self, help_index, monkeypatch):
        assert chat_tools.search_help(None, "zebrafish")["results"] == []
        monkeypatch.setattr(chat_tools.settings, "help_index_path", str(help_index) + ".missing")
        assert "error" in chat_tools.search_help(None, "batch download")


class TestCaching:
    def test_repeated_opening_question_reuses_the_answer(self, enabled, monkeypatch):
        seen = scripted_model(monkeypatch, [{"content": "First answer."}])
        first = chat_service.chat(None, ask("What is ALS3?"))
        again = chat_service.chat(None, ask("  what is ALS3 "))
        assert (first.reply, first.cached) == ("First answer.", False)
        assert (again.reply, again.cached) == ("First answer.", True)
        assert len(seen) == 1

    def test_follow_up_questions_are_not_cached(self, enabled, monkeypatch):
        seen = scripted_model(monkeypatch, [{"content": "a"}, {"content": "b"}])
        history = [ChatMessage(role="user", content="What is ALS3?"),
                   ChatMessage(role="assistant", content="An adhesin."),
                   ChatMessage(role="user", content="And its orthologs?")]
        chat_service.chat(None, history)
        chat_service.chat(None, history)
        assert len(seen) == 2

    def test_cache_can_be_turned_off(self, enabled, monkeypatch):
        monkeypatch.setattr(chat_service.settings, "chat_cache_seconds", 0)
        seen = scripted_model(monkeypatch, [{"content": "a"}, {"content": "b"}])
        chat_service.chat(None, ask("What is ALS3?"))
        assert chat_service.chat(None, ask("What is ALS3?")).reply == "b"
        assert len(seen) == 2

    def test_lookup_results_are_reused(self, monkeypatch):
        calls = []
        spec = chat_tools.TOOLS["get_go_term"][1]
        monkeypatch.setitem(chat_tools.TOOLS, "get_go_term", (lambda db, **kw: calls.append(kw) or {"n": 1}, spec))
        chat_tools.run_tool(None, "get_go_term", {"goid": "GO:0044010"})
        chat_tools.run_tool(None, "get_go_term", {"goid": "go:0044010"})
        assert len(calls) == 1

    def test_failed_lookups_are_not_cached(self, monkeypatch):
        calls = []

        def flaky(db, **kw):
            calls.append(kw)
            raise RuntimeError("database down")

        spec = chat_tools.TOOLS["get_go_term"][1]
        monkeypatch.setitem(chat_tools.TOOLS, "get_go_term", (flaky, spec))
        chat_tools.run_tool(None, "get_go_term", {"goid": "GO:1"})
        chat_tools.run_tool(None, "get_go_term", {"goid": "GO:1"})
        assert len(calls) == 2


class TestNewLookups:
    def test_tool_names_in_replies_become_plain_words(self):
        reply = chat_service._clean_reply("Use the `get_go_annotations` tool, then get_orthologs.", set())
        assert reply == "Use the GO annotations, then the orthologs."
        assert set(chat_service.TOOL_WORDS) == set(chat_tools.TOOLS)

    def test_pangenome_studies_filtered_by_species(self, monkeypatch):
        studies = {"studies": [
            {"study_id": "ryan2025", "section": "pangenome", "species": "Candida parapsilosis",
             "isolate_count": 376, "counts": {"genes": 5914, "core": 5846, "duplicated": None}},
            {"study_id": "xu2025", "section": "pangenome", "species": "Candida auris", "counts": {}},
            {"study_id": "bergin2024", "section": "strain_variation", "species": "Candida parapsilosis",
             "counts": {}},
        ]}
        monkeypatch.setattr(chat_tools.pangenome_service, "list_studies", lambda db: studies)
        out = chat_tools.get_pangenome_studies(None, "C. parapsilosis")["studies"]
        assert [s["link"] for s in out] == ["/pangenome/ryan2025", "/strain-variation/bergin2024"]
        assert out[0]["summary"].startswith("Candida parapsilosis (376 isolates) pangenome: 5,914 genes in total")

    def test_pangenome_summaries_keep_each_study_definition(self, monkeypatch):
        cite = "Wang Q et al. (2025) Genome analysis. Emerg Microbes Infect 14(1):2595789"
        studies = {"studies": [
            {"study_id": "wang2025", "section": "pangenome", "species": "Candida glabrata", "isolate_count": 109,
             "reference_strain": "CBS138", "citation": cite,
             "core_definition": "present in at least 103 of 109 isolates",
             "counts": {"genes": 6770, "core": 4803, "accessory": 1967, "not_in_reference": 1896,
                        "isolates_listed": 109}},
            {"study_id": "wang2025_cnv", "section": "strain_variation", "species": "Candida glabrata",
             "isolate_count": 109, "reference_strain": "CBS138", "citation": cite,
             "core_definition": "present in all 109 isolates",
             "counts": {"genes": 274, "core": 99, "accessory": 175, "duplicated": 274}},
            {"study_id": "ryan2025_stops", "section": "strain_variation", "species": "Candida parapsilosis",
             "isolate_count": 372, "reference_strain": "CDC317", "citation": "Ryan AP et al. (2025) Small.",
             "counts": {"genes": 727, "core": 727, "with_stop_codons": 727}},
        ]}
        monkeypatch.setattr(chat_tools.pangenome_service, "list_studies", lambda db: studies)
        out = chat_tools.get_pangenome_studies(None)
        pan, cnv, stops = out["studies"]
        assert pan["summary"] == (
            "Candida glabrata (Wang et al. 2025, 109 isolates) pangenome: 6,770 genes in total; 4,803 core genes, "
            "defined as present in at least 103 of 109 isolates; 1,967 accessory genes; 1,896 genes not in the "
            "CBS138 reference genome.")
        assert set(pan) == {"summary", "title", "link"}
        assert "274 are duplicated in at least one isolate" in cnv["summary"]
        assert "99 meet the study's presence rule (present in all 109 isolates)" in cnv["summary"]
        assert stops["summary"] == ("Candida parapsilosis (Ryan et al. 2025, 372 isolates) strain variation: "
                                    "727 CDC317 genes have a premature stop codon in at least one isolate.")
        assert "percentages" in out["note"]

    def test_pangenome_species_without_studies(self, monkeypatch):
        studies = {"studies": [{"study_id": "xu2025", "section": "pangenome", "species": "Candida auris",
                                "counts": {}}]}
        monkeypatch.setattr(chat_tools.pangenome_service, "list_studies", lambda db: studies)
        out = chat_tools.get_pangenome_studies(None, "albicans")
        assert out["studies"] == []
        assert out["message"] == ("CGD has no pangenome or strain-variation study for albicans. "
                                  "Species with studies: Candida auris.")

    def test_genome_versions_keep_sequence_releases(self, monkeypatch):
        config = {"seq_sources": [{"seq_source": "C_albicans_SC5314"}, {"seq_source": "C_auris_B8441"}]}
        versions = [{"genome_version": f"s02-m01-r{n:02d}", "date_created": "2026-01-01"} for n in range(12, 0, -1)]
        versions.append({"genome_version": "s01-m01-r01", "date_created": "2019-08-20", "description": "Initial"})
        seen = {}

        def history(db, seq_source, page, page_size):
            seen["source"] = seq_source
            return {"strain_display_name": "Candida auris B8441", "total_count": len(versions), "versions": versions}

        monkeypatch.setattr(chat_tools.genome_version_service, "get_genome_version_config", lambda db: config)
        monkeypatch.setattr(chat_tools.genome_version_service, "get_genome_version_history", history)
        out = chat_tools.get_genome_versions(None, "C. auris", limit=3)
        assert seen["source"] == "C_auris_B8441"
        assert [v["version"] for v in out["latest"]] == ["s02-m01-r12", "s02-m01-r11", "s02-m01-r10"]
        assert [v["version"] for v in out["earlier_sequence_releases"]] == ["s02-m01-r01", "s01-m01-r01"]
        assert "error" in chat_tools.get_genome_versions(None, "pombe")


def test_internal_citation_codes_are_removed():
    text = ("Core genes are defined per study【functions.get_pangenome_studies†0】. "
            "See CAP1【/locus/B9J08_005344】 and 【4†L1-L3】.")
    assert chat_service._clean_reply(text, {"/locus/B9J08_005344"}) == (
        "Core genes are defined per study. See CAP1 ([B9J08_005344](/locus/B9J08_005344)) and.")
