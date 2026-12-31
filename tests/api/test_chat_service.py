"""
Tests for the chat assistant loop (chat_service) and its lookup helpers
(chat_tools), with the model replaced by scripted replies.
"""
import json
import re
from collections import namedtuple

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

    def fake_call(messages, tools, tool_choice=None):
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
        monkeypatch.setattr(chat_tools, "run_tool_with_tables",
                            lambda db, name, args: (json.dumps({"gene_name": "ALS3", "link": "/locus/CR_07070C_A"}),
                                                    []))
        seen = scripted_model(monkeypatch, [
            {"content": "", "tool_calls": [tool_call("get_gene", {"gene": "ALS3"})]},
            {"content": "<think>plan</think>ALS3 is an adhesin [ALS3](/locus/CR_07070C_A)."},
        ])
        result = chat_service.chat(None, ask("What is ALS3?"))
        assert result.reply == "ALS3 is an adhesin [ALS3](/locus/CR_07070C_A)."
        # The gene summary brings the gene's GO lookup
        assert [(t.name, t.arguments) for t in result.tools_used] == [
            ("get_gene", {"gene": "ALS3"}), ("get_go_annotations", {"gene": "ALS3"})]
        tool_message = seen[1][-2]
        assert tool_message["role"] == "tool" and tool_message["tool_call_id"] == "c1"

    def test_links_no_lookup_returned_are_unlinked(self, enabled, monkeypatch):
        monkeypatch.setattr(chat_tools, "run_tool_with_tables",
                            lambda db, name, args: (json.dumps({"link": "/locus/ALS3"}), []))
        scripted_model(monkeypatch, [
            {"content": "", "tool_calls": [tool_call("get_gene", {"gene": "ALS3"})]},
            {"content": "See [ALS3](/locus/ALS3) and [search](/search?query=x) or [PubMed](https://x.org/1)."},
        ])
        reply = chat_service.chat(None, ask("ALS3?")).reply
        assert reply == "See [ALS3](/locus/ALS3) and search or PubMed."

    def test_stops_after_max_rounds_and_asks_for_answer(self, enabled, monkeypatch):
        monkeypatch.setattr(chat_tools, "run_tool_with_tables", lambda db, name, args: ("{}", []))
        looping = {"content": "", "tool_calls": [tool_call("search_cgd", {"query": "x"})]}
        replies = [looping] * chat_service.MAX_TOOL_ROUNDS + [{"content": "Done."}]
        seen, choices = [], []

        def fake_call(messages, tools, tool_choice=None):
            seen.append(list(messages))
            choices.append((bool(tools), tool_choice))
            return replies.pop(0)

        monkeypatch.setattr(chat_service, "_call_model", fake_call)
        result = chat_service.chat(None, ask("x"))
        assert result.reply == "Done."
        assert len(result.tools_used) == chat_service.MAX_TOOL_ROUNDS
        assert seen[-1][-1]["content"].startswith("Answer now")
        # The last call forbids lookups (Bedrock's gpt-oss makes one anyway when the tool list is just left out)
        assert choices[-1] == (True, "none")

    def test_only_recent_history_is_sent(self, enabled, monkeypatch):
        seen = scripted_model(monkeypatch, [{"content": "ok"}, {"content": "ok"}])
        history = [ChatMessage(role="user" if i % 2 == 0 else "assistant", content=f"m{i}") for i in range(15)]
        chat_service.chat(None, history)
        sent = seen[0]
        assert sent[0]["role"] == "system"
        assert [m["content"] for m in sent[1:]] == [f"m{i}" for i in range(15 - chat_service.MAX_HISTORY_MESSAGES, 15)]

    def test_an_answer_without_lookups_gets_one_required_lookup(self, enabled, monkeypatch):
        monkeypatch.setattr(chat_tools, "run_tool_with_tables",
                            lambda db, name, args: (json.dumps({"link": "/go/GO:0030448"}), []))
        choices = []

        def fake_call(messages, tools, tool_choice=None):
            choices.append(tool_choice)
            return [{"content": "From the earlier reply: 112 genes."},
                    {"content": "", "tool_calls": [tool_call("genes_with_go_term", {"goid": "GO:0030448"})]},
                    {"content": "Annotated genes: [GO:0030448](/go/GO:0030448)."}][len(choices) - 1]

        monkeypatch.setattr(chat_service, "_call_model", fake_call)
        history = [ChatMessage(role="user", content="Hyphal growth genes?"),
                   ChatMessage(role="assistant", content="112 genes."),
                   ChatMessage(role="user", content="Hyphal growth genes?")]
        result = chat_service.chat(None, history)
        assert result.reply == "Annotated genes: [GO:0030448](/go/GO:0030448)."
        assert choices == [None, "required", None]
        assert [t.name for t in result.tools_used] == ["genes_with_go_term"]

    def test_the_first_answer_stays_when_the_required_lookup_fails(self, enabled, monkeypatch):
        def fake_call(messages, tools, tool_choice=None):
            if tool_choice == "required":  # Groq refuses a reply without a lookup with an error
                raise chat_service.ChatUnavailable("no tool called")
            return {"content": "Hello."}

        monkeypatch.setattr(chat_service, "_call_model", fake_call)
        assert chat_service.chat(None, ask("What is CGD?")).reply == "Hello."

    def test_the_off_topic_reply_needs_no_lookup(self, enabled, monkeypatch):
        seen = scripted_model(monkeypatch, [{"content": chat_service.OFF_TOPIC_REPLY}])
        assert chat_service.chat(None, ask("Write a poem")).reply == chat_service.OFF_TOPIC_REPLY
        assert len(seen) == 1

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
        with pytest.raises(chat_service.ModelBusy) as busy:
            chat_service._call_model([], None)
        assert busy.value.retry_after == 120

    def test_busy_reply_tells_the_page_when_to_retry(self, monkeypatch):
        from cgd.api.routers import chat_router
        from cgd.schemas.chat_schema import ChatRequest

        def busy(db, messages):
            raise chat_service.ModelBusy("busy", 29.2)
        monkeypatch.setattr(chat_service, "chat", busy)
        request = type("Req", (), {"headers": {}, "client": None})()
        resp = chat_router.chat(ChatRequest(messages=ask("x")), request, None)
        assert resp.status_code == 429 and resp.headers["retry-after"] == "30"
        assert json.loads(resp.body) == {"detail": "busy", "retry_after": 30}


class TestEmptyAnswer:
    def test_empty_final_message_after_lookups_asks_for_the_answer(self, enabled, monkeypatch):
        monkeypatch.setattr(chat_tools, "run_tool_with_tables", lambda db, name, args: ("{}", []))
        seen = scripted_model(monkeypatch, [
            {"content": "", "tool_calls": [tool_call("get_gene", {"gene": "ALS3"})]},
            {"content": "<think>only reasoning</think>"},
            {"content": "ALS3 is an adhesin."},
        ])
        assert chat_service.chat(None, ask("ALS3?")).reply == "ALS3 is an adhesin."
        assert seen[-1][-1]["content"] == chat_service.FINAL_ANSWER_REQUEST

    def test_empty_reply_without_lookups_is_not_cached(self, enabled, monkeypatch):
        seen = scripted_model(monkeypatch, [{"content": ""}, {"content": ""},
                                            {"content": "Hello."}, {"content": "Hello."}])
        assert chat_service.chat(None, ask("What is CGD?")).reply == chat_service.NO_ANSWER
        assert len(seen) == 2
        assert chat_service.chat(None, ask("What is CGD?")).reply == "Hello."


class TestHistory:
    def test_long_earlier_answers_are_shortened(self, enabled, monkeypatch):
        seen = scripted_model(monkeypatch, [{"content": "Fine."}, {"content": "Fine."}])
        long_reply = "word " * 600
        history = [ChatMessage(role="user", content=f"q{i}") if i % 2 == 0
                   else ChatMessage(role="assistant", content=long_reply) for i in range(9)]
        chat_service.chat(None, history)
        sent = seen[0][1:]
        assert len(sent) == chat_service.MAX_HISTORY_MESSAGES and sent[-1]["content"] == "q8"
        replies = [m["content"] for m in sent if m["role"] == "assistant"]
        assert all(len(r) <= chat_service.MAX_HISTORY_REPLY_CHARS + 2 and r.endswith(" …") for r in replies)
        assert chat_service._shorten_reply("short answer") == "short answer"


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
        seen = scripted_model(monkeypatch, [{"content": "First answer."}] * 2)
        first = chat_service.chat(None, ask("What is ALS3?"))
        again = chat_service.chat(None, ask("  what is ALS3 "))
        assert (first.reply, first.cached) == ("First answer.", False)
        assert (again.reply, again.cached) == ("First answer.", True)
        assert len(seen) == 2

    def test_follow_up_questions_are_not_cached(self, enabled, monkeypatch):
        seen = scripted_model(monkeypatch, [{"content": "a"}] * 2 + [{"content": "b"}] * 2)
        history = [ChatMessage(role="user", content="What is ALS3?"),
                   ChatMessage(role="assistant", content="An adhesin."),
                   ChatMessage(role="user", content="And its orthologs?")]
        chat_service.chat(None, history)
        chat_service.chat(None, history)
        assert len(seen) == 4

    def test_cache_can_be_turned_off(self, enabled, monkeypatch):
        monkeypatch.setattr(chat_service.settings, "chat_cache_seconds", 0)
        seen = scripted_model(monkeypatch, [{"content": "a"}] * 2 + [{"content": "b"}] * 2)
        chat_service.chat(None, ask("What is ALS3?"))
        assert chat_service.chat(None, ask("What is ALS3?")).reply == "b"
        assert len(seen) == 4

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


class TestGeneTables:
    @pytest.fixture
    def details(self, monkeypatch):
        def lookup(db, organism_no, names):
            return {n.upper(): (n, f"GENE{i}", f"Description {i}") for i, n in enumerate(sorted(names))}
        monkeypatch.setattr(chat_tools, "_gene_details", lookup)

    def test_table_rows_get_descriptions_links_and_a_workbench_link(self, details):
        genes = [{"feature_name": f"C1_0{i}W_A", "role": "activator"} for i in range(6)]
        genes.append({"feature_name": None, "gene": "Hap43", "role": "repressor"})
        table = chat_tools._gene_table(None, "Regulators", "Candida albicans SC5314", genes, [("role", "Regulation")])
        assert table["total"] == 7
        assert table["rows"][0] == {"gene": "GENE0", "systematic_name": "C1_00W_A", "description": "Description 0",
                                    "link": "/locus/C1_00W_A", "role": "activator"}
        assert table["rows"][-1] == {"gene": "Hap43", "systematic_name": None, "description": "", "link": None,
                                     "role": "repressor"}
        assert [c["header"] for c in table["columns"]] == ["Gene", "Systematic name", "Description", "Regulation"]
        assert table["workbench"] == ("/gene-list-workbench?genes=C1_00W_A,C1_01W_A,C1_02W_A,C1_03W_A,C1_04W_A,"
                                      "C1_05W_A&organism=3")

    def test_long_lists_are_cut_and_skip_the_url_workbench_link(self, details, monkeypatch):
        monkeypatch.setattr(chat_tools, "MAX_TABLE_ROWS", 10)
        count = chat_tools.MAX_WORKBENCH_URL_GENES + 1
        genes = [{"feature_name": f"G{i}", "description": "given"} for i in range(count)]
        table = chat_tools._gene_table(None, "Many", "Candida auris B8441", genes)
        assert table["total"] == chat_tools.MAX_WORKBENCH_URL_GENES + 1 and len(table["rows"]) == 10
        assert table["rows"][0]["description"] == "given"
        assert table["workbench"] is None

    def test_regulation_makes_regulator_and_target_tables(self, details, monkeypatch):
        def tf(i):
            return {"feature_name": f"TF{i}", "display_name": f"TF{i}"}
        regulators = [{"tf": tf(i), "documented": True, "activator": True, "repressor": i == 0,
                       "binding_evidence": True, "expression_evidence": False, "reference_count": 9 - i}
                      for i in range(6)]
        regulators.append({"tf": tf(9), "documented": False, "potential": True})
        targets = [{"gene": tf(i), "documented": True, "repressed": True, "expression": True} for i in range(3)]
        data = {"results": {"Candida albicans SC5314": {
            "has_data": True, "regulators": regulators, "tf_targets": {"targets": targets}}}}
        monkeypatch.setattr(chat_tools.regulation_service, "get_regulation_details", lambda db, gene: data)
        result = chat_tools.get_regulation(None, "efg1")
        regs, tgts = result.pop("_tables")
        assert regs["title"] == "Transcription factors that regulate EFG1" and regs["total"] == 6
        assert regs["rows"][0]["role"] == "activator and repressor" and regs["rows"][0]["evidence"] == "DNA binding"
        assert tgts["total"] == 3 and tgts["rows"][0]["role"] == "repressed"
        assert tgts["workbench"] == "/gene-list-workbench?regulator=EFG1&organism=3"
        assert result["note"] == chat_tools.TABLE_NOTE and list(result)[0] == "note"
        org = result["Candida albicans SC5314"]
        assert org["documented_regulator_count"] == 6 and org["predicted_only_regulator_count"] == 1
        assert org["documented_target_count"] == 3
        assert org["opening"] == ("In *Candida albicans*, CGD documents 6 transcription factors that regulate EFG1; "
                                  "1 more is only predicted from binding motifs and not in this list.")
        assert regs["columns"][-1]["header"] == "Papers"

    def test_model_sees_only_a_few_genes_of_a_table(self):
        assert chat_tools._for_model(list(range(60)), 25) == list(range(chat_tools.TABLE_MODEL_ROWS))
        assert chat_tools._for_model([1, 2, 3], 25) == [1, 2, 3]

    def test_run_tool_keeps_tables_out_of_the_model_text(self, monkeypatch):
        table = {"title": "T", "total": 9, "rows": []}
        monkeypatch.setitem(chat_tools.TOOLS, "get_go_term",
                            (lambda db, goid: {"goid": goid, "_tables": [table]}, chat_tools.TOOLS["get_go_term"][1]))
        text, tables = chat_tools.run_tool_with_tables(None, "get_go_term", {"goid": "GO:1"})
        assert "_tables" not in text and tables == [table]
        assert chat_tools.run_tool_with_tables(None, "get_go_term", {"goid": "GO:1"}) == (text, tables)


class TestAnswerTables:
    def table(self, title, total):
        rows = [{"gene": f"TF{i}", "systematic_name": f"C1_0{i}", "description": "", "link": f"/locus/C1_0{i}"}
                for i in range(total)]
        return {"title": title, "organism": "Candida albicans SC5314", "total": total,
                "columns": [{"field": "gene", "header": "Gene"}], "rows": rows, "workbench": None}

    def test_tables_reach_the_page_and_bold_genes_become_links(self, enabled, monkeypatch):
        big, small = self.table("Regulators of EFG1", 6), self.table("Genes regulated by EFG1", 2)
        results = {"get_regulation": ('{"regulation_page": "/locus/EFG1?tab=regulation"}', [big, small])}
        monkeypatch.setattr(chat_tools, "run_tool_with_tables", lambda db, name, args: results[name])
        scripted_model(monkeypatch, [
            {"content": "", "tool_calls": [tool_call("get_regulation", {"gene": "EFG1"}),
                                           tool_call("get_regulation", {"gene": "EFG1"}, "c2")]},
            {"content": "Regulators include **TF0** and **TF1**; **EFG1** itself.\n"
                        "Source: /locus/EFG1?tab=regulation."},
        ])
        result = chat_service.chat(None, ask("Which TFs regulate EFG1?"))
        assert [t.title for t in result.tables] == ["Regulators of EFG1"]
        # EFG1 is in no table, so it stays text (its mid-sentence bold goes with the emphasis tidy)
        # the model's "Source:" line goes too: the answer's Sources line gives it
        assert result.reply == "Regulators include [TF0](/locus/C1_00) and [TF1](/locus/C1_01); EFG1 itself."

    def test_unknown_paths_stay_plain_text(self):
        assert chat_service._clean_reply("See /locus/MADEUP.", set()) == "See /locus/MADEUP."


class TestReferenceLabels:
    RESULT = json.dumps({"Candida albicans SC5314": {
        "description_references": [{"label": "Hoyer et al. 1998, PMID 9644209", "link": "/reference/CAL0080716"}],
        "recent_papers": [{"citation": "Nobile CJ, et al. (2012) A recently evolved network. Cell", "pmid": 22265407,
                           "link": "/reference/CAL0000143925"}]}})

    def clean(self, text):
        refs = chat_service._reference_records(self.RESULT)
        links = set(chat_service.TOOL_LINK_RE.findall(self.RESULT))
        return chat_service._clean_reply(text, links, None, refs)

    def test_labels_agreeing_with_cgd_are_kept(self):
        text = ("Cited: [Hoyer et al. 1998](/reference/CAL0080716), [PMID 22265407](/reference/CAL0000143925) "
                "and [the 2012 biofilm paper](/reference/CAL0000143925).")
        assert self.clean(text) == text

    def test_a_wrong_pmid_year_or_author_shows_cgds_label(self):
        assert self.clean("[Hoyer et al. 1998, PMID 9765564](/reference/CAL0080716)") == (
            "[Hoyer et al. 1998, PMID 9644209](/reference/CAL0080716)")
        assert self.clean("[Nobile et al. 2011](/reference/CAL0000143925)") == (
            "[Nobile et al. 2012, PMID 22265407](/reference/CAL0000143925)")
        assert self.clean("[Hoyer et al. 2012](/reference/CAL0000143925)") == (
            "[Nobile et al. 2012, PMID 22265407](/reference/CAL0000143925)")

    def test_a_paper_named_without_its_link_gets_it(self):
        assert self.clean("Cites: **Nobile et al. 2012, PMID 22265407** and Hoyer et al. 1998, PMID 9644209.") == (
            "Cites: [Nobile et al. 2012, PMID 22265407](/reference/CAL0000143925) and "
            "[Hoyer et al. 1998, PMID 9644209](/reference/CAL0080716).")


class TestMainGoProcesses:
    def test_three_best_supported_terms_without_their_ancestors(self, monkeypatch):
        monkeypatch.setattr(chat_tools, "_go_ancestors", lambda db, goids: {"GO:0007155"})
        processes = [{"goid": f"GO:{n:07d}", "term": name, "link": f"/go/GO:{n:07d}"} for n, name in [
            (7155, "cell adhesion"), (44406, "adhesion of symbiont to host"), (98609, "cell-cell adhesion"),
            (44010, "single-species biofilm formation"), (90605, "submerged biofilm formation")]]
        assert chat_tools._main_go_processes(None, processes) == (
            "**Main GO processes:** [adhesion of symbiont to host](/go/GO:0044406), "
            "[cell-cell adhesion](/go/GO:0098609), [single-species biofilm formation](/go/GO:0044010).")

    def test_the_models_line_is_replaced_by_the_lookups(self):
        line = "**Main GO processes:** [cell-cell adhesion](/go/GO:0098609)."
        text = "ALS3 is an adhesin.\n\n**Main GO processes**: [cell adhesion](/go/GO:0007155), [x](/go/GO:1).\n\nEnd."
        out = chat_service._clean_reply(text, {"/go/GO:0098609", "/go/GO:0007155"}, None, None, {line})
        assert out == f"ALS3 is an adhesin.\n\n{line}\n\nEnd."


def test_dashes_and_non_breaking_characters_become_plain():
    text = "EFG1 \u2014 activator; single\u2011species biofilm; C.\u202falbicans; 1\u20133 genes"
    assert chat_service._clean_reply(text, set()) == "EFG1 - activator; single-species biofilm; C. albicans; 1-3 genes"


class TestSources:
    def locus(self):
        cited = [{"citation": f"Author{i} A et al. ({2000 + i}) Title", "pubmed": 100 + i, "dbxref_id": f"CAL{i}",
                  "year": 2000 + i} for i in range(1, 6)]
        return {"feature_name": "CR_07070C_A", "gene_name": "ALS3", "assembly_21_identifier": "orf19.1816",
                "headline": "Adhesin", "cited_references": cited,
                "headline_with_refs": 'Adhesin (<a href="#ref1">1</a>, <a href="#ref3">3</a>, <a href="#ref5">5</a>, '
                                      '<a href="#ref3">3</a>, <a href="#ref9">9</a>)'}

    def test_gene_summary_gives_orf19_name_and_newest_description_references(self, monkeypatch):
        monkeypatch.setattr(chat_tools.locus_service, "get_locus_by_organism",
                            lambda db, gene: {"results": {"Candida albicans SC5314": self.locus()}})
        out = chat_tools.get_gene(None, "ALS3")["Candida albicans SC5314"]
        assert out["orf19_name"] == "orf19.1816"
        assert out["description_reference_count"] == 3
        assert out["description_references"][0] == {"label": "Author5 et al. 2005, PMID 105", "link": "/reference/CAL5"}
        # Newest, oldest, then the rest newest first
        links = [r["link"] for r in out["description_references"]]
        assert links == ["/reference/CAL5", "/reference/CAL1", "/reference/CAL3"]
        assert out["literature_page"] == "/locus/CR_07070C_A?tab=literature"

    def test_oldest_description_reference_is_the_first_cited_of_its_year(self, monkeypatch):
        locus = self.locus()
        for r in locus["cited_references"][:3]:
            r["year"] = 1998
        monkeypatch.setattr(chat_tools.locus_service, "get_locus_by_organism",
                            lambda db, gene: {"results": {"Candida albicans SC5314": locus}})
        out = chat_tools.get_gene(None, "ALS3")["Candida albicans SC5314"]
        assert [r["link"] for r in out["description_references"]] == ["/reference/CAL5", "/reference/CAL1",
                                                                      "/reference/CAL3"]

    def test_gene_sources_link_the_locus_page_tabs(self):
        result = json.dumps({"Candida albicans SC5314": {
            "gene_name": "ALS3", "link": "/locus/CR_07070C_A", "description_reference_count": 3,
            "literature_page": "/locus/CR_07070C_A?tab=literature"}})
        assert chat_tools.sources("get_gene", {"gene": "als3"}, result) == [
            {"label": "ALS3 gene summary", "link": "/locus/CR_07070C_A"},
            {"label": "ALS3 description references (3 papers)", "link": "/locus/CR_07070C_A?tab=literature"},
        ]

    def test_reference_counts_and_species_when_several(self):
        result = json.dumps({
            "Candida albicans SC5314": {"reference_count": 1234, "literature_page": "/locus/ALS3?tab=literature"},
            "Candida auris B8441": {"reference_count": 2, "literature_page": "/locus/ALS3?tab=literature"},
        })
        labels = [s["label"] for s in chat_tools.sources("get_references", {"gene": "ALS3"}, result)]
        assert labels == ["C. albicans ALS3 references (1,234 papers)", "C. auris ALS3 references (2 papers)"]

    def test_searches_failures_and_cut_results(self):
        assert chat_tools.sources("find_genes", {"keywords": "biofilm"}, "{}") == [
            {"label": "gene description search: biofilm", "link": None}]
        assert chat_tools.sources("get_gene", {"gene": "X"}, json.dumps({"found": False, "message": "No"})) == []
        cut = '{"Candida albicans SC5314": {"go_page": "/locus/ALS3?tab=go", "biological_process": [..." [truncated]'
        assert chat_tools.sources("get_go_annotations", {"gene": "als3"}, cut) == [
            {"label": "ALS3 GO annotations", "link": "/locus/ALS3?tab=go"}]

    def test_answer_carries_sources_once_each(self, enabled, monkeypatch):
        result = json.dumps({"Candida albicans SC5314": {"go_page": "/locus/ALS3?tab=go"}})
        monkeypatch.setattr(chat_tools, "run_tool_with_tables", lambda db, name, args: (result, []))
        scripted_model(monkeypatch, [
            {"content": "", "tool_calls": [tool_call("get_go_annotations", {"gene": "ALS3"}),
                                           tool_call("get_go_annotations", {"gene": "ALS3"}, "c2")]},
            {"content": "ALS3 is an adhesin."},
        ])
        sources = chat_service.chat(None, ask("ALS3 GO?")).sources
        assert [(s.label, s.link) for s in sources] == [("ALS3 GO annotations", "/locus/ALS3?tab=go")]

    def test_go_terms_best_supported_first(self, monkeypatch):
        def ann(goid, refs):
            return {"term": {"goid": goid, "display_name": goid, "aspect": "P"}, "evidence": {"code": "IMP"},
                    "references": [{}] * refs}
        details = {"annotations": [ann("GO:1", 1), ann("GO:2", 4), ann("GO:3", 2)]}
        monkeypatch.setattr(chat_tools.locus_service, "get_locus_go_details",
                            lambda db, gene: {"results": {"Candida albicans SC5314": details}})
        out = chat_tools.get_go_annotations(None, "ALS3")["Candida albicans SC5314"]
        assert [t["goid"] for t in out["biological_process"]] == ["GO:2", "GO:3", "GO:1"]


def test_a_gene_in_several_species_gets_one_main_go_line(monkeypatch):
    def ann(goid):
        return {"term": {"goid": goid, "display_name": goid, "aspect": "P"}, "evidence": {"code": "IMP"},
                "references": [{}]}
    details = {"annotations": [ann("GO:1")]}
    monkeypatch.setattr(chat_tools.locus_service, "get_locus_go_details", lambda db, gene: {"results": {
        "Candida glabrata CBS138": details, "Candida albicans SC5314": details, "Candida auris B8441": details}})
    out = chat_tools.get_go_annotations(None, "ERG11")
    assert [org for org, v in out.items() if "main_go_processes" in v] == ["Candida albicans SC5314"]


def test_the_main_go_line_replaces_the_model_prose_version():
    line = "**Main GO processes:** [cell growth mode switching](/go/GO:0036187)."
    reply = ("ERG11 is a Verified ORF.\n\nIt is annotated to the biological processes cellular response to "
             "xenobiotic stimulus and endosome organization.\n\nCGD's description cites: Kelly et al. 1995.")
    assert chat_service._clean_reply(reply, {"/go/GO:0036187"}, main_go={line}) == (
        f"ERG11 is a Verified ORF.\n\n{line}\n\nCGD's description cites: Kelly et al. 1995.")


def test_a_one_paragraph_gene_answer_keeps_its_text_around_the_main_go_line():
    line = "**Main GO processes:** [cell growth mode switching](/go/GO:0036187)."
    reply = ("ERG11 (C5_00660C_A) is a Verified ORF. Its protein, Erg11, is a lanosterol 14-alpha-demethylase. It is "
             "annotated to the biological processes cellular response to xenobiotic stimulus and endosome "
             "organization. Its molecular functions include heme binding. CGD's description cites: Kelly et al. "
             "1995, PMID 7864896.")
    assert chat_service._clean_reply(reply, {"/go/GO:0036187"}, main_go={line}) == (
        "ERG11 (C5_00660C_A) is a Verified ORF. Its protein, Erg11, is a lanosterol 14-alpha-demethylase. Its "
        f"molecular functions include heme binding.\n\n{line}\n\nCGD's description cites: Kelly et al. 1995, "
        "PMID 7864896.")


def test_systematic_names_no_lookup_gave_go():
    known = {"cr_07070c_a", "orf19.1816"}
    reply = ("ALS3 (CR_07070C_A, orf19.1816) is an adhesin. Enter a name (e.g., orf19.xxx) to get the ortholog, "
             "e.g., CDC28 (orf19.1234); ERG11 (C5_00660C_A, orf19.922) too. See [ALS3](/locus/CR_07070C_A).")
    assert chat_service._drop_unknown_ids(reply, known) == (
        "ALS3 (CR_07070C_A, orf19.1816) is an adhesin. Enter a name to get the ortholog, e.g., CDC28; ERG11 too. "
        "See [ALS3](/locus/CR_07070C_A).")


def test_lookup_ids_survive_the_id_check(enabled, monkeypatch):
    monkeypatch.setattr(chat_tools, "run_tool_with_tables", lambda db, name, args: (
        json.dumps({"gene_name": "ALS3", "feature_name": "CR_07070C_A", "aliases": ["orf19.1816"],
                    "link": "/locus/CR_07070C_A"}), []))
    scripted_model(monkeypatch, [
        {"content": "", "tool_calls": [tool_call("get_gene", {"gene": "ALS3"})]},
        {"content": "ALS3 (CR_07070C_A, orf19.1816) binds ALS9 (orf19.5742)."},
    ])
    assert chat_service.chat(None, ask("ALS3?")).reply == "ALS3 (CR_07070C_A, orf19.1816) binds ALS9."


def test_an_empty_final_answer_is_asked_for_once_more(enabled, monkeypatch):
    monkeypatch.setattr(chat_tools, "run_tool_with_tables", lambda db, name, args: ("{}", []))
    looping = {"content": "", "tool_calls": [tool_call("search_cgd", {"query": "x"})]}
    seen = scripted_model(monkeypatch, [looping] * chat_service.MAX_TOOL_ROUNDS + [looping, {"content": "Done."}])
    assert chat_service.chat(None, ask("x")).reply == "Done."
    assert len(seen) == chat_service.MAX_TOOL_ROUNDS + 2


def test_a_repeated_link_in_brackets_goes():
    links = {"/reference/CAL1", "/reference/CAL2"}
    reply = ("CGD's description cites: [Lin et al. 2013, PMID 1](/reference/CAL1) ([Lin et al. 2013, PMID 1]"
             "(/reference/CAL1)) and [Stoldt et al. 1997, PMID 2](/reference/CAL2) ([CAL2](/reference/CAL2)).")
    assert chat_service._clean_reply(reply, links) == (
        "CGD's description cites: [Lin et al. 2013, PMID 1](/reference/CAL1) and [Stoldt et al. 1997, PMID 2]"
        "(/reference/CAL2).")


def test_a_model_restatement_of_the_composition_goes():
    opening = ("*Candida albicans* has 702 genes annotated to the GO process [filamentous growth (GO:0030447)]"
               '(/go/GO:0030447). In 181 of them, the CGD description mentions "filamentous"; 700 have mutant '
               "evidence (IMP or IGI).")
    reply = (f"{opening} In 181 of them the CGD description explicitly mentions \u201cfilamentous,\u201d and 700 have "
             "mutant-phenotype evidence (IMP or IGI). Examples:\n- **TUP1** - corepressor.")
    head = chat_service._tidy_list_answer(reply, {opening}).split("\n")[0]
    assert "explicitly" not in head and head.count("181") == 1


def test_description_cites_before_help_pages_becomes_see():
    links = {"/download", "/help/gene-list-workbench", "/reference/CAL1"}
    reply = ("Files are on the download page.\n\nCGD\u2019s description cites: [Download Data](/download) and "
             "[Gene List Workbench Help](/help/gene-list-workbench).")
    assert chat_service._clean_reply(reply, links) == (
        "Files are on the download page.\n\nSee: [Download Data](/download) and [Gene List Workbench Help]"
        "(/help/gene-list-workbench).\n\nOpen the tool: [Gene List Workbench](/gene-list-workbench).")
    prose = "Use the files. CGD's description of these resources cites the Orthologs download page."
    assert chat_service._clean_reply(prose, links) == "Use the files."
    papers = "ALS3 is an adhesin.\n\nCGD's description cites: [Hoyer et al. 1998, PMID 9](/reference/CAL1)."
    assert chat_service._clean_reply(papers, links) == papers


def test_a_row_of_bare_links_goes():
    links = {"/locus/C5_00660C_A", "/go/GO:0071466", "/go/GO:0008398", "/download"}
    reply = ("ERG11 is a lanosterol demethylase.\n\n[Download Data](/download)\n\n"
             "[ERG11](/locus/C5_00660C_A) | [GO:0071466](/go/GO:0071466) | [GO:0008398](/go/GO:0008398)")
    assert chat_service._clean_reply(reply, links) == (
        "ERG11 is a lanosterol demethylase.\n\n[Download Data](/download)")


def test_a_main_go_sentence_inside_a_paragraph_gives_way_to_the_server_line():
    line = "**Main GO processes:** [endosome organization](/go/GO:0007032)."
    reply = ("ERG11 is regulated by hypoxia. **Main GO processes:** cellular response to xenobiotic stimulus, cell "
             "growth mode switching, budding to filamentous, and endosome organization.\n\n"
             "CGD's description cites: Kelly et al. 1995.")
    assert chat_service._clean_reply(reply, {"/go/GO:0007032"}, main_go={line}) == (
        f"ERG11 is regulated by hypoxia.\n\n{line}\n\nCGD's description cites: Kelly et al. 1995.")


def test_real_cgd_pages_are_linked_with_their_titles(monkeypatch):
    monkeypatch.setattr(chat_tools, "site_pages", lambda: {"/ortholog-converter": "Ortholog Converter",
                                                           "/help/repeat-te": "Repeat and TE Annotations"})
    reply = ("Use the converter, downloadable as CSV/TSV(/ortholog-converter). C. dubliniensis is closest "
             "([repeat-te](/help/repeat-te)), see also [/help/repeat-te#species](/help/repeat-te#species) "
             "and (/made/up).")
    assert chat_service._clean_reply(reply, set()) == (
        "Use the converter, downloadable as CSV/TSV ([Ortholog Converter](/ortholog-converter)). C. dubliniensis "
        "is closest ([Repeat and TE Annotations](/help/repeat-te)), see also [Repeat and TE Annotations]"
        "(/help/repeat-te#species) and.")


def test_example_bullets_show_the_clauses_with_the_search_words():
    mdr1 = ("Plasma membrane MDR/MFS multidrug efflux pump; methotrexate is preferred substrate; overexpression in "
            "drug-resistant clinical isolates confers fluconazole resistance; repressed in young biofilms")
    assert chat_tools._matching_clauses(mdr1, ["fluconazole", "resist"], 160) == (
        "Plasma membrane MDR/MFS multidrug efflux pump; overexpression in drug-resistant clinical isolates confers "
        "fluconazole resistance")
    # No later clause with a search word: the usual clause-boundary cut
    assert chat_tools._matching_clauses("Catalase; role in virulence", ["fluconazole"], 160) == (
        "Catalase; role in virulence")


def test_links_with_spaces_around_the_path_are_repaired():
    reply = chat_service._clean_reply("GO: [cell adhesion]( /go/GO:0007155 ), [x]( /go/GO:1)", {"/go/GO:0007155"})
    assert reply == "GO: [cell adhesion](/go/GO:0007155), x"


def test_description_search_keywords_match_other_word_forms():
    assert [chat_tools._stem(w) for w in ("resistance", "resistant", "drug", "drugs", "adhesion", "biofilm")] == \
        ["resist", "resist", "drug", "drug", "adhes", "biofilm"]


class TestListAnswers:
    def table(self):
        rows = [{"gene": f"G{i}", "systematic_name": f"B9J08_00{i}", "description": "", "link": f"/locus/B9J08_00{i}"}
                for i in range(6)]
        return {"title": "Genes whose description mentions drug", "organism": "Candida auris B8441", "total": 6,
                "columns": [{"field": "gene", "header": "Gene"}], "rows": rows, "workbench": None}

    def answer(self, monkeypatch, tool, tables, reply):
        result = '{"link": "/reference/CAL1", "x": "/reference/CAL2"}'
        monkeypatch.setattr(chat_tools, "run_tool_with_tables", lambda db, name, args: (result, tables))
        scripted_model(monkeypatch, [
            {"content": "", "tool_calls": [tool_call(tool, {"keywords": "drug"})]},
            {"content": reply},
        ])
        return chat_service.chat(None, ask("Which genes?")).reply

    def test_gene_list_answers_drop_per_gene_citations(self, enabled, monkeypatch):
        reply = self.answer(monkeypatch, "find_genes", [self.table()],
                            "Examples include:\n- **G1** - a transporter. **CGD's description cites:** "
                            "[A et al. 2023, PMID 1](/reference/CAL1), [B et al. 2020, PMID 2](/reference/CAL2).\n"
                            "- **G2** - a kinase.\n\nCGD's description cites: [A et al. 2023, PMID 1](/reference/CAL1)")
        assert reply == ("Examples include:\n- [G1](/locus/B9J08_001) - a transporter.\n"
                         "- [G2](/locus/B9J08_002) - a kinase.")

    def test_single_gene_answers_keep_citations(self, enabled, monkeypatch):
        text = "ALS3 is an adhesin.\n\nCGD's description cites: [A et al. 2023, PMID 1](/reference/CAL1)."
        assert self.answer(monkeypatch, "get_gene", [], text) == text

    def test_description_search_gives_the_opening_sentence(self, monkeypatch):
        class Query:
            def __init__(self, rows, cols):
                self.rows, self.cols = rows, cols

            def filter(self, *args):
                return self

            def order_by(self, *args):
                return self

            def limit(self, n):
                return self

            def all(self):
                return self.rows

            def scalar(self):  # no GO term is named "drug resistance"
                return None if self.cols[0] is chat_tools.Go.goid else "Candida auris B8441"

        Row = namedtuple("Row", "feature_no feature_name gene_name headline")
        rows = [Row(1, "B9J08_001", "CAP1", "Putative transcription factor; drug response"),
                Row(2, "B9J08_002", "MDR1", "Efflux pump; increased in fluconazole-resistant isolates"),
                Row(3, "B9J08_003", "TAC1B", "Activator of drug-responsive genes; drug resistance mutations")]

        class DB:
            def query(self, *cols):
                return Query(rows, cols)

        monkeypatch.setattr(chat_tools, "_gene_table", lambda *a, **k: None)
        monkeypatch.setattr(chat_tools, "_paper_counts", lambda db, nos: {1: 3, 2: 40, 3: 25})
        out = chat_tools.find_genes(DB(), "drug resistance", "auris")
        assert out["opening"] == ("*Candida auris* has 3 genes whose CGD descriptions mention drug or resistance; "
                                  "1 mentions both.")
        # Both words before one word, then the most-studied
        assert [g["gene"] for g in out["genes"]] == ["TAC1B", "MDR1", "CAP1"]
        assert [g["papers"] for g in out["genes"]] == [25, 40, 3]

    def test_description_search_writes_linked_example_bullets(self, monkeypatch):
        class Query:
            def __init__(self, cols):
                self.cols = cols

            def filter(self, *args):
                return self

            def order_by(self, *args):
                return self

            def limit(self, n):
                return self

            def all(self):
                return rows

            def scalar(self):
                return None if self.cols[0] is chat_tools.Go.goid else "Candida auris B8441"

        Row = namedtuple("Row", "feature_no feature_name gene_name headline")
        rows = [Row(1, "B9J08_001", "CAP1", "Putative transcription factor; drug response"),
                Row(2, "B9J08_002", None, "Efflux pump; <i>drug</i> resistance"),
                Row(3, "B9J08_003", "TAC1B", "Activator of drug-responsive genes; drug resistance mutations"),
                Row(4, "B9J08_004", "CDR2", "Putative efflux transporter; drug transport")]

        class DB:
            def query(self, *cols):
                return Query(cols)

        monkeypatch.setattr(chat_tools, "_gene_table", lambda *a, **k: {"rows": [], "total": 4})
        monkeypatch.setattr(chat_tools, "_paper_counts", lambda db, nos: {1: 3, 2: 40, 3: 25, 4: 1})
        _, tables = chat_tools.run_tool_with_tables(DB(), "find_genes", {"keywords": "drug resistance",
                                                                         "organism": "auris"})
        table = tables[0]
        assert table["opening"] == ("*Candida auris* has 4 genes whose CGD descriptions mention drug or resistance; "
                                    "2 mention both.")
        assert table["examples_intro"].startswith("Examples, those matching the most words")
        assert table["examples"] == [
            "- [B9J08_002](/locus/B9J08_002) - Efflux pump; drug resistance",
            "- [TAC1B](/locus/B9J08_003) (B9J08_003) - Activator of drug-responsive genes; drug resistance mutations",
            "- [CAP1](/locus/B9J08_001) (B9J08_001) - Putative transcription factor; drug response"]

    def test_go_term_genes_are_ranked_described_and_opened(self, monkeypatch):
        class Query:
            def __init__(self, col):
                self.col = col

            def filter(self, *args):
                return self

            def scalar(self):
                return "P" if self.col is chat_tools.Go.go_aspect else "Candida albicans SC5314"

        class DB:
            def query(self, col):
                return Query(col)

        genes = [{"feature_no": 1, "feature_name": "C2_09390W_A", "gene_name": "ABG1"},
                 {"feature_no": 2, "feature_name": "CR_07070C_A", "gene_name": "ALS3"},
                 {"feature_no": 3, "feature_name": "C1_07230C_A", "gene_name": "EFG1"}]
        data = {"goid": "GO:0030448", "go_term": "hyphal growth", "term_count": 1, "genes": genes}
        # Without computational annotations ALS3 drops out: the opening gives the manually curated count
        monkeypatch.setattr(chat_tools.go_service, "get_go_term_genes", lambda db, goid, org, **k: (
            {**data, "genes": genes[:1] + genes[2:]} if k.get("include_computational") is False else data))
        monkeypatch.setattr(chat_tools, "_paper_counts", lambda db, nos: {1: 5, 2: 300, 3: 600})
        # Papers for the term itself rank first: ABG1 and EFG1 tie on them, so total papers break the tie
        monkeypatch.setattr(chat_tools, "_term_evidence", lambda db, goid, nos: {
            1: {"evidence": {"IMP"}, "qualifiers": set(), "papers": {11: 101, 12: None}},
            2: {"evidence": {"IDA"}, "qualifiers": {"contributes to"}, "papers": {13: 103}},
            3: {"evidence": {"IMP", "IGI"}, "qualifiers": set(), "papers": {14: 104, 15: 102}}})
        monkeypatch.setattr(chat_tools, "_gene_details", lambda db, org, names: {
            n.upper(): (n, None, f"<i>Description</i> of {n}") for n in names})
        tables = []
        monkeypatch.setattr(chat_tools, "_gene_table", lambda db, title, org, genes, columns, **k: tables.append(
            (title, genes[0], columns)))
        monkeypatch.setattr(chat_tools, "_organism_no", lambda org: 3)
        out = chat_tools.genes_with_go_term(DB(), "GO:0030448")
        assert out["opening"] == ("*Candida albicans* has 3 genes annotated to the GO process "
                                  "[hyphal growth (GO:0030448)](/go/GO:0030448), 2 of them manually curated. "
                                  "Of these, 2 have mutant evidence (IMP or IGI).")
        assert [g["gene"] for g in out["genes"]] == ["EFG1", "ABG1", "ALS3"]
        assert [g["papers_for_term"] for g in out["genes"]] == [2, 2, 1]
        assert out["genes"][0]["description"] == "Description of C1_07230C_A"
        # No child terms, so the title does not mention them
        title, efg1, columns = tables[0]
        assert title == "Genes annotated to hyphal growth (GO:0030448)"
        # ALS3's "contributes to" brings the qualifier column
        assert [h for _, h in columns] == ["Evidence", "Qualifier", "References"]
        assert (efg1["go_evidence"], efg1["qualifier"], efg1["pmids"]) == ("IGI, IMP", "", "PMID 102, PMID 104")
        assert chat_tools._pmids({11: 101, 12: None}) == "PMID 101, 1 other"

    def test_go_lists_rank_genes_mentioning_the_term_and_write_the_example_bullets(self, monkeypatch):
        genes = [{"feature_no": 1, "feature_name": "C2_00140W_A", "gene_name": "NDT80"},
                 {"feature_no": 2, "feature_name": "C5_01100C_A", "gene_name": "CLN3"},
                 {"feature_no": 3, "feature_name": "C1_00001W_A", "gene_name": None}]
        monkeypatch.setattr(chat_tools.go_service, "get_go_term_genes", lambda db, goid, org, **k: {
            "goid": "GO:0030448", "go_term": "hyphal growth", "term_count": 1, "genes": genes})
        monkeypatch.setattr(chat_tools, "_paper_counts", lambda db, nos: {1: 72, 2: 37, 3: 1})
        descriptions = {"C2_00140W_A": "Transcription factor; required for drug resistance",
                        "C5_01100C_A": "G1 cyclin; depletion causes <i>hyphal</i> growth defects; farnesol regulated",
                        "C1_00001W_A": "Protein of unknown function"}
        monkeypatch.setattr(chat_tools, "_gene_details", lambda db, org, names: {
            n.upper(): (n, None, descriptions[n]) for n in names})
        monkeypatch.setattr(chat_tools, "_term_evidence", lambda db, goid, nos: {
            1: {"evidence": {"IMP"}, "qualifiers": set(), "papers": {1: 11, 2: 12}, "pages": {1: "CAL1", 2: "CAL2"}},
            2: {"evidence": {"IMP"}, "qualifiers": set(), "papers": {3: 13}, "pages": {3: "CAL3"}},
            3: {"evidence": {"IEA"}, "qualifiers": set(), "papers": {4: 14, 5: 15, 6: 16}, "pages": {}}})
        monkeypatch.setattr(chat_tools, "_organism_no", lambda org: 3)
        monkeypatch.setattr(chat_tools, "EXAMPLE_DESCRIPTION_CHARS", 60)
        made = []

        def table(db, title, org, rows, columns, **k):
            made.append(rows)
            return {"title": title, "rows": rows, "total": len(rows)}

        monkeypatch.setattr(chat_tools, "_gene_table", table)

        class DB:
            def query(self, col):
                return self

            def filter(self, *args):
                return self

            def scalar(self):
                return None

        out = chat_tools.genes_with_go_term(DB(), "GO:0030448")
        tbl = out["_tables"][0]
        # Mentions hyphal first, then mutant evidence (NDT80 IMP) before more papers for the term (IEA only)
        assert [r["gene"] for r in made[0]] == ["CLN3", "NDT80", None]
        assert tbl["examples"][:2] == [
            "- [CLN3](/locus/C5_01100C_A) (C5_01100C_A) - G1 cyclin; depletion causes hyphal growth defects",
            "- [NDT80](/locus/C2_00140W_A) (C2_00140W_A) - Transcription factor; required for drug resistance"]
        assert tbl["examples"][2] == "- [C1_00001W_A](/locus/C1_00001W_A) - Protein of unknown function"
        assert made[0][1]["pmid_links"] == [{"label": "PMID 11", "link": "/reference/CAL1"},
                                            {"label": "PMID 12", "link": "/reference/CAL2"}]
        assert out["examples_intro"] == ("Examples, ranked by relevance (description mentions hyphal, then mutant "
                                         "evidence and CGD papers for this term):")
        assert "composition" not in out  # the opening gives it, so the model cannot reword it
        assert out["opening"].endswith('. In 1 of them, the CGD description mentions "hyphal"; 2 have mutant '
                                       'evidence (IMP or IGI).')
        assert chat_tools._term_words("single-species biofilm formation") == ["biofilm"]

    def test_server_example_bullets_replace_the_model_list(self):
        examples = ["- [CLN3](/locus/C5_01100C_A) (C5_01100C_A) - G1 cyclin"]
        reply = "Opening.\n\nA few examples:\n- **EFG1** - factor.\n\n- **NDT80** - factor.\n\nSee the table."
        assert chat_service._replace_examples(reply, examples, "Examples:") == (
            "Opening.\n\nA few examples:\n" + examples[0] + "\n\nSee the table.")
        assert chat_service._replace_examples("Opening.\n\nSee the table.", examples, "Examples:") == (
            "Opening.\n\nExamples:\n" + examples[0] + "\n\nSee the table.")

    def test_go_table_has_no_qualifier_column_when_no_gene_has_one(self, monkeypatch):
        monkeypatch.setattr(chat_tools.go_service, "get_go_term_genes", lambda db, goid, org, **k: {
            "goid": "GO:1", "go_term": "t", "term_count": 1,
            "genes": [{"feature_no": 1, "feature_name": "C1_1W_A", "gene_name": "G1"}]})
        monkeypatch.setattr(chat_tools, "_paper_counts", lambda db, nos: {})
        monkeypatch.setattr(chat_tools, "_gene_details", lambda db, org, names: {})
        monkeypatch.setattr(chat_tools, "_term_evidence", lambda db, goid, nos: {
            1: {"evidence": {"IMP"}, "qualifiers": set(), "papers": {1: 5}}})
        monkeypatch.setattr(chat_tools, "_organism_no", lambda org: 3)
        seen = []
        monkeypatch.setattr(chat_tools, "_gene_table", lambda db, title, org, genes, columns, **k: seen.append(columns))

        class DB:
            def query(self, col):
                return self

            def filter(self, *args):
                return self

            def scalar(self):
                return None

        chat_tools.genes_with_go_term(DB(), "GO:1")
        assert [h for _, h in seen[0]] == ["Evidence", "References"]

    def test_go_list_opening_replaces_the_model_sentence(self):
        opening = ("*Candida albicans* has 112 genes annotated to the GO process "
                   "[hyphal growth (GO:0030448)](/go/GO:0030448).")
        reply = ("CGD links *112 *Candida albicans* genes* to hyphal growth in C. albicans. The GO definition "
                 "reads: \"Growth of fungi.\"")
        assert chat_service._tidy_list_answer(reply, {opening}) == (
            f"{opening} {chat_service.GO_PROCESS_NOTE}")  # the model's sentences after the opening go

    def test_go_list_drops_the_repeated_go_link_and_a_needed_for_closer(self):
        opening = ("*Candida albicans* has 112 genes annotated to the GO process "
                   "[hyphal growth (GO:0030448)](/go/GO:0030448).")
        reply = (opening + " The GO definition reads: \u201cGrowth of fungi.\u201d [GO:0030448](/go/GO:0030448)\n\n"
                 "Examples include:\n- [EFG1](/locus/CR_07890W_A) - required for hyphal growth.\n"
                 "- [ALS1](/locus/C6_03700W_A) - adhesin.\n\n"
                 "These genes are among those that CGD records as being needed for hyphal growth.\n\n"
                 "See the table for all of them.")
        intro = "Examples with the most CGD papers for this term:"
        assert chat_service._tidy_list_answer(reply, {opening}, {intro}) == (
            f"{opening} {chat_service.GO_PROCESS_NOTE}\n\n"
            f"{intro}\n- [EFG1](/locus/CR_07890W_A) - required for hyphal growth.\n"
            "- [ALS1](/locus/C6_03700W_A) - adhesin.")  # nothing of the model's follows the bullets

    def test_the_examples_intro_replaces_the_last_sentence_before_the_bullets(self):
        intro = "Examples, those matching the most words and with the most CGD papers first:"
        reply = "*C. auris* has 43 genes. Notable examples are:\n- **TAC1b** - activator.\n- **CAP1** - factor."
        assert chat_service._replace_examples_intro(reply, intro) == (
            f"*C. auris* has 43 genes. {intro}\n- **TAC1b** - activator.\n- **CAP1** - factor.")
        # No colon before the bullets: left alone
        plain = "Some genes.\n- **TAC1b** - activator."
        assert chat_service._replace_examples_intro(plain, intro) == plain

    def test_model_descriptions_are_cut_between_clauses(self):
        text = ("Ortholog of Ndt80; meiosis-specific transcription factor; activator of CDR1 induction by antifungal "
                "drugs; required for wild-type drug resistance")
        assert chat_tools._brief(text, 120) == ("Ortholog of Ndt80; meiosis-specific transcription factor; activator "
                                                "of CDR1 induction by antifungal drugs")
        assert chat_tools._brief("<i>Short</i> one", 120) == "Short one"

    def test_long_gene_lists_drop_genes_rather_than_cutting_a_description(self):
        result = {"opening": "x", "genes": [{"description": "d" * 600} for _ in range(10)]}
        fitted = chat_tools._fit_genes(result)
        assert 5 <= len(fitted["genes"]) < 10
        assert len(json.dumps(fitted)) + len(json.dumps({"note": chat_tools.TABLE_NOTE})) <= chat_tools.MAX_RESULT_CHARS

    def test_description_search_words_naming_a_go_term_give_its_gene_list(self, monkeypatch):
        class DB:
            def query(self, col):
                return self

            def filter(self, *args):
                return self

            def order_by(self, *args):
                return self

            def limit(self, n):
                return self

            def scalar(self):
                return 30448

        asked = []

        def go_list(db, goid, organism=None):
            asked.append(goid)
            return {"goid": goid, "term": "hyphal growth", "gene_count": 112, "opening": "x"}

        monkeypatch.setattr(chat_tools, "genes_with_go_term", go_list)
        out = chat_tools.find_genes(DB(), "genes required for hyphal growth")
        assert asked == ["GO:0030448"] and out["gene_count"] == 112
        assert "not a text search" in out["search"]
        assert chat_tools.sources("find_genes", {"keywords": "hyphal growth"},
                                  json.dumps({"goid": "GO:0030448", "link": "/go/GO:0030448"})) == [
            {"label": "genes annotated to GO:0030448", "link": "/go/GO:0030448"}]

    def test_the_opening_whose_count_the_answer_gives_is_used(self):
        openings = {"*Candida albicans* has 802 genes whose CGD descriptions mention hyphal or growth.",
                    "*Candida albicans* has 1,303 genes whose CGD descriptions mention required or hyphal."}
        reply = "*Candida albicans* has **1,303** genes whose CGD descriptions mention hyphal growth. More."
        assert chat_service._tidy_list_answer(reply, openings) == (
            "*Candida albicans* has 1,303 genes whose CGD descriptions mention required or hyphal.")

    def test_regulation_answers_get_their_opening_and_caveat(self, enabled, monkeypatch):
        opening = ("In *Candida albicans*, CGD documents 62 transcription factors that regulate EFG1, including EFG1 "
                   "itself; 3 more are only predicted from binding motifs and not in this list.")
        table = {"title": "Transcription factors that regulate EFG1", "organism": "Candida albicans SC5314",
                 "total": 62, "columns": [{"field": "gene", "header": "Gene"}], "rows": [], "workbench": None}
        result = json.dumps({"Candida albicans SC5314": {"opening": opening}})
        monkeypatch.setattr(chat_tools, "run_tool_with_tables", lambda db, name, args: (result, [table]))
        scripted_model(monkeypatch, [
            {"content": "", "tool_calls": [tool_call("get_regulation", {"gene": "EFG1"})]},
            {"content": "EFG1 is regulated by many transcription factors. CGD documents **62** transcription-factor "
                        "regulators of EFG1. Examples include BRG1."},
        ])
        reply = chat_service.chat(None, ask("Which transcription factors regulate EFG1?")).reply
        assert reply == f"{opening} {chat_service.REGULATION_NOTE}"  # model sentences after it go

    def test_regulator_bullets_keep_direction_and_evidence_apart(self):
        row = {"gene": "WOR1", "systematic_name": "C1_10150W_A", "link": "/locus/C1_10150W_A",
               "role": "repressor", "evidence": "DNA binding", "references": 4}
        assert chat_tools._regulator_bullet(row) == (
            "- [WOR1](/locus/C1_10150W_A) (C1_10150W_A) - repressor; evidence: DNA binding; 4 papers")
        assert chat_tools._regulator_bullet({"gene": "TF9", "role": "", "references": 1}) == (
            "- TF9 - direction not recorded; 1 paper")

    def test_the_examples_of_the_list_the_answer_opens_with_are_used(self):
        albicans = "In *Candida albicans*, CGD documents 62 transcription factors that regulate EFG1."
        glabrata = "In *Candida glabrata*, CGD documents 13 transcription factors that regulate EFG1."
        intro = "Examples (documented regulators with the most papers):"
        tables = [{"opening": albicans, "examples_intro": intro, "examples": ["- BRG1 - activator"]},
                  {"opening": glabrata, "examples_intro": intro, "examples": ["- TEC1 - activator"]}]
        reply = ("CGD documents 13 transcription factors that regulate EFG1 in C. glabrata.\n\n"
                 "Examples of regulators are:\n- **TEC1** binds and activates it.\n\n"
                 "Other regulators include X and many more.\n\n"
                 "CGD's description cites: [A et al. 2020, PMID 1](/reference/CAL1)")
        assert chat_service._tidy_list_answer(reply, {albicans, glabrata}, tables=tables) == (
            f"{glabrata} {chat_service.REGULATION_NOTE}\n\n{intro}\n- TEC1 - activator")

    def test_the_models_own_example_sentences_and_bare_links_go(self):
        examples = ["- [BRG1](/locus/C1_05140W_A) (C1_05140W_A) - activator; 4 papers"]
        reply = ("Opening with 62 regulators.\n\n[BRG1](/locus/C1_05140W_A) is an activator of "
                 "[EFG1](/locus/CR_07890W_A).\n\n[CAS5](/locus/C4_05880C_A) is an activator.\n\n"
                 "[EFG1 regulation](/locus/EFG1?tab=regulation)\n\nSee the table.")
        out = chat_service._replace_examples(reply, examples, "Examples:")
        assert re.sub(r"\n{3,}", "\n\n", out) == (
            "Opening with 62 regulators.\n\nExamples:\n" + examples[0] + "\n\nSee the table.")

    def test_the_count_sentence_may_follow_a_paragraph_about_the_gene(self):
        opening = ("In *Candida albicans*, CGD documents 62 transcription factors that regulate EFG1, including EFG1 "
                   "itself; 3 more are only predicted from binding motifs and not in this list.")
        reply = ("EFG1 (CR_07890W_A) encodes a bHLH transcription factor.\n\n"
                 "CGD documents **62 transcription factors that regulate EFG1**, including EFG1 itself; three more "
                 "are predicted. Examples:\n- BRG1")
        assert chat_service._tidy_list_answer(reply, {opening}, require_opening=True) == (
            "EFG1 (CR_07890W_A) encodes a bHLH transcription factor.\n\n"
            f"{opening} {chat_service.REGULATION_NOTE} Examples:\n- BRG1")

    def test_the_models_inline_examples_and_full_list_pointer_go(self):
        opening = "In *Candida albicans*, CGD documents 62 transcription factors that regulate EFG1."
        intro = "Examples (documented regulators with the most papers):"
        tables = [{"opening": opening, "examples_intro": intro,
                   "examples": ["- [EFG1](/locus/CR_07890W_A) (CR_07890W_A) - activator",
                                "- [BRG1](/locus/C1_05140W_A) (C1_05140W_A) - activator"]}]
        reply = ("CGD documents 62 transcription factors that regulate EFG1.\n\n"
                 "Examples of documented regulators are [EFG1](/locus/CR_07890W_A), **BRG1 (C1_05140W_A)**.\n\n"
                 "For the full list see the regulation tab: [/locus/EFG1?tab=regulation](/locus/EFG1?tab=regulation).")
        assert chat_service._tidy_list_answer(reply, {opening}, tables=tables, require_opening=True) == (
            f"{opening} {chat_service.REGULATION_NOTE}\n\n{intro}\n" + "\n".join(tables[0]["examples"]))

    def test_the_cites_line_naming_the_gene_goes_too(self):
        text = ("Examples:\n- BRG1\n\nCGD\u2019s description of EFG1 cites: [Lin et al. 2013, PMID 23637598]"
                "(/reference/CAL1), [Stoldt et al. 1997, PMID 9155024](/reference/CAL2).")
        assert chat_service.DESCRIPTION_CITES_RE.sub("", text).strip() == "Examples:\n- BRG1"

    def test_a_gene_answer_with_a_regulation_lookup_is_left_alone(self):
        opening = "In *Candida albicans*, CGD documents 62 transcription factors that regulate EFG1."
        reply = ("EFG1 is a bHLH transcription factor.\n\n"
                 "CGD's description cites: [A et al. 2020, PMID 1](/reference/CAL1)")
        assert chat_service._tidy_list_answer(reply, {opening}, tables=[{"opening": opening}],
                                              require_opening=True) == reply

    def test_list_answers_get_the_search_opening_and_no_orf_status(self):
        opening = "*Candida auris* has 43 genes whose CGD descriptions mention drug or resistance."
        reply = ("*Candida auris* has **43 genes** whose CGD descriptions mention drug-resistance phenotypes. "
                 "Notable examples are:\n- **CAP1 (B9J08_005344)** - a Verified ORF. Its protein, Cap1, is a "
                 "putative transcription factor.\n- **AOX2** - an Uncharacterized ORF. Its protein is an oxidase.")
        assert chat_service._tidy_list_answer(reply, {opening}) == (
            opening + " Notable examples are:\n- **CAP1 (B9J08_005344)** - Its protein, Cap1, is a putative "
            "transcription factor.\n- **AOX2** - Its protein is an oxidase.")

    def test_opening_replaces_a_count_sentence_on_a_later_line(self):
        opening = "*Candida auris* has 43 genes whose CGD descriptions mention drug."
        reply = "Here is what CGD has.\nThere are 43 genes."
        assert chat_service._tidy_list_answer(reply, {opening}) == f"Here is what CGD has.\n{opening}"

    def test_opening_goes_first_when_no_line_gives_the_count(self):
        opening = "*Candida auris* has 43 genes whose CGD descriptions mention drug."
        reply = "Here is what CGD has.\nThere are several genes."
        assert chat_service._tidy_list_answer(reply, {opening}) == f"{opening}\n\n{reply}"

    def test_go_opening_and_caveat_go_first_when_the_answer_starts_with_examples(self):
        opening = "*Candida albicans* has 112 genes annotated to the GO process [hyphal growth](/go/GO:0030448)."
        reply = "Examples:\n- **CDC42** - Rho-type GTPase."
        assert chat_service._tidy_list_answer(reply, {opening}) == (
            f"{opening} {chat_service.GO_PROCESS_NOTE}\n\n{reply}")

    def test_without_a_count_several_openings_are_left_out(self):
        openings = {"*Candida auris* has 43 genes whose CGD descriptions mention drug.",
                    "*Candida auris* has 9 genes whose CGD descriptions mention efflux."}
        reply = "Here is what CGD has.\nThere are several genes."
        assert chat_service._tidy_list_answer(reply, openings) == reply

    def test_a_summary_paragraph_after_the_bullets_goes(self):
        opening = "*Candida auris* has 43 genes whose CGD descriptions mention drug."
        reply = (f"{opening} Examples:\n- **CAP1** - a transcription factor.\n- **MDR1** - an efflux pump.\n\n"
                 "Thus, most of these genes act as activators.\n\nOverall, a large network.")
        assert chat_service._tidy_list_answer(reply, {opening}) == (
            f"{opening} Examples:\n- **CAP1** - a transcription factor.\n- **MDR1** - an efflux pump.")


def test_go_caveat_goes_between_the_count_and_the_composition():
    opening = ("*Candida albicans* has 112 genes annotated to the GO process [hyphal growth (GO:0030448)]"
               '(/go/GO:0030448). In 53 of them, the CGD description mentions "hyphal"; 111 have mutant evidence '
               "(IMP or IGI).")
    reply = ("*C. albicans* has 112 genes annotated to hyphal growth. Among them, 53 explicitly mention hyphal "
             "growth.\n\n**Examples**\n- **CDC42** - GTPase.")
    out = chat_service._tidy_list_answer(reply, {opening}, {"Examples, ranked by relevance:"})
    assert out.startswith("*Candida albicans* has 112 genes annotated to the GO process [hyphal growth (GO:0030448)]"
                          f"(/go/GO:0030448). {chat_service.GO_PROCESS_NOTE} In 53 of them, the CGD description "
                          'mentions "hyphal"; 111 have mutant evidence (IMP or IGI).')
    assert "\nExamples, ranked by relevance:\n- **CDC42**" in out


def test_a_heading_before_the_bullets_becomes_the_intro():
    intro = "Examples (documented regulators with the most papers):"
    for heading in ("**Examples of documented regulators**", "### Examples", "**Examples:**"):
        text = f"Opening.\n\n{heading}\n\n- [EFG1](/locus/CR_07890W_A) - activator"
        assert chat_service._replace_examples_intro(text, intro) == (
            f"Opening.\n\n{intro}\n\n- [EFG1](/locus/CR_07890W_A) - activator")


def test_model_lines_after_the_server_bullets_go():
    opening = "*Candida albicans* has 112 genes annotated to the GO process [hyphal growth](/go/GO:0030448)."
    examples = ["- [CDC42](/locus/C1_08450C_A) (C1_08450C_A) - Rho-type GTPase",
                "- [CLN3](/locus/C5_01100C_A) (C5_01100C_A) - G1 cyclin"]
    reply = (f"{opening}\n\nExamples:\n- **CDC42** - GTPase.\n\n"
             "**CLN3 (C5_01100C_A)** - its protein, Cln3, is a G1 cyclin.\n\n"
             "**Reference:** regulation data - CGD regulation tab [/locus/EFG1](/locus/EFG1).")
    out = chat_service._tidy_list_answer(reply, {opening}, examples=examples)
    assert out.endswith("\n".join(examples))
    assert "Cln3" not in out and "Reference" not in out


def test_gene_answers_keep_only_useful_emphasis():
    text = ("**ALS3** (CR_07070C_A, orf19.1816) is a **Verified** ORF in *Candida albicans*.\n\n"
            "Its protein, **Als3**, mediates **epithelial adhesion** and *binds the SspB adhesin of *Streptococcus "
            "gordonii** in mixed-species biofilms; it is** repressed in flow-model biofilms**.\n\n"
            "**Main GO processes:** [cell-cell adhesion](/go/GO:0098609).\n\n"
            "CGD's description cites: **[Nobile et al. 2012, PMID 22265407](/reference/CAL1)**.\n"
            "- **EFG1** - a *C. albicans* regulator\n* a bullet")
    assert chat_service._tidy_emphasis(text) == (
        "**ALS3** (CR_07070C_A, orf19.1816) is a **Verified** ORF in *Candida albicans*.\n\n"
        "Its protein, Als3, mediates epithelial adhesion and binds the SspB adhesin of *Streptococcus gordonii* in "
        "mixed-species biofilms; it is repressed in flow-model biofilms.\n\n"
        "**Main GO processes:** [cell-cell adhesion](/go/GO:0098609).\n\n"
        "CGD's description cites: [Nobile et al. 2012, PMID 22265407](/reference/CAL1).\n"
        "- **EFG1** - a *C. albicans* regulator\n* a bullet")


def test_single_gene_replies_get_their_emphasis_tidied(enabled, monkeypatch):
    monkeypatch.setattr(chat_tools, "run_tool_with_tables", lambda db, name, args: ("{}", []))
    scripted_model(monkeypatch, [
        {"content": "", "tool_calls": [tool_call("get_gene", {"gene": "ALS3"})]},
        {"content": "ALS3 is **an adhesin** that binds *S. gordonii*.**"},
    ])
    assert chat_service.chat(None, ask("ALS3?")).reply == "ALS3 is an adhesin that binds *S. gordonii*."


def test_model_claims_after_the_go_opening_go():
    opening = ("*Candida albicans* has 112 genes annotated to the GO process [hyphal growth (GO:0030448)]"
               '(/go/GO:0030448). In 53 of them, the CGD description mentions "hyphal"; 111 have mutant evidence '
               "(IMP or IGI).")
    intro = "Examples, ranked by relevance (description mentions hyphal, then most papers):"
    reply = (f"{opening} The CGD descriptions of many of these genes state that they are required for, or essential "
             "to, hyphal development. They cover C. albicans morphology. Examples include:\n- **CDC42** - GTPase.")
    out = chat_service._tidy_list_answer(reply, {opening}, {intro})
    head = out.split("\n")[0]
    assert "many of these" not in head
    assert head.endswith(f"(IMP or IGI). {intro}")  # no model sentence stays between the opening and intro


def test_a_complete_set_pointer_after_the_bullets_goes():
    opening = "In *Candida albicans*, CGD documents 62 transcription factors that regulate EFG1."
    reply = (f"{opening}\n\n- **BRG1** - activator\n\nFor the complete set of regulators see the EFG1 regulation "
             "tab: [/locus/EFG1?tab=regulation](/locus/EFG1?tab=regulation).")
    out = chat_service._tidy_list_answer(reply, {opening}, require_opening=True)
    assert "complete set" not in out and out.endswith("- **BRG1** - activator")


def test_nothing_follows_the_server_bullets():
    opening = "*Candida albicans* has 112 genes annotated to the GO process [hyphal growth](/go/GO:0030448)."
    examples = ["- [CDC42](/locus/C1_08450C_A) (C1_08450C_A) - Rho-type GTPase"]
    for closer in ("These genes are among those whose CGD entries indicate a requirement for hyphal growth.",
                   "(Other regulators are listed on the regulation tab for EFG1.)"):
        reply = f"{opening}\n\nExamples:\n- **CDC42** - GTPase.\n\n{closer}"
        assert chat_service._tidy_list_answer(reply, {opening}, examples=examples).endswith(examples[0])


def test_the_model_intro_ending_the_opening_gives_way_to_the_lookup_intro():
    opening = "*Candida auris* has 43 genes whose CGD descriptions mention drug or resistance."
    intro = "Examples, those matching the most words and with the most CGD papers first:"
    examples = ["- [TAC1b](/locus/B9J08_004820) (B9J08_004820) - Transcriptional activator"]
    reply = "*C. auris* has 43 genes whose descriptions mention drug resistance. Notable examples include:"
    assert chat_service._tidy_list_answer(reply, {opening}, {intro}, examples=examples) == (
        f"{opening}\n\n{intro}\n{examples[0]}")


def test_an_unlinked_cites_line_goes_whole():
    opening = "In *Candida albicans*, CGD documents 62 transcription factors that regulate EFG1."
    reply = ("EFG1 binds E-box motifs. **CGD's description cites:** **Lin et al. 2013** (PMID 23637598) and "
             f"**Stoldt et al. 1997** (PMID 9155024).\n\n{opening}")
    assert chat_service._tidy_list_answer(reply, {opening}, require_opening=True).startswith(
        "EFG1 binds E-box motifs.\n\nIn *Candida albicans*")


def test_description_search_keeps_the_words_the_question_uses():
    question = "Which Candida auris genes are involved in drug resistance?"
    assert chat_tools.asked_keywords("drug resistance transporter", question) == "drug resistance"
    assert chat_tools.asked_keywords("Resistant azoles", "azole resistance genes?") == "Resistant azoles"
    # A follow-up that names no search words keeps the model's
    assert chat_tools.asked_keywords("efflux pump", "And in C. glabrata?") == "efflux pump"


def test_the_description_search_runs_with_the_question_words(enabled, monkeypatch):
    searched = []

    def run(db, name, args):
        searched.append(args["keywords"])
        return "{}", []

    monkeypatch.setattr(chat_tools, "run_tool_with_tables", run)
    scripted_model(monkeypatch, [
        {"content": "", "tool_calls": [tool_call("find_genes", {"keywords": "drug resistance transporter"})]},
        {"content": "Done."},
    ])
    result = chat_service.chat(None, ask("Which C. auris genes are involved in drug resistance?"))
    assert searched == ["drug resistance"]
    assert result.tools_used[0].arguments["keywords"] == "drug resistance"


def test_list_opening_matches_counts_with_or_without_commas():
    opening = "*Candida albicans* has 1,234 genes whose CGD descriptions mention protein."
    for written in ("1,234", "1234"):
        reply = f"*C. albicans* has {written} genes linked to proteins. Examples include:\n- **A** - x."
        assert chat_service._tidy_list_answer(reply, {opening}) == opening + " Examples include:\n- **A** - x."


def test_descriptions_lose_their_html():
    text = "Required for azole resistance; upregulates <i>ERG11</i> and <i>MDR1</i> &amp; MRR1"
    assert chat_tools._plain(text) == "Required for azole resistance; upregulates ERG11 and MDR1 & MRR1"
    table = chat_tools._gene_table(None, "Genes", None, [{"feature_name": None, "gene": "UPC2", "description": text}])
    assert table["rows"][0]["description"] == "Required for azole resistance; upregulates ERG11 and MDR1 & MRR1"


class TestFeedback:
    def feedback(self, **overrides):
        from cgd.schemas.chat_schema import ChatFeedback
        data = {"rating": "down", "comment": "Wrong count",
                "messages": [{"role": "user", "content": "Hyphal genes?"},
                             {"role": "assistant", "content": "112 genes."}],
                "model": "openai.gpt-oss-120b", "tools_used": [{"name": "genes_with_go_term", "arguments": {}}]}
        return ChatFeedback(**{**data, **overrides})

    def request(self, ip):
        return type("Req", (), {"headers": {"x-real-ip": ip}, "client": None})()

    def test_ratings_are_appended_one_json_line_each(self, tmp_path, monkeypatch):
        from cgd.api.routers import chat_router
        path = tmp_path / "logs" / "chat_feedback.jsonl"
        monkeypatch.setattr(chat_service.settings, "chat_feedback_path", str(path))
        assert chat_router.chat_feedback(self.feedback(), self.request("1.1.1.1")) == {"saved": True}
        chat_router.chat_feedback(self.feedback(rating="up", comment=None), self.request("1.1.1.1"))
        lines = [json.loads(line) for line in path.read_text().splitlines()]
        assert [(e["rating"], e["comment"]) for e in lines] == [("down", "Wrong count"), ("up", None)]
        assert lines[0]["messages"][-1] == {"role": "assistant", "content": "112 genes."}
        assert lines[0]["model"] == "openai.gpt-oss-120b" and lines[0]["time"]

    def test_the_rated_message_must_be_an_answer(self, tmp_path, monkeypatch):
        from fastapi import HTTPException
        from cgd.api.routers import chat_router
        monkeypatch.setattr(chat_service.settings, "chat_feedback_path", str(tmp_path / "f.jsonl"))
        messages = [{"role": "assistant", "content": "Hi."}, {"role": "user", "content": "Hyphal genes?"}]
        with pytest.raises(HTTPException) as err:
            chat_router.chat_feedback(self.feedback(messages=messages), self.request("2.2.2.2"))
        assert err.value.status_code == 422

    def test_ratings_are_rate_limited_per_reader(self, tmp_path, monkeypatch):
        from fastapi import HTTPException
        from cgd.api.routers import chat_router
        monkeypatch.setattr(chat_service.settings, "chat_feedback_path", str(tmp_path / "f.jsonl"))
        monkeypatch.setattr(chat_service, "feedback_limiter", chat_service._RateLimiter())
        for _ in range(chat_router.FEEDBACK_PER_MINUTE):
            chat_router.chat_feedback(self.feedback(), self.request("3.3.3.3"))
        with pytest.raises(HTTPException) as err:
            chat_router.chat_feedback(self.feedback(), self.request("3.3.3.3"))
        assert err.value.status_code == 429


class TestAutomaticGoLookup:
    def run(self, monkeypatch, first_calls):
        ran = []

        def run_tool(db, name, args):
            ran.append((name, args))
            if name == "get_go_annotations":
                return json.dumps({"main_go_processes": "**Main GO processes:** [cell adhesion](/go/GO:1).",
                                   "biological_process": [{"term": "cell adhesion", "link": "/go/GO:1"}]}), []
            return json.dumps({"gene_name": "ALS3", "link": "/locus/CR_07070C_A"}), []

        monkeypatch.setattr(chat_tools, "run_tool_with_tables", run_tool)
        seen = scripted_model(monkeypatch, [{"content": "", "tool_calls": first_calls},
                                            {"content": "ALS3 is an adhesin."}])
        return chat_service.chat(None, ask("What does ALS3 do?")), ran, seen

    def test_a_gene_summary_brings_the_go_lookup(self, enabled, monkeypatch):
        result, ran, seen = self.run(monkeypatch, [tool_call("get_gene", {"gene": "ALS3", "organism": "albicans"})])
        assert ran == [("get_gene", {"gene": "ALS3", "organism": "albicans"}),
                       ("get_go_annotations", {"gene": "ALS3", "organism": "albicans"})]
        assert result.reply == "ALS3 is an adhesin.\n\n**Main GO processes:** [cell adhesion](/go/GO:1)."
        # Every tool result answers a call the assistant message lists
        calls = {c["id"] for c in seen[1][-3]["tool_calls"]}
        assert {m["tool_call_id"] for m in seen[1][-2:]} == calls

    def test_no_second_go_lookup_when_the_model_made_one(self, enabled, monkeypatch):
        _, ran, _ = self.run(monkeypatch, [tool_call("get_gene", {"gene": "ALS3"}),
                                           tool_call("get_go_annotations", {"gene": "als3"}, "c2")])
        assert [name for name, _ in ran] == ["get_gene", "get_go_annotations"]

    def test_gene_list_answers_get_no_go_lookup(self, enabled, monkeypatch):
        _, ran, _ = self.run(monkeypatch, [tool_call("find_genes", {"keywords": "adhesin"}),
                                           tool_call("get_gene", {"gene": "ALS3"}, "c2")])
        assert [name for name, _ in ran] == ["find_genes", "get_gene"]


class TestGeneAnswerExtras:
    def test_a_papers_question_brings_the_paper_lookup(self, enabled, monkeypatch):
        ran = []

        def run_tool(db, name, args):
            ran.append(name)
            return "{}", []

        monkeypatch.setattr(chat_tools, "run_tool_with_tables", run_tool)
        scripted_model(monkeypatch, [{"content": "", "tool_calls": [tool_call("get_gene", {"gene": "EFG1"})]},
                                     {"content": "Papers."}])
        monkeypatch.setattr(chat_tools, "papers_block", lambda db, gene, organism=None, topic=None: (
            "CGD links 612 papers to EFG1; all are on its [literature page](/locus/EFG1?tab=literature). "
            "The most recent:\n- [Ku M et al. 2026, PMID 1](/reference/CAL1) - A title"))
        reply = chat_service.chat(None, ask("What publications support the function of the EFG1 gene?")).reply
        assert ran == ["get_gene", "get_go_annotations", "get_references"]
        assert reply.startswith("Papers.\n\nCGD links 612 papers to EFG1")
        assert reply.endswith("- [Ku M et al. 2026, PMID 1](/reference/CAL1) - A title")

    def test_other_gene_questions_get_no_paper_lookup(self, enabled, monkeypatch):
        ran = []
        monkeypatch.setattr(chat_tools, "run_tool_with_tables",
                            lambda db, name, args: (ran.append(name), ("{}", []))[1])
        scripted_model(monkeypatch, [{"content": "", "tool_calls": [tool_call("get_gene", {"gene": "EFG1"})]},
                                     {"content": "A factor."}])
        chat_service.chat(None, ask("What does EFG1 do?"))
        assert ran == ["get_gene", "get_go_annotations"]

    def test_a_lone_gene_link_line_goes_from_gene_answers(self, enabled, monkeypatch):
        monkeypatch.setattr(chat_tools, "run_tool_with_tables", lambda db, name, args: (
            json.dumps({"link": "/locus/C5_00660C_A", "help": "/download"}), []))
        scripted_model(monkeypatch, [
            {"content": "", "tool_calls": [tool_call("get_gene", {"gene": "ERG11"})]},
            {"content": "ERG11 is a demethylase.\n\n[ERG11](/locus/C5_00660C_A)\n\n[Download Data](/download)"}])
        assert chat_service.chat(None, ask("ERG11?")).reply == (
            "ERG11 is a demethylase.\n\n[Download Data](/download)")


def test_papers_block_lists_count_page_and_recent_papers(monkeypatch):
    monkeypatch.setattr(chat_tools, "get_references", lambda db, gene, organism=None, limit=5: {
        "Candida dubliniensis CD36": {"reference_count": 3, "literature_page": "/x", "recent_papers": []},
        "Candida albicans SC5314": {"reference_count": 612, "literature_page": "/locus/EFG1?tab=literature",
                                    "recent_papers": [{"citation": "Ku M et al. (2026) A title. Free Radic Biol Med",
                                                       "pmid": 41905605, "link": "/reference/CAL1"}]}})
    assert chat_tools.papers_block(None, "efg1") == (
        "CGD links 612 papers to EFG1; all are on its [literature page](/locus/EFG1?tab=literature). The most "
        "recent:\n- [Ku M et al. 2026, PMID 41905605](/reference/CAL1) - A title. Free Radic Biol Med")


class TestLocationAndSequences:
    def details(self):
        return {"results": {"Candida albicans SC5314": {
            "feature_name": "CR_07070C_A",
            "jbrowse_info": {"chromosome": "Ca22chrRA_C_albicans_SC5314", "start_coord": 1535744,
                             "stop_coord": 1532277, "full_url": "/jbrowse2/?loc=x"},
            "sequences": [{"seq_type": "genomic", "seq_length": 3468, "is_current": True, "residues": "A" * 3468},
                          {"seq_type": "protein", "seq_length": 1156, "is_current": True,
                           "residues": "M" * 1155 + "*"}]}}}

    def test_the_gene_lookup_gives_location_lengths_and_links(self, monkeypatch):
        monkeypatch.setattr(chat_tools.locus_service, "get_locus_sequence_details", lambda db, gene: self.details())
        out = {"Candida albicans SC5314": {"systematic_name": "CR_07070C_A"}}
        chat_tools._add_location_and_sequences(None, "ALS3", out)
        entry = out["Candida albicans SC5314"]
        assert entry["location"] == {"chromosome": "chromosome R", "start": 1532277, "stop": 1535744,
                                     "strand": "Crick"}
        assert entry["lengths"] == {"genomic_bp": 3468, "protein_aa": 1155}
        assert entry["location_line"] == ("**Location of CR_07070C_A:** chromosome R, 1,532,277-1,535,744 "
                                          "(Crick strand), "
                                          "[genome browser](/jbrowse2/?loc=x).")
        assert entry["sequence_line"] == (
            "**Sequences of CR_07070C_A:** 3,468 bp (genomic), 3,468 bp (coding), 1,155 aa (protein); FASTA: "
            "[genomic](/api/sequence/fasta/CR_07070C_A?type=genomic) · "
            "[coding](/api/sequence/fasta/CR_07070C_A?type=coding) · "
            "[protein](/api/sequence/fasta/CR_07070C_A?type=protein); [Sequence tab](/locus/CR_07070C_A?tab=sequence).")

    def test_chromosome_names(self):
        assert [chat_tools._chromosome_name(n) for n in ("Ca22chrRA_C_albicans_SC5314", "Ca22chr5A_C_albicans_SC5314",
                                                         "Chr1_C_auris_B8441", "CP047871.1",
                                                         "Contig006372_C_parapsilosis_CDC317")] == [
            "chromosome R", "chromosome 5", "chromosome 1", "CP047871.1", "Contig006372"]

    def ask(self, monkeypatch, question):
        line = {"location_line": "**Location:** chromosome R, 1-2 (Watson strand), [genome browser](/jb).",
                "sequence_line": "**Sequences:** 9 bp (genomic); FASTA: [protein](/api/sequence/fasta/X?type=protein)."}
        monkeypatch.setattr(chat_tools, "run_tool_with_tables", lambda db, name, args: (json.dumps(
            {**line, "link": "/jb", "f": "/api/sequence/fasta/X?type=protein"}), []))
        scripted_model(monkeypatch, [{"content": "", "tool_calls": [tool_call("get_gene", {"gene": "EFG1"})]},
                                     {"content": "EFG1 is a factor.\n\nCGD's description cites: Lin et al. 2013."}])
        return chat_service.chat(None, ask(question)).reply

    def test_location_questions_get_the_location_line(self, enabled, monkeypatch):
        reply = self.ask(monkeypatch, "On which chromosome is EFG1 located?")
        assert reply == ("EFG1 is a factor.\n\n**Location:** chromosome R, 1-2 (Watson strand), [genome browser](/jb)."
                         "\n\nCGD's description cites: Lin et al. 2013.")

    def test_sequence_questions_get_the_sequences_line(self, enabled, monkeypatch):
        reply = self.ask(monkeypatch, "Can you provide the protein sequence of EFG1?")
        assert "**Sequences:** 9 bp (genomic)" in reply and "**Location" not in reply

    def test_other_questions_get_neither(self, enabled, monkeypatch):
        reply = self.ask(monkeypatch, "What does EFG1 do?")
        assert "**Location" not in reply and "**Sequences" not in reply


def test_the_model_version_of_location_and_sequences_goes():
    lines = {"**Location:** chromosome R, 1,723,489-1,725,146 (Watson strand), [genome browser](/jb).",
             "**Sequences:** 3,468 bp (genomic), 1,155 aa (protein); FASTA: "
             "[protein](/api/sequence/fasta/X?type=protein)."}
    reply = ("EFG1 is a Verified ORF. Its location is chromosome R, 1,723,489-1,725,146 (Watson strand).\n\n"
             "**Sequences** - the locus page lists 3,468 bp of genomic DNA and a 1,155-aa protein. FASTA files:\n"
             "* Protein: [/api/sequence/fasta/X?type=protein](/api/sequence/fasta/X?type=protein)\n\n"
             "CGD's description cites: Lin et al. 2013.")
    out = chat_service._with_gene_facts(reply, lines)
    assert out == ("EFG1 is a Verified ORF.\n\n**Location:** chromosome R, 1,723,489-1,725,146 (Watson strand), "
                   "[genome browser](/jb).\n\n**Sequences:** 3,468 bp (genomic), 1,155 aa (protein); FASTA: "
                   "[protein](/api/sequence/fasta/X?type=protein).\n\nCGD's description cites: Lin et al. 2013.")


def test_facts_lead_the_answer_when_the_model_only_restated_them():
    lines = {"**Location:** chromosome R, 1,723,489-1,725,146 (Watson strand), [genome browser](/jb)."}
    reply = ("EFG1 (CR_07890W_A) is on chromosome R, 1,723,489-1,725,146 (Watson strand).\n\n"
             "**Main GO processes:** x.\n\n[EFG1](/locus/CR_07890W_A) (gene page)")
    out = chat_service._drop_gene_link_lines(chat_service._with_gene_facts(reply, lines))
    assert out == ("**Location:** chromosome R, 1,723,489-1,725,146 (Watson strand), [genome browser](/jb)."
                   "\n\n**Main GO processes:** x.")


def test_an_emptied_systematic_name_parenthesis_goes():
    assert chat_service._drop_unknown_ids("ALS3 (systematic name CR_07070C_A) has sequences.", set()) == (
        "ALS3 has sequences.")


def test_a_heading_left_at_the_end_goes():
    text = "ALS3 is an adhesin.\n\nCGD's description cites: X.\n\n**Sequences**"
    assert chat_service._drop_gene_link_lines(text) == "ALS3 is an adhesin.\n\nCGD's description cites: X."


def test_protein_localization_questions_get_no_genome_location():
    for question in ("What protein does HWP1 encode, and where is it localized?",
                     "What is the subcellular location of Hwp1?"):
        assert not (chat_service.LOCATION_QUESTION_RE.search(question)
                    and not chat_service.LOCALIZATION_QUESTION_RE.search(question))
    for question in ("On which chromosome is EFG1 located?", "What are the genomic coordinates of EFG1?",
                     "Where is EFG1 located?"):
        assert chat_service.LOCATION_QUESTION_RE.search(question)


def test_model_pointers_to_the_sequence_tab_and_gene_page_go():
    lines = {"**Sequences of ALS3 (CR_07070C_A):** 3,468 bp (genomic); "
             "[Sequence tab](/locus/CR_07070C_A?tab=sequence)."}
    reply = ("The gene page is [ALS3](/locus/CR_07070C_A).\n\nALS3 is an adhesin.\n\n"
             "CGD's description cites: X.\n\n**Sequences**\n\nYou can also view the sequences on the Sequence tab: "
             "[/locus/CR_07070C_A?tab=sequence](/locus/CR_07070C_A?tab=sequence).")
    assert chat_service._with_gene_facts(reply, lines) == (
        "ALS3 is an adhesin.\n\n**Sequences of ALS3 (CR_07070C_A):** 3,468 bp (genomic); [Sequence tab]"
        "(/locus/CR_07070C_A?tab=sequence).\n\nCGD's description cites: X.")


def test_an_inline_cites_sentence_gets_its_own_line_before_the_facts_go_in():
    line = "**Sequences of ALS3 (CR_07070C_A):** 3,468 bp (genomic)."
    reply = ("ALS3 is an adhesin. CGD\u2019s description cites: [Hoyer et al. 1998](/reference/CAL1).\n\n"
             "**Main GO processes:** x.")
    out = chat_service._with_gene_facts(chat_service._tidy_gene_prose(reply), {line})
    assert out == (f"ALS3 is an adhesin.\n\n{line}\n\nCGD\u2019s description cites: [Hoyer et al. 1998]"
                   "(/reference/CAL1).\n\n**Main GO processes:** x.")


def test_a_quoted_description_loses_its_trailing_ellipsis():
    reply = "Hwp1 is described as a \u201cHyphal cell wall protein; host transglutaminase substrate; \u2026\u201d."
    assert chat_service._tidy_gene_prose(reply) == (
        "Hwp1 is described as a \u201cHyphal cell wall protein; host transglutaminase substrate\u201d.")


class TestGoBlockAndTranscriptionFactors:
    def test_go_block_counts_aspects_and_lists_terms(self, monkeypatch):
        terms = [{"term": f"t{i}", "link": f"/go/GO:{i}", "evidence": ["IMP"]} for i in range(10)]
        monkeypatch.setattr(chat_tools, "get_go_annotations", lambda db, gene, organism=None: {
            "Candida albicans SC5314": {"go_page": "/locus/EFG1?tab=go", "biological_process": terms,
                                        "molecular_function": terms[:1], "cellular_component": []}})
        block = chat_tools.go_block(None, "efg1")
        assert block.split("\n")[0] == ("**GO annotations of EFG1:** 10 process terms, 1 function term, "
                                        "0 component terms; all are on its [GO tab](/locus/EFG1?tab=go).")
        assert block.split("\n")[1].endswith("[t7](/go/GO:7) (IMP), and 2 more")
        assert block.split("\n")[2] == "- **Function:** [t0](/go/GO:0) (IMP)"

    def test_go_block_replaces_the_model_list_and_main_go_line(self):
        block = "**GO annotations of EFG1:** 3 process terms; all are on its [GO tab](/x).\n- **Process:** [a](/go/1)"
        reply = ("EFG1 is a factor.\n\n**GO annotations**\n\n*Biological process*\n\n**Main GO processes:** [a](/go/1)."
                 "\n\nAdditional GO annotations include:\n\n"
                 "- [b](/go/GO:2) - evidence: IMP\n- [c](/go/GO:3) - evidence: IGI\n\n"
                 "These GO terms reflect EFG1's involvement in morphology.")
        assert chat_service._with_go_block(reply, [block]) == f"EFG1 is a factor.\n\n{block}"

    def test_transcription_factors_of_a_go_list(self):
        rows = [{"gene": "ALS3", "systematic_name": "CR_1", "link": "/locus/CR_1", "description": "Cell wall adhesin"},
                {"gene": "BCR1", "systematic_name": "CR_2", "link": "/locus/CR_2",
                 "description": "Transcription factor; regulates biofilm formation"},
                {"gene": "EFG1", "systematic_name": "CR_3", "link": "/locus/CR_3", "description": "bHLH protein"}]
        source = {"title": "Genes annotated to biofilm formation (GO:0042710) or its child terms", "rows": rows,
                  "total": 3, "workbench": "/gene-list-workbench?go=GO:0042710", "examples_intro": "Examples:",
                  "opening": "*Candida albicans* has 3 genes annotated to the GO process [biofilm formation "
                             "(GO:0042710)](/go/GO:0042710) or its child terms."}
        table = chat_service._transcription_factor_table([source])
        assert [r["gene"] for r in table["rows"]] == ["BCR1", "EFG1"] and table["workbench"] is None
        assert table["opening"].startswith("*Candida albicans* has 2 transcription factors annotated to the GO "
                                           "process [biofilm formation (GO:0042710)](/go/GO:0042710) or its child "
                                           "terms (of the 3 genes annotated to it)")
        answer = chat_service._compose_list_answer(table)
        assert chat_service.GO_PROCESS_NOTE in answer
        assert "- [BCR1](/locus/CR_2) (CR_2) - Transcription factor" in answer


def test_transcription_factors_of_a_description_search(enabled, monkeypatch):
    rows = [{"gene": "BCR1", "systematic_name": "CR_2", "link": "/locus/CR_2",
             "description": "Transcription factor; biofilm"}] + [
        {"gene": f"ALS{i}", "systematic_name": f"CR_{i}0", "link": f"/locus/CR_{i}0", "description": "Adhesin; biofilm"}
        for i in range(5)]
    table = {"title": "Genes whose description mentions biofilm", "rows": rows, "total": 6, "workbench": None,
             "columns": [{"field": "gene", "header": "Gene"}], "organism": "Candida albicans SC5314",
             "examples_intro": "Examples:", "examples": ["- x"],
             "opening": "*Candida albicans* has 2 genes whose CGD descriptions mention biofilm."}
    searched = []

    def run(db, name, args):
        searched.append(args["keywords"])
        return "{}", [table]

    monkeypatch.setattr(chat_tools, "run_tool_with_tables", run)
    scripted_model(monkeypatch, [
        {"content": "", "tool_calls": [tool_call("find_genes", {"keywords": "biofilm transcription factor"})]},
        {"content": "Many genes."}])
    result = chat_service.chat(None, ask("Which transcription factors regulate biofilm formation?"))
    assert searched == ["biofilm"]
    assert result.reply.startswith("*Candida albicans* has 1 transcription factor among the 6 genes whose CGD "
                                   "descriptions mention biofilm")
    assert [r["gene"] for r in result.tables[0].rows] == ["BCR1"]
    assert result.tables[0].title == "Transcription factors whose description mentions biofilm"


def test_zero_width_spaces_go():
    assert chat_service._clean_reply("CG\u200bD\u2019s description", set()) == "CGD\u2019s description"


def test_tf_description_patterns_cover_zinc_cluster_spellings():
    for text in ("Zn(2)-Cys(6) transcriptional activator", "Zn[2]-Cys[6] protein", "Zn(II)2Cys6 protein",
                 "bZIP protein", "Putative zinc cluster protein"):
        assert chat_tools.TF_DESCRIPTION_RE.search(text)
    assert not chat_tools.TF_DESCRIPTION_RE.search("Cell wall adhesin")


def test_a_go_tab_pointer_line_goes_with_the_go_block():
    block = "**GO annotations of EFG1:** 2 process terms; all are on its [GO tab](/x)."
    reply = ("EFG1 is a factor.\n\n**Main GO processes:** [a](/go/1).\n\n"
             "(These are a subset of the full set of GO annotations displayed on the EFG1 GO tab.)")
    assert chat_service._with_go_block(reply, [block]) == f"EFG1 is a factor.\n\n{block}"


def test_an_unanswered_gene_list_question_gets_the_server_search(enabled, monkeypatch):
    table = {"title": "Genes whose description mentions hyphal or development", "organism": "Candida albicans",
             "total": 409, "columns": [{"field": "gene", "header": "Gene"}], "rows": [], "workbench": None,
             "opening": "*Candida albicans* has 409 genes whose CGD descriptions mention hyphal or development.",
             "examples_intro": "Examples:", "examples": ["- [CRK1](/locus/C2_04930C_A) - kinase"]}
    ran = []

    def run(db, name, args):
        ran.append((name, dict(args)))
        return ("{}", [table]) if name == "find_genes" else ("{}", [])

    monkeypatch.setattr(chat_tools, "run_tool_with_tables", run)
    looping = {"content": "", "tool_calls": [tool_call("search_cgd", {"query": "hyphal development"})]}
    scripted_model(monkeypatch, [looping] * chat_service.MAX_TOOL_ROUNDS + [{"content": ""}, {"content": ""}])
    result = chat_service.chat(None, ask("Which genes are involved in hyphal development in Candida albicans?"))
    assert ran[-1][0] == "find_genes"
    assert result.reply == ("*Candida albicans* has 409 genes whose CGD descriptions mention hyphal or development."
                            "\n\nExamples:\n- [CRK1](/locus/C2_04930C_A) - kinase")
    assert [t.title for t in result.tables] == [table["title"]]


def test_a_transcription_factor_search_table_shows_once(enabled, monkeypatch):
    table = {"title": "Transcription factors whose description mentions biofilm", "organism": "Candida albicans",
             "total": 6, "columns": [{"field": "gene", "header": "Gene"}], "workbench": None,
             "rows": [{"gene": f"TF{i}", "link": f"/locus/X{i}", "description": "Transcription factor"}
                      for i in range(6)],
             "opening": "*Candida albicans* has 6 transcription factors among the 9 genes whose CGD descriptions "
                        "mention biofilm: genes.", "examples_intro": "Examples:", "examples": ["- [TF0](/locus/X0)"]}
    monkeypatch.setattr(chat_tools, "run_tool_with_tables", lambda db, name, args: ("{}", [table]))
    scripted_model(monkeypatch, [
        {"content": "", "tool_calls": [tool_call("find_genes", {"keywords": "biofilm transcription factor"})]},
        {"content": "Many."}])
    result = chat_service.chat(None, ask("Which transcription factors regulate biofilm formation?"))
    assert [t.title for t in result.tables] == [table["title"]]
    assert result.reply.startswith("*Candida albicans* has 6 transcription factors among the 9 genes")


def test_go_block_answers_lose_suffixed_headings_and_go_page_pointers():
    block = "**GO annotations of EFG1:** 2 process terms; all are on its [GO tab](/locus/EFG1?tab=go)."
    reply = ("EFG1 is a factor.\n\n**GO annotations** (CGD)\n\n**Main GO processes:** [a](/go/1).\n\n"
             "(Annotations are supported by experimental evidence such as IGI and IMP; see the full GO page "
             "[/locus/EFG1?tab=go](/locus/EFG1?tab=go).)\n\nCGD's description cites: X.")
    assert chat_service._with_go_block(reply, [block]) == (
        f"EFG1 is a factor.\n\n{block}\n\nCGD's description cites: X.")


class TestServerListForSearchOnlyAnswers:
    table = {"title": "Genes whose description mentions hyphal or development", "organism": "Candida albicans",
             "total": 409, "columns": [{"field": "gene", "header": "Gene"}], "rows": [], "workbench": None,
             "opening": "*Candida albicans* has 409 genes whose CGD descriptions mention hyphal or development.",
             "examples_intro": "Examples:", "examples": ["- [CRK1](/locus/C2_04930C_A) - kinase"]}

    def run(self, monkeypatch, calls, reply, question="Which genes are involved in hyphal development?"):
        def run_tool(db, name, args):
            return ("{}", [self.table]) if name == "find_genes" else ("{}", [])

        monkeypatch.setattr(chat_tools, "run_tool_with_tables", run_tool)
        scripted_model(monkeypatch, [{"content": "", "tool_calls": calls}, {"content": reply}])
        return chat_service.chat(None, ask(question))

    def test_a_model_list_from_site_searches_gives_way_to_the_server_list(self, enabled, monkeypatch):
        reply = ("CGD's literature searches identify several genes:\n- CaPDE2 - required for hyphal development.\n"
                 "- HGC1 - required downstream of UME6 (implied by the UME6 reference).")
        result = self.run(monkeypatch, [tool_call("search_cgd", {"query": "hyphal development"})], reply)
        assert result.reply.startswith("*Candida albicans* has 409 genes") and "CaPDE2" not in result.reply
        assert [t.name for t in result.tools_used] == ["search_cgd", "find_genes"]

    def test_a_go_term_lookup_alone_still_gets_the_server_list(self, enabled, monkeypatch):
        reply = ("CGD's search returns papers naming genes:\n- adenylyl cyclase - required for hyphal growth\n"
                 "- VH1 family-related protein phosphatase - derepressed hyphal growth")
        result = self.run(monkeypatch, [tool_call("search_cgd", {"query": "hyphal growth"}),
                                        tool_call("get_go_term", {"goid": "GO:0000902"}, "c2")], reply)
        assert result.reply.startswith("*Candida albicans* has 409 genes") and "VH1" not in result.reply

    def test_answers_from_other_lookups_stay(self, enabled, monkeypatch):
        reply = "Orthologs of ERG11: CaERG11."
        result = self.run(monkeypatch, [tool_call("get_orthologs", {"gene": "ERG11"})], reply,
                          "Which genes are orthologs of ERG11?")
        assert result.reply == reply and not result.tables


def test_go_block_answers_keep_only_the_lead_block_and_cites():
    block = "**GO annotations of EFG1:** 51 process terms; all are on its [GO tab](/locus/EFG1?tab=go)."
    reply = ("EFG1 (CR_07890W_A) - a bHLH transcription factor. Its GO annotations are:\n\n"
             "**Biological process annotations**\n\n- positive regulation of phenotypic switching - evidence: IMP\n\n"
             "**Main GO processes:** [a](/go/1).\n\nOther GO annotations (all annotated to EFG1) include\n\n"
             "CGD's description cites: [Lin et al. 2013](/reference/CAL1).\n\n"
             "(Only the first two description references are shown on the gene page.)")
    assert chat_service._with_go_block(reply, [block]) == (
        f"EFG1 (CR_07890W_A) - a bHLH transcription factor.\n\n{block}\n\n"
        "CGD's description cites: [Lin et al. 2013](/reference/CAL1).")


def test_go_block_answers_skip_notes_and_annotation_lead_ins():
    block = "**GO annotations of ALS3:** 15 process terms; all are on its [GO tab](/locus/ALS3?tab=go)."
    for reply in ("**ALS3 (CR_07070C_A)** is annotated to the following Gene Ontology (GO) terms in CGD.",
                  "(Annotations are supported by experimental evidence (IGI, IMP) as indicated in CGD.)"):
        assert chat_service._with_go_block(reply, [block]) == block
    reply = "ALS3 (CR_07070C_A) is a cell-wall adhesin. It is annotated to 23 GO terms."
    assert chat_service._with_go_block(reply, [block]) == f"ALS3 (CR_07070C_A) is a cell-wall adhesin.\n\n{block}"


def test_go_block_lead_loses_a_sentence_cut_before_a_list():
    block = "**GO annotations of EFG1:** 51 process terms; all are on its [GO tab](/locus/EFG1?tab=go)."
    reply = "EFG1 is a Verified ORF. Its protein, Efg1, is a bHLH transcription factor and\n- [a](/go/GO:1) (IMP)"
    assert chat_service._with_go_block(reply, [block]) == f"EFG1 is a Verified ORF.\n\n{block}"


def test_a_pointer_after_the_list_opening_goes():
    opening = ("*Candida albicans* has 110 genes annotated to the GO process [response to oxidative stress "
               "(GO:0006979)](/go/GO:0006979) or its child terms. In 53 of them, the CGD description mentions "
               '"oxidative" or "stress"; 83 have mutant evidence (IMP or IGI).')
    intro = "Examples, ranked by relevance:"
    reply = (f"{opening} The full list is shown in CGD\u2019s GO term page /go/GO:0006979. {intro}\n"
             "- **CAP1** - factor.")
    head = chat_service._tidy_list_answer(reply, {opening}, {intro}).split("\n")[0]
    assert "full list" not in head and head.endswith(f"(IMP or IGI). {intro}")


class TestPhenotypesAliasesConclusions:
    def test_a_detail_lookup_resolves_an_alias_through_the_gene_summary(self, monkeypatch):
        asked = []

        def go_details(db, gene):
            asked.append(gene)
            return {"results": {"Candida albicans SC5314": {"annotations": []}} if gene == "C1_02420C_A" else {}}

        monkeypatch.setattr(chat_tools.locus_service, "get_locus_go_details", go_details)
        monkeypatch.setattr(chat_tools.locus_service, "get_locus_by_organism", lambda db, gene: {
            "results": {"Candida albicans SC5314": {"feature_name": "C1_02420C_A"}}})
        out = chat_tools.get_go_annotations(None, "FKS1", "albicans")
        assert asked == ["FKS1", "C1_02420C_A"] and "Candida albicans SC5314" in out

    def test_gene_answers_lose_the_model_conclusions(self):
        text = ("CDR1 is an ABC transporter. MDR1 is an MFS pump.\n\n- Cdr1 transports azoles.\n\n"
                "Thus, CDR1 provides a constitutive azole-efflux capacity.\n\n"
                "FKS1 determines echinocandin sensitivity. Thus, its mutations confer resistance.\n\n"
                "These mutations are the ones CGD currently lists as associated with resistance.")
        assert chat_service._drop_conclusions(text) == (
            "CDR1 is an ABC transporter. MDR1 is an MFS pump.\n\n- Cdr1 transports azoles.\n\n"
            "FKS1 determines echinocandin sensitivity.")

    def test_a_mutant_question_gets_the_phenotype_list(self, enabled, monkeypatch):
        table = {"title": "Genes whose null mutants show decreased virulence", "organism": "Candida albicans",
                 "total": 464, "columns": [{"field": "gene", "header": "Gene"}], "rows": [], "workbench": None,
                 "opening": "*Candida albicans* has 464 genes whose null mutants show decreased virulence in CGD's "
                            "curated phenotype annotations.", "examples_intro": "Examples:",
                 "examples": ["- [EFG1](/locus/CR_07890W_A) - factor"]}
        ran = []

        def run(db, name, args):
            ran.append((name, args))
            return ("{}", [table]) if name == "genes_with_phenotype" else ("{}", [])

        monkeypatch.setattr(chat_tools, "run_tool_with_tables", run)
        monkeypatch.setattr(chat_tools, "phenotype_terms", lambda db, q, organism=None: {
            "observable": "virulence", "qualifier": "decreased", "mutant_type": "null"})
        scripted_model(monkeypatch, [{"content": "", "tool_calls": [tool_call("search_cgd", {"query": "virulence"})]},
                                     {"content": "Several papers name genes."}])
        result = chat_service.chat(None, ask("Which genes, when deleted, result in reduced virulence?"))
        assert ran[-1][0] == "genes_with_phenotype"
        assert result.reply.startswith("*Candida albicans* has 464 genes whose null mutants show decreased virulence")

    def test_server_searches_leave_out_filler_words(self):
        words = chat_service.FALLBACK_FILLER_RE.sub(" ", "Which genes, when deleted, result in reduced virulence?")
        assert "when" not in words and "reduced" not in words and "virulence" in words


def test_gene_answers_end_at_the_cites_line_and_lose_thus_clauses():
    text = ("FKS1 is a glucan synthase; its allele determines echinocandin sensitivity; thus, mutations in FKS1 "
            "can confer echinocandin resistance.\n\nCGD's description cites: [Mio et al. 1997](/reference/CAL1).\n\n"
            "[ALS3](/locus/C1_02420C_A) (gene page) and the supporting references provide the evidence.")
    assert chat_service._drop_conclusions(text) == (
        "FKS1 is a glucan synthase; its allele determines echinocandin sensitivity.\n\n"
        "CGD's description cites: [Mio et al. 1997](/reference/CAL1).")


def test_a_two_gene_answer_keeps_both_genes_up_to_its_last_cites_line():
    text = ("CDR1 is an ABC transporter.\n\nCGD's description cites: [A](/reference/CAL1).\n\n"
            "MDR1 is an MFS pump.\n\nCGD's description cites: [B](/reference/CAL2).\n\n[ALS3](/locus/X) note")
    assert chat_service._drop_conclusions(text) == text.rsplit("\n\n", 1)[0]


def test_bullets_restating_the_main_go_terms_go():
    text = ("FKS1 is a glucan synthase.\n\n**Main GO processes:** [cellular response to xenobiotic stimulus]"
            "(/go/GO:0071466), [fungal-type cell wall (1->3)-beta-D-glucan biosynthetic process](/go/GO:0071970).\n"
            "- cellular response to xenobiotic stimulus \n"
            "- fungal-type cell wall (1\u21923)-\u03b2-D-glucan biosynthetic process\n- binds Rho1")
    assert chat_service._drop_main_go_restatement(text).endswith("(/go/GO:0071970).\n- binds Rho1")


def test_gene_answers_lose_cgd_summaries_source_lines_and_inference_clauses():
    text = ("FKS1 determines echinocandin sensitivity, indicating that its mutations confer resistance.\n"
            "- Y257H - reported in C. albicans.\n\n"
            "These mutations are listed in CGD as being linked to reduced susceptibility.\n\n"
            "All of the above phenotypes are recorded for EFG1 null mutants in CGD.\n\n"
            "CGD source: [EFG1 gene summary](/locus/EFG1) and its phenotype annotations.")
    assert chat_service._drop_conclusions(text) == (
        "FKS1 determines echinocandin sensitivity.\n- Y257H - reported in C. albicans.")


def test_a_phenotype_lookup_that_found_nothing_is_no_source():
    empty = json.dumps({"organism": "Candida albicans SC5314", "gene_count": 0, "message": "No ..."})
    assert chat_tools.sources("genes_with_phenotype", {"observable": "x"}, empty) == []
    found = json.dumps({"observable": "virulence", "qualifier": "decreased", "gene_count": 464})
    assert chat_tools.sources("genes_with_phenotype", {}, found) == [
        {"label": "genes whose mutants show decreased virulence", "link": None}]


def test_a_long_phenotype_result_keeps_its_page_link_as_a_source(monkeypatch):
    anns = [{"phenotype": {"display_name": f"observable {i}"}, "qualifier": "decreased", "mutant_type": "null",
             "details": [{"property_type": "Condition", "property_value": "x" * 120}]} for i in range(60)]
    monkeypatch.setattr(chat_tools.locus_service, "get_locus_phenotype_details",
                        lambda db, gene: {"results": {"Candida albicans SC5314": {"annotations": anns}}})
    text, _ = chat_tools.run_tool_with_tables(None, "get_phenotypes", {"gene": "EFG1"})
    assert text.endswith("[truncated]")
    assert chat_tools.sources("get_phenotypes", {"gene": "EFG1"}, text) == [
        {"label": "EFG1 phenotypes", "link": "/locus/EFG1?tab=phenotype"}]


class TestAnswerContinuesAfterCites:
    def test_content_after_a_single_cites_line_stays_and_the_cites_line_moves_last(self):
        text = ("ERG11 is a demethylase.\n\nCGD's description cites: [Kelly et al. 1995](/reference/CAL1).\n\n"
                "Mutations associated with fluconazole resistance:\n- Y257H - in C. albicans\n\n"
                "[ALS3](/locus/C5_00660C_A) (gene page) and references give details.")
        assert chat_service._drop_conclusions(text) == (
            "ERG11 is a demethylase.\n\nMutations associated with fluconazole resistance:\n- Y257H - in C. albicans"
            "\n\nCGD's description cites: [Kelly et al. 1995](/reference/CAL1).")

    def test_a_phenotype_lookup_brings_the_gene_summary_and_its_go(self, enabled, monkeypatch):
        ran = []
        monkeypatch.setattr(chat_tools, "run_tool_with_tables",
                            lambda db, name, args: (ran.append(name), ("{}", []))[1])
        scripted_model(monkeypatch, [{"content": "", "tool_calls": [tool_call("get_phenotypes", {"gene": "EFG1"})]},
                                     {"content": "Phenotypes."}])
        chat_service.chat(None, ask("What phenotypes have been reported for an EFG1 null mutant?"))
        assert ran == ["get_phenotypes", "get_gene", "get_go_annotations"]

    def test_author_year_pmid_citations_get_cgd_links(self):
        refs = {"/reference/CAL1": {"label": "Nobile et al. 2012, PMID 22265407", "author": "Nobile",
                                    "numbers": {"2012", "22265407"}}}
        reply = "CGD's description cites: Nobile et al. 2012 (PMID 22265407) and Prasad et al. 1995 (PMID 7614555)."
        assert chat_service._clean_reply(reply, {"/reference/CAL1"}, references=refs) == (
            "CGD's description cites: [Nobile et al. 2012, PMID 22265407](/reference/CAL1) and Prasad et al. 1995 "
            "(PMID 7614555).")

    def test_a_paper_link_labelled_by_its_path_gets_cgd_label(self):
        refs = {"/reference/CAL1": {"label": "Kelly et al. 1995, PMID 7864896", "author": "Kelly",
                                    "numbers": {"1995", "7864896"}}}
        assert chat_service._clean_reply("See ([/reference/CAL1](/reference/CAL1)).", {"/reference/CAL1"},
                                         references=refs) == "See ([Kelly et al. 1995, PMID 7864896](/reference/CAL1))."


class TestSmallTidies:
    def test_pmid_then_reference_id_link_becomes_one_pmid_link(self):
        reply = "- T916C (Y257H) - in C. albicans (PMID 23216650) ([CAL0000158281](/reference/CAL0000158281))"
        assert chat_service._clean_reply(reply, {"/reference/CAL0000158281"}) == (
            "- T916C (Y257H) - in C. albicans ([PMID 23216650](/reference/CAL0000158281))")

    def test_bare_go_ids_from_the_lookup_get_links(self):
        reply = "Cdr1 mediates azole transport (GO:0045117, GO:0015903)."
        assert chat_service._clean_reply(reply, {"/go/GO:0045117"}) == (
            "Cdr1 mediates azole transport ([GO:0045117](/go/GO:0045117), GO:0015903).")

    def test_a_sentence_restating_the_main_go_terms_goes(self):
        text = ("FKS1 is a glucan synthase. Its protein participates in the cellular response to xenobiotic "
                "stimulus and the fungal-type cell wall (1\u21923)-beta-D-glucan biosynthetic process.\n\n"
                "**Main GO processes:** [cellular response to xenobiotic stimulus](/go/GO:0071466), "
                "[fungal-type cell wall (1->3)-beta-D-glucan biosynthetic process](/go/GO:0071970).")
        out = chat_service._drop_main_go_restatement(text)
        assert out.startswith("FKS1 is a glucan synthase.\n\n**Main GO processes:**")


class TestCitationsFromCgd:
    def test_reference_links_labelled_by_id_get_citations(self, monkeypatch):
        monkeypatch.setattr(chat_tools, "reference_labels", lambda db, ids: {
            "CAL0000158281": "Morio et al. 2010, PMID 23216650"})
        response = chat_service.ChatResponse(reply="- Y257H ([CAL0000158281](/reference/CAL0000158281)), "
                                                   "[CAL9](/reference/CAL9)", model="m")
        out = chat_service._with_reference_labels(None, response)
        assert out.reply == ("- Y257H ([Morio et al. 2010, PMID 23216650](/reference/CAL0000158281)), "
                             "[CAL9](/reference/CAL9)")

    def test_a_gene_answer_without_the_cites_line_gets_it(self, enabled, monkeypatch):
        gene = json.dumps({"Candida albicans SC5314": {"gene_name": "EFG1", "description_references": [
            {"label": "Lin et al. 2013, PMID 23637598", "link": "/reference/CAL1"},
            {"label": "Stoldt et al. 1997, PMID 9155024", "link": "/reference/CAL2"},
            {"label": "X et al. 2000", "link": "/reference/CAL3"}]}})
        monkeypatch.setattr(chat_tools, "run_tool_with_tables",
                            lambda db, name, args: (gene if name == "get_gene" else "{}", []))
        scripted_model(monkeypatch, [{"content": "", "tool_calls": [tool_call("get_gene", {"gene": "EFG1"})]},
                                     {"content": "EFG1 null mutants are viable."}])
        reply = chat_service.chat(None, ask("What phenotypes have been reported for an EFG1 null mutant?")).reply
        assert reply.endswith("CGD's description cites: [Lin et al. 2013, PMID 23637598](/reference/CAL1), "
                              "[Stoldt et al. 1997, PMID 9155024](/reference/CAL2).")


def test_a_references_line_without_papers_goes():
    text = ("FKS1 is a glucan synthase.\n\n**References**: [FKS1](/locus/C1_02420C_A) | [GO:0071466](/go/GO:0071466) "
            "(cellular response to xenobiotic stimulus).\n\nReferences: [Mio et al. 1997](/reference/CAL1)")
    assert chat_service._drop_conclusions(text) == (
        "FKS1 is a glucan synthase.\n\nReferences: [Mio et al. 1997](/reference/CAL1)")


def test_sentences_with_an_inference_word_go_from_gene_answers():
    text = ("FKS1 encodes the glucan synthase subunit. The protein is therefore a key target of echinocandins, "
            "and alterations modify susceptibility. It is induced in Spider biofilms.\n- a bullet thus kept")
    assert chat_service._drop_conclusions(text) == (
        "FKS1 encodes the glucan synthase subunit. It is induced in Spider biofilms.\n- a bullet thus kept")


def test_a_quoted_description_with_and_thus_stays():
    text = "Its protein has a role in assembly of box H/ACA snoRNPs and thus pre-rRNA processing."
    assert chat_service._drop_conclusions(text) == text


def test_a_conservation_question_keeps_the_genes_with_orthologs(monkeypatch):
    rows = [{"gene": "BCR1", "systematic_name": "CR_06440C_A", "link": "/locus/CR_06440C_A", "description": "TF"},
            {"gene": "ALS3", "systematic_name": "CR_07070C_A", "link": "/locus/CR_07070C_A", "description": "adhesin"}]
    table = chat_service.GeneTable(
        title="Genes annotated to single-species biofilm formation (GO:0044010) or its child terms",
        organism="Candida albicans SC5314", total=2, columns=[{"field": "gene", "header": "Gene"}], rows=rows,
        workbench="/gene-list-workbench?go=GO:0044010")
    monkeypatch.setattr(chat_tools, "orthologs_in", lambda db, names, species: (
        "Candida parapsilosis CDC317", {"CR_06440C_A": "CPAR2_100540"}))
    response = chat_service.ChatResponse(reply="Many biofilm genes.", tables=[table], model="m")
    out = chat_service._with_conservation(
        None, response, "Which genes involved in biofilm formation are conserved between Candida albicans and "
                        "Candida parapsilosis?")
    assert out.reply.startswith(
        "Of the 2 *Candida albicans* genes annotated to single-species biofilm formation "
        "([GO:0044010](/go/GO:0044010)) or its child terms, 1 has an ortholog in *Candida parapsilosis*")
    assert "- [BCR1](/locus/CR_06440C_A) (CR_06440C_A) - *Candida parapsilosis* ortholog: CPAR2_100540" in out.reply
    assert [r["gene"] for r in out.tables[0].rows] == ["BCR1"] and out.tables[0].workbench is None
    assert out.tables[0].columns[-1].header == "C. parapsilosis ortholog"
    # a question naming only the list's own species is left alone
    assert chat_service._with_conservation(None, response, "Which C. albicans biofilm genes are conserved?") is response


class TestPaperQuestions:
    def test_topic_words_of_a_papers_question(self):
        q = ("What are the five most recent publications in CGD related to BCR1 and biofilm formation? Please include "
             "titles, publication years, and PubMed IDs.")
        assert chat_service._paper_topic(q, "BCR1") == ["biofilm", "formation"]
        assert chat_service._paper_topic("What publications support the function of the EFG1 gene?", "EFG1") is None

    def test_the_paper_block_keeps_papers_on_the_topic(self, monkeypatch):
        papers = [{"citation": "Haroun M et al. (2026) Avian Candidiasis: A Review. Vet", "pmid": 1, "link": "/r/1"},
                  {"citation": "Goerlich K (2026) Biofilm regulators Wor3 and Bcr1. G3", "pmid": 2, "link": "/r/2"}]
        monkeypatch.setattr(chat_tools, "get_references", lambda db, gene, organism=None, limit=5: {
            "Candida albicans SC5314": {"reference_count": 167, "literature_page": "/locus/BCR1?tab=literature",
                                        "recent_papers": papers}})
        block = chat_tools.papers_block(None, "BCR1", topic=["biofilm", "formation"])
        assert "Avian" not in block and "PMID 2" in block and "biofilm or formation in the title" in block

    def test_no_server_paper_block_when_the_model_listed_papers(self):
        text = "- [A](/reference/CAL1)\n- [B](/reference/CAL2)\n- [C](/reference/CAL3)"
        assert chat_service._with_papers(text, ["CGD links 167 papers ..."]) == text


def test_generic_paper_link_labels_get_citations(monkeypatch):
    monkeypatch.setattr(chat_tools, "reference_labels", lambda db, ids: {
        "CAL0000270529": "Goerlich et al. 2026, PMID 42141906"})
    response = chat_service.ChatResponse(reply="Wor2 and Bcr1. PMID 42141906 - [link](/reference/CAL0000270529)",
                                         model="m")
    assert chat_service._with_reference_labels(None, response).reply == (
        "Wor2 and Bcr1. PMID 42141906 - [Goerlich et al. 2026, PMID 42141906](/reference/CAL0000270529)")


def test_a_gene_looked_up_under_several_names_is_one_source(enabled, monkeypatch):
    def run(db, name, args):
        link = f"/locus/{args['gene']}"
        return json.dumps({"Candida albicans SC5314": {"gene_name": "BCR1", "link": link}}), []

    monkeypatch.setattr(chat_tools, "run_tool_with_tables", run)
    scripted_model(monkeypatch, [
        {"content": "", "tool_calls": [tool_call("get_gene", {"gene": "BCR1"}),
                                       tool_call("get_gene", {"gene": "CR_06440C_A"}, "c2")]},
        {"content": "BCR1 is a factor."}])
    sources = chat_service.chat(None, ask("What is BCR1?")).sources
    assert [s.label for s in sources].count("BCR1 gene summary") == 1


def test_pleasantries_get_a_short_reply_without_the_model(enabled, monkeypatch):
    def no_model(*a, **k):
        raise AssertionError("the model was called")

    monkeypatch.setattr(chat_service, "_call_model", no_model)
    for text in ("thank you", "Thanks!", "ok", "Great, thanks.", "hi"):
        assert chat_service.chat(None, ask(text)).reply == chat_service.PLEASANTRY_REPLY
    assert not chat_service.PLEASANTRY_RE.match("thanks, and what does ALS3 do?")


def test_a_page_label_with_its_anchor_shows_the_page_title(monkeypatch):
    monkeypatch.setattr(chat_tools, "site_pages", lambda: {"/help/literature-topics": "Literature Topics"})
    reply = "Listed among the topics ([literature-topics#topics2](/help/literature-topics#topics2))."
    assert chat_service._clean_reply(reply, set()) == (
        "Listed among the topics ([Literature Topics](/help/literature-topics#topics2)).")


class TestSetsAndSeveralGenes:
    def test_a_both_sets_question_gets_the_genes_mentioning_all_words(self):
        rows = [{"gene": "SOD5", "systematic_name": "C2_00680C_A", "link": "/locus/C2_00680C_A",
                 "description": "Superoxide dismutase; protects against oxidative stress; induced by hyphal growth"},
                {"gene": "CAT1", "systematic_name": "C1_1", "link": "/locus/C1_1",
                 "description": "Catalase; oxidative"}]
        table = {"title": "Genes whose description mentions oxidative or hyphal",
                 "organism": "Candida albicans SC5314",
                 "total": 477, "rows": rows, "columns": [], "workbench": None,
                 "opening": "*Candida albicans* has 477 genes whose CGD descriptions mention oxidative or hyphal."}
        both = chat_service._all_words_table([table], "List genes upregulated during oxidative stress that are also "
                                                      "upregulated during hyphal growth")
        assert [r["gene"] for r in both["rows"]] == ["SOD5"]
        assert both["opening"].startswith("*Candida albicans* has 1 gene whose CGD descriptions mention both oxidative "
                                          "and hyphal (of the 477 that mention any of them).")
        assert "no searchable comparison of expression studies" in both["opening"]

    def test_answers_about_several_genes_get_no_one_gene_additions(self, enabled, monkeypatch):
        gene = json.dumps({"Candida albicans SC5314": {"gene_name": "SOD5", "description_references": [
            {"label": "Martchenko et al. 2004, PMID 1", "link": "/reference/CAL1"}]},
            "main_go_processes": "x"})
        monkeypatch.setattr(chat_tools, "run_tool_with_tables",
                            lambda db, name, args: (gene if name == "get_gene" else "{}", []))
        scripted_model(monkeypatch, [
            {"content": "", "tool_calls": [tool_call("get_gene", {"gene": "SOD5"}),
                                           tool_call("get_phenotypes", {"gene": "TSA1"}, "c2")]},
            {"content": "TSA1 null mutants show decreased resistance to chemicals."}])
        reply = chat_service.chat(None, ask("Do any of SOD5 and TSA1 matter for drug resistance?")).reply
        assert reply == "TSA1 null mutants show decreased resistance to chemicals."

    def test_question_filler_is_not_a_paper_topic(self):
        q = "Do any studies identify members of this set of genes as important for drug resistance?"
        assert chat_service._paper_topic(q, "SOD5") == ["drug", "resistance"]


def test_two_lists_of_a_both_sets_question_are_intersected(enabled, monkeypatch):
    def gene_list(title, total, names):
        return {"title": title, "organism": "Candida albicans SC5314", "total": total, "workbench": "/w",
                "columns": [{"field": "gene", "header": "Gene"}],
                "rows": [{"gene": n, "systematic_name": f"C_{n}", "link": f"/locus/C_{n}",
                          "description": f"{n} protein"} for n in names]}

    oxidative = gene_list("Genes annotated to response to oxidative stress (GO:0006979) or its child terms", 110,
                          ["CAP1", "PHO84", "NDT80"])
    hyphal = gene_list("Genes annotated to hyphal growth (GO:0030448)", 112, ["NDT80", "CDC42", "PHO84"])
    extra = gene_list("Genes whose description mentions oxidative or hyphal", 477, ["CAP1", "HWP1", "TSA1", "X", "Y"])
    calls = iter([("{}", [oxidative]), ("{}", [hyphal, extra])])
    monkeypatch.setattr(chat_tools, "run_tool_with_tables", lambda db, name, args: next(calls))
    scripted_model(monkeypatch, [
        {"content": "", "tool_calls": [tool_call("genes_with_go_term", {"goid": "GO:0006979"}),
                                       tool_call("genes_with_go_term", {"goid": "GO:0030448"}, "c2")]},
        {"content": "CAP1 is in both."}])
    result = chat_service.chat(None, ask("List the genes upregulated during oxidative stress that are also upregulated "
                                         "during hyphal growth"))
    assert result.reply.startswith(
        # the lists hold fewer rows than their totals here, so the overlap is a lower bound
        "*Candida albicans* has at least 2 genes in both lists: annotated to response to oxidative stress "
        "([GO:0006979](/go/GO:0006979)) or its child terms (110 genes) and annotated to hyphal growth "
        "([GO:0030448](/go/GO:0030448)) (112 genes).")
    assert "no searchable comparison of expression studies" in result.reply and "CAP1" not in result.reply
    assert [t.title for t in result.tables] == [
        "Genes in both: annotated to response to oxidative stress (GO:0006979) or its child terms and annotated "
        "to hyphal growth (GO:0030448)"]
    assert [r["gene"] for r in result.tables[0].rows] == ["PHO84", "NDT80"]


def test_both_sets_searches_leave_out_shared_expression_words(enabled, monkeypatch):
    searched = []
    monkeypatch.setattr(chat_tools, "run_tool_with_tables",
                        lambda db, name, args: (searched.append(args["keywords"]), ("{}", []))[1])
    scripted_model(monkeypatch, [
        {"content": "", "tool_calls": [tool_call("find_genes", {"keywords": "oxidative stress upregulated"}),
                                       tool_call("find_genes", {"keywords": "hyphal upregulated"}, "c2")]},
        {"content": "Genes."}])
    chat_service.chat(None, ask("List the genes upregulated during oxidative stress that are also upregulated during "
                                "hyphal growth"))
    assert searched == ["oxidative stress", "hyphal"]


def test_list_all_the_genes_counts_as_a_gene_list_question():
    assert chat_service.GENE_LIST_QUESTION_RE.search("List all the genes upregulated during oxidative stress")


def test_a_mixed_description_search_counts_only_for_the_other_condition():
    def rows(*pairs):
        return [{"gene": g, "systematic_name": f"C_{g}", "link": f"/locus/C_{g}", "description": d} for g, d in pairs]

    go = {"title": "Genes annotated to response to oxidative stress (GO:0006979) or its child terms", "total": 3,
          "organism": "Candida albicans SC5314", "columns": [], "workbench": "/w",
          "rows": rows(("CAP1", "bZIP factor; oxidative stress"),
                       ("TSA1", "peroxidase; oxidative stress; hyphal wall"), ("CAT1", "catalase; oxidative stress"))}
    search = {"title": "Genes whose description mentions oxidative or hyphal", "total": 3, "columns": [],
              "organism": "Candida albicans SC5314", "workbench": None,
              "rows": rows(("CAP1", "bZIP factor; oxidative stress"),
                           ("TSA1", "peroxidase; oxidative stress; hyphal wall"), ("HWP1", "hyphal wall protein"))}
    both = chat_service._two_lists_table([go, search], "genes in oxidative stress that are also in hyphal growth")
    assert [r["gene"] for r in both["rows"]] == ["TSA1"]
    assert "and whose description mentions hyphal (2 genes)" in both["opening"]


class TestFollowUpOnThePreviousList:
    def history(self, question):
        return [ChatMessage(role="user", content="Genes in both lists?"),
                ChatMessage(role="assistant", content="6 genes ...", genes=["C_SSK1", "C_CAP1", "C_HWP1"],
                            gene_list="Genes in both: A and B"),
                ChatMessage(role="user", content=question)]

    def test_a_drug_follow_up_checks_every_gene_of_the_previous_list(self, enabled, monkeypatch):
        monkeypatch.setattr(chat_tools, "phenotypes_of_genes", lambda db, names, observable, qualifier=None: {
            "C_CAP1": {"gene": "CAP1", "description": "bZIP factor", "organism_no": 3,
                       "annotations": {("decreased", "null", "menadione")}},
            "C_SSK1": {"gene": "SSK1", "description": "response regulator", "organism_no": 3,
                       "annotations": {("decreased", "null", "fluconazole"), ("decreased", "null", "voriconazole")}}})
        monkeypatch.setattr(chat_tools, "organism_label", lambda db, no: "Candida albicans SC5314")
        monkeypatch.setattr(chat_tools, "_gene_table", lambda db, title, org, genes, columns: {
            "title": title, "organism": org, "total": len(genes), "columns": [], "rows": genes, "workbench": None})

        def no_model(*a, **k):
            raise AssertionError("the model was called")

        monkeypatch.setattr(chat_service, "_call_model", no_model)
        result = chat_service.chat(None, self.history("Do any studies identify members of this set of genes as "
                                                      "important for drug resistance?"))
        assert result.reply.startswith("Of the 3 genes in the previous answer's list (genes in both: A and B), 1 has "
                                       "a curated mutant phenotype of altered resistance to an antifungal drug in CGD; "
                                       "1 more has one for other chemicals only.")
        assert "- [SSK1](/locus/C_SSK1) (C_SSK1) - fluconazole: decreased (null); voriconazole: decreased (null)" in (
            result.reply)
        assert [r["gene"] for r in result.tables[0].rows] == ["SSK1", "CAP1"]

    def test_other_follow_ups_go_to_the_model(self, enabled, monkeypatch):
        monkeypatch.setattr(chat_tools, "phenotype_terms", lambda db, q, organism=None: None)
        assert chat_service._answer_about_previous_list(None, self.history("Tell me more about these genes")) is None


class TestOneListForTwoSets:
    def phenotype_table(self):
        return chat_service.GeneTable(
            title="Genes whose null mutants show increased hyphal growth", organism="Candida albicans SC5314",
            total=3, columns=[{"field": "gene", "header": "Gene"}], workbench=None,
            rows=[{"gene": g, "systematic_name": f"C_{g}", "link": f"/locus/C_{g}", "description": f"{g} protein"}
                  for g in ("CPP1", "HOG1", "SAC6")])

    def test_the_go_term_looked_up_gives_the_second_list(self, monkeypatch):
        go = {"title": "Genes annotated to response to oxidative stress (GO:0006979) or its child terms", "total": 2,
              "organism": "Candida albicans SC5314", "columns": [], "workbench": "/w",
              "rows": [{"gene": g, "systematic_name": f"C_{g}", "link": f"/locus/C_{g}", "description": ""}
                       for g in ("HOG1", "CAP1")]}
        monkeypatch.setattr(chat_tools, "run_tool_with_tables", lambda db, name, args: ("{}", [go]))
        response = chat_service.ChatResponse(reply="Examples: ...", tables=[self.phenotype_table()], model="m",
                                             tools_used=[{"name": "get_go_term", "arguments": {"goid": "GO:0006979"}}])
        out = chat_service._with_second_list(None, response, "genes in oxidative stress that are also in hyphal growth")
        assert out.reply.startswith("*Candida albicans* has 1 gene in both lists")
        assert [r["gene"] for r in out.tables[0].rows] == ["HOG1"]

    def test_without_a_second_list_the_answer_says_so(self, monkeypatch):
        response = chat_service.ChatResponse(reply="Examples: ...", tables=[self.phenotype_table()], model="m")
        out = chat_service._with_second_list(None, response, "genes in oxidative stress that are also in hyphal growth")
        assert out.reply.startswith(chat_service.ONE_LIST_NOTE)

    def test_the_first_lists_opening_leads_when_two_lookups_gave_openings(self):
        a = "*Candida albicans* has 25 genes whose null mutants show increased hyphal growth in CGD's annotations."
        b = "*Candida albicans* has 3 genes whose null mutants show absent hyphal growth in CGD's annotations."
        out = chat_service._tidy_list_answer("Examples:\n- **CPP1** - phosphatase", {a, b},
                                             tables=[{"opening": a}])
        assert out.startswith(a)


def test_the_other_set_is_found_from_the_question_words(monkeypatch):
    first = chat_service.GeneTable(
        title="Genes annotated to response to oxidative stress (GO:0006979) or its child terms",
        organism="Candida albicans SC5314", total=3, columns=[{"field": "gene", "header": "Gene"}], workbench="/w",
        rows=[{"gene": g, "systematic_name": f"C_{g}", "link": f"/locus/C_{g}", "description": ""}
              for g in ("CAP1", "PHO84", "SAC6")])
    hyphal = {"title": "Genes annotated to hyphal growth (GO:0030448)", "organism": "Candida albicans SC5314",
              "total": 2, "columns": [], "workbench": "/w",
              "rows": [{"gene": g, "systematic_name": f"C_{g}", "link": f"/locus/C_{g}", "description": ""}
                       for g in ("PHO84", "SAC6")]}
    searched = []

    def run(db, name, args):
        searched.append((name, args.get("keywords")))
        return "{}", [hyphal] if name == "find_genes" else []

    monkeypatch.setattr(chat_tools, "run_tool_with_tables", run)
    q = "List all the genes upregulated during oxidative stress that are also upregulated during hyphal growth"
    assert chat_service._other_set_words(q, first.title) == "hyphal growth"
    out = chat_service._with_second_list(None, chat_service.ChatResponse(reply="x", tables=[first], model="m"), q)
    assert searched == [("find_genes", "hyphal growth")]
    assert out.reply.startswith("*Candida albicans* has 2 genes in both lists")
    assert [r["gene"] for r in out.tables[0].rows] == ["PHO84", "SAC6"]


def test_two_lists_of_the_same_set_are_not_an_overlap():
    go = {"title": "Genes annotated to response to oxidative stress (GO:0006979) or its child terms", "total": 1,
          "organism": "Candida albicans SC5314", "columns": [], "workbench": None,
          "rows": [{"gene": "CAP1", "systematic_name": "C_CAP1", "link": "/l", "description": "oxidative stress"}]}
    search = {**go, "title": "Genes whose description mentions oxidative or stress"}
    assert chat_service._two_lists_table([search, go], "genes in oxidative stress also in hyphal growth") is None


def test_list_filler_is_not_a_search_word():
    assert "list" in chat_tools.QUESTION_WORDS and "during" in chat_tools.QUESTION_WORDS


def test_a_description_overlap_is_not_intersected_again():
    table = chat_service.GeneTable(title="Genes whose description mentions oxidative and stress and hyphal",
                                   organism="Candida albicans SC5314", total=1, columns=[], workbench=None,
                                   rows=[{"gene": "SOD5", "systematic_name": "C_SOD5", "link": "/l"}])
    response = chat_service.ChatResponse(reply="x", tables=[table], model="m")
    assert chat_service._with_second_list(None, response, "genes in oxidative stress also in hyphal") is response


class TestDrugAnswersForAGene:
    def test_the_drug_block_lists_antifungals_first(self, monkeypatch):
        monkeypatch.setattr(chat_tools, "get_gene", lambda db, gene, organism=None: {
            "Candida albicans SC5314": {"gene_name": "CAP1", "systematic_name": "C3_02220W_A"}})
        monkeypatch.setattr(chat_tools, "phenotypes_of_genes", lambda db, names, observable, qualifier=None: {
            "C3_02220W_A": {"gene": "CAP1", "description": "", "organism_no": 3, "annotations": {
                ("increased", "gain of function", "fluconazole"), ("decreased", "null", "flucytosine"),
                ("increased", "activation", "cadmium")}}})
        assert chat_service._drug_block(None, "CAP1") == (
            "**Chemicals in CGD's phenotype annotations for CAP1:** fluconazole: increased (gain of function); "
            "flucytosine: decreased (null). Other chemicals: cadmium. The gene's phenotype tab has the conditions "
            "and references.")

    def test_the_model_drug_section_gives_way_to_the_drug_block(self):
        text = ("CAP1 is a bZIP factor.\n\nDrug responses\n\nThe mutant data show:\n- Amphotericin B - more drug."
                "\n\n**Main GO processes:** [x](/go/1).\n\nCGD's description cites: A.")
        out = chat_service._drop_drug_section(text)
        assert out == "CAP1 is a bZIP factor.\n\n**Main GO processes:** [x](/go/1).\n\nCGD's description cites: A."

    def test_reflecting_clauses_go(self):
        text = "CAP1 mutants show altered resistance to chemicals, reflecting a broader role in xenobiotic response."
        assert chat_service._drop_conclusions(text) == "CAP1 mutants show altered resistance to chemicals."


def test_old_assembly_features_are_not_in_go_lists():
    assert chat_tools._old_assembly_name("orf19.3524") and chat_tools._old_assembly_name("ORF21.10")
    assert not chat_tools._old_assembly_name("C2_04930C_A") and not chat_tools._old_assembly_name(None)


class TestTopicPapersAndCoexpression:
    def test_a_named_literature_topic_filters_by_tags(self, monkeypatch):
        refs = [{"citation": "Thomas DP et al. (2006) Proteomics of biofilms. Eukaryot Cell", "pubmed": 1,
                 "dbxref_id": "CAL1", "year": 2006, "topics": ["Biofilms"], "other_genes": ["ADH1", "ENO1"]},
                {"citation": "Hua X et al. (2009) Strains associated with keratomycosis. Mol Vis", "pubmed": 2,
                 "dbxref_id": "CAL2", "year": 2009, "topics": ["Virulence"], "other_genes": []}]
        monkeypatch.setattr(chat_tools.locus_service, "get_locus_references", lambda db, gene: {"results": {
            "Candida albicans SC5314": {"references": refs, "topic_groups": [
                {"topics": [{"topic_name": "Biofilms", "count": 1}, {"topic_name": "Virulence", "count": 1}]}]}}})
        block = chat_tools.papers_block(None, "GRP2", topic=["biofilms"])
        assert 'tagged with the literature topic "Biofilms"' in block
        assert "Thomas DP et al. 2006, PMID 1" in block and "keratomycosis" not in block
        assert "other genes: ADH1, ENO1" in block

    def test_topic_filler_is_not_a_paper_topic(self):
        q = 'Which genes in the GRP2 literature topic tags are associated with "biofilms"?'
        assert chat_service._paper_topic(q, "GRP2") == ["biofilms"]

    def test_coexpressed_genes_give_an_opening_and_table(self, monkeypatch):
        from cgd.api.services import gene_list_network_service
        monkeypatch.setattr(gene_list_network_service, "coexpressed_genes", lambda db, gene, org, top: {
            "genes": [{"feature_name": "C2_00680C_A", "gene_name": "SOD5", "score": None},
                      {"feature_name": "C1_1", "gene_name": "ATO1", "score": 1.49}]})
        monkeypatch.setattr(chat_tools, "_gene_table", lambda db, title, org, genes, columns, workbench=None: {
            "title": title, "organism": org, "total": len(genes), "columns": [], "workbench": workbench,
            "rows": [{"gene": g["gene"], "systematic_name": g["feature_name"], "link": "/l", "description": "",
                      "score": g["score"]} for g in genes]})

        class DB:
            def query(self, *a):
                class Q:
                    def filter(self, *a):
                        return self

                    def scalar(self):
                        return "Candida albicans SC5314"
                return Q()

        out = chat_tools.get_coexpressed_genes(DB(), "SOD5")
        assert out["opening"].startswith("*Candida albicans* has 1 genes listed as most co-expressed with SOD5")
        assert out["_tables"][0]["workbench"].startswith("/gene-list-workbench?coexpressed=SOD5")


def test_a_literature_question_answered_by_site_searches_gets_the_paper_block(enabled, monkeypatch):
    monkeypatch.setattr(chat_tools, "run_tool_with_tables", lambda db, name, args: ("{}", []))
    monkeypatch.setattr(chat_tools, "papers_block", lambda db, gene, organism=None, topic=None: (
        f'CGD links 38 papers to {gene}; 5 are tagged with the literature topic "Biofilms"' if topic else None))
    scripted_model(monkeypatch, [{"content": "", "tool_calls": [tool_call("search_cgd", {"query": "GRP2 biofilms"})]},
                                 {"content": "Only GRP2."}])
    reply = chat_service.chat(None, ask('Which genes in the GRP2 literature topic tags are associated with '
                                        '"biofilms"?')).reply
    assert reply.startswith('CGD links 38 papers to GRP2; 5 are tagged with the literature topic "Biofilms"')


def test_a_leaked_tool_call_goes():
    reply = ('GRP2 has 5 papers tagged Biofilms【functions.the literature to=assistant<|channel|>commentary '
             '<|message|>{"gene": "GRP2"}\n\nCGD links 38 papers.')
    assert chat_service._clean_reply(reply, set()) == "GRP2 has 5 papers tagged Biofilms\n\nCGD links 38 papers."


def test_a_leaked_calls_json_lines_go():
    reply = ('GRP2 has the topic tag Biofilms【functions.x <|channel|>commentary <|message|>{\n"gene": "GRP2",\n'
             '"organism": "Candida albicans"\n}\n\nCGD links 38 papers.')
    assert chat_service._clean_reply(reply, set()) == "GRP2 has the topic tag Biofilms\n\nCGD links 38 papers."


def test_claims_that_cgd_lacks_data_go_when_the_server_adds_it():
    text = ("GRP2 has 5 papers tagged Biofilms. However, CGD does not provide a list of other genes in these tags, "
            "so no additional genes can be identified from the current data.\n\nCGD's description cites: A.")
    expected = "GRP2 has 5 papers tagged Biofilms.\n\nCGD's description cites: A."
    assert chat_service._drop_missing_claims(text) == expected


class TestEvidenceDrugTopicsAndTermTopics:
    def test_topic_questions_about_a_term_get_the_server_answer(self, enabled, monkeypatch):
        monkeypatch.setattr(chat_tools, "literature_topics_for_term", lambda db, term: {
            "term": term, "papers": 1698,
            "topics": [{"topic": "Sensitivity/response to drugs/other treatments", "papers": 451},
                       {"topic": "Mutants/Phenotypes", "papers": 173}]})
        monkeypatch.setattr(chat_tools, "site_pages", lambda: {"/help/literature-topics": "Literature Guide"})

        def no_model(*a, **k):
            raise AssertionError("the model was called")

        monkeypatch.setattr(chat_service, "_call_model", no_model)
        reply = chat_service.chat(None, ask("Which literature topic tags are associated with a particular chemical "
                                            "treatment (such as fluconazole)?")).reply
        assert reply.startswith('Of the 1,698 CGD papers with "fluconazole" in the title, the literature topics '
                                "curators tagged most often (papers per topic): Sensitivity/response to drugs/other "
                                "treatments (451); Mutants/Phenotypes (173).")

    def test_evidence_questions_are_recognized(self):
        q = "Which papers support the annotation of GLR1? What evidence codes are used (such as IMP, IDA)?"
        assert chat_service.EVIDENCE_QUESTION_RE.search(q)

    def test_drug_questions_use_the_drug_literature_topic(self, monkeypatch):
        refs = [{"citation": "Luther CH et al. (2023) Sky1 and Sky2 kinases. Front Cell", "pubmed": 1,
                 "dbxref_id": "CAL1", "year": 2023, "topics": [chat_tools.DRUG_TOPIC], "other_genes": []},
                {"citation": "Hidalgo-Vico S et al. (2024) Resistant to bile salts. Fungal Genet", "pubmed": 2,
                 "dbxref_id": "CAL2", "year": 2024, "topics": ["Mutants/Phenotypes"], "other_genes": []}]
        monkeypatch.setattr(chat_tools.locus_service, "get_locus_references", lambda db, gene: {"results": {
            "Candida albicans SC5314": {"references": refs, "topic_groups": [{"topics": [
                {"topic_name": chat_tools.DRUG_TOPIC, "count": 1},
                {"topic_name": "Mutants/Phenotypes", "count": 1}]}]}}})
        block = chat_tools.papers_block(None, "WOR1", topic=["drug", "resistance"])
        assert f'tagged with the literature topic "{chat_tools.DRUG_TOPIC}"' in block and "bile" not in block

    def test_currently_lacks_claims_go(self):
        assert chat_service._drop_missing_claims("WOR1 is a regulator. CGD does not currently have any curated "
                                                 "studies on it.") == "WOR1 is a regulator."


def test_model_topic_counts_give_way_to_the_topic_paper_block():
    block = 'CGD links 118 papers to WOR1; 4 are tagged with the literature topic "Drugs":\n- [A](/reference/CAL1)'
    text = ("CGD's literature-topic analysis for WOR1 shows the topic Drugs (15 papers total, 5 of which are in this "
            "topic). WOR1 is a regulator.\n\nCGD's description cites: X.")
    out = chat_service._with_papers(text, [block])
    assert "15 papers" not in out and out == f"WOR1 is a regulator.\n\n{block}\n\nCGD's description cites: X."
    assert chat_service._drop_conclusions("WOR1 is a regulator. This indicates links to drugs.") == (
        "WOR1 is a regulator.")


def test_papers_lead_when_the_model_wrote_no_opening():
    block = "CGD links 118 papers to WOR1; 4 are tagged:\n- [A](/reference/CAL1)"
    text = "**Chemicals in CGD's phenotype annotations for WOR1:** none.\n\n**Main GO processes:** x."
    assert chat_service._with_papers(text, [block]) == f"{block}\n\n{text}"


def test_has_no_studies_claims_go_when_papers_are_added():
    text = "In other words, CGD currently has no studies that directly associate WOR1 with drug resistance."
    assert chat_service._drop_missing_claims(text) == ""
    assert chat_service._drop_missing_claims("CGD has no papers that link WOR1 to azoles. WOR1 is a factor.") == (
        "WOR1 is a factor.")


def test_the_model_narrating_its_empty_searches_goes():
    text = ("CGD's literature search for \u201cWOR1 drug resistance\u201d (including the term \u201cfluconazole\u201d) "
            "returned no results. WOR1 is a regulator.")
    assert chat_service._drop_missing_claims(text) == "WOR1 is a regulator."


def test_a_sentence_repeating_the_cites_line_goes():
    text = ("GLR1 is a glutathione reductase. Its description in CGD cites: [Shirtliff et al. 2009, PMID 1]"
            "(/reference/CAL1) and [Alarco et al. 1999, PMID 2](/reference/CAL2).\n\n"
            "CGD's description cites: [Shirtliff et al. 2009, PMID 1](/reference/CAL1), "
            "[Alarco et al. 1999, PMID 2](/reference/CAL2).")
    assert chat_service._drop_repeated_cites(text) == (
        "GLR1 is a glutathione reductase.\n\nCGD's description cites: "
        "[Shirtliff et al. 2009, PMID 1](/reference/CAL1), [Alarco et al. 1999, PMID 2](/reference/CAL2).")


def test_synteny_questions_get_the_synteny_browser_data(enabled, monkeypatch):
    from cgd.api.services import synteny_service

    def gene(name, cluster=None, query=False):
        return {"feature_name": name, "gene_name": name, "ortholog_id": cluster, "is_query": query}

    trio = [gene("RAD54", "c1"), gene("KAR9", "q", True), gene("ACT1", "c2")]
    monkeypatch.setattr(synteny_service, "get_synteny_data", lambda db, name, flank: {"synteny_regions": {
        "Saccharomyces cerevisiae": {"is_reference": True, "genes": [gene("KAR9", "q", True), gene("Y", "y")]},
        "Candida albicans SC5314": {"is_reference": False, "genes": trio},
        "Candida dubliniensis CD36": {"is_reference": False, "genes": trio},
        "Candida glabrata CBS138": {"is_reference": False, "genes": [gene("KAR9", "q", True), gene("X", "z")]}}})

    def no_model(*a, **k):
        raise AssertionError("the model was called")

    monkeypatch.setattr(chat_service, "_call_model", no_model)
    reply = chat_service.chat(None, ask("Which genes share conserved synteny with KAR9?")).reply
    assert reply.startswith("Of the 2 genes flanking KAR9 in *Candida albicans*")
    assert "- *Candida dubliniensis* (KAR9): 2 of 2 - RAD54, ACT1" in reply
    assert "- *Candida glabrata* (KAR9): 0 of 2" in reply


class TestLinkTidies:
    def test_singular_main_go_line_is_the_models_own(self):
        line = "**Main GO processes:** [GPI anchor biosynthetic process](/go/GO:0006506)."
        reply = "GWT1 orthologs.\n\n**Main GO process:** GPI anchor biosynthetic process /go/GO:0006506."
        out = chat_service._clean_reply(reply, {"/go/GO:0006506"}, main_go={line})
        assert out.count("Main GO") == 1 and line in out

    def test_a_repeated_link_and_path_labels_are_tidied(self):
        links = {"/reference/CAL1", "/locus/ACT1?tab=homology", "/go/GO:0006506"}
        reply = ("CGD's description cites: [CGD et al. 2010](/reference/CAL1) [CGD et al. 2010](/reference/CAL1). "
                 "See [/locus/ACT1?tab=homology](/locus/ACT1?tab=homology) and [/go/GO:0006506](/go/GO:0006506).")
        assert chat_service._clean_reply(reply, links) == (
            "CGD's description cites: [CGD et al. 2010](/reference/CAL1). See [ACT1 homology tab]"
            "(/locus/ACT1?tab=homology) and [GO:0006506](/go/GO:0006506).")

    def test_unlinked_pmid_citations_get_links_from_the_reference_table(self, monkeypatch):
        monkeypatch.setattr(chat_tools, "references_by_pmid", lambda db, pmids: {
            22265407: ("CAL1", "Nobile et al. 2012, PMID 22265407")})
        response = chat_service.ChatResponse(reply="cites: Nobile et al. 2012 (PMID 22265407) and Anderson et al. "
                                                   "1986 (PMID 3540192).", model="m")
        assert chat_service._with_pmid_links(None, response).reply == (
            "cites: [Nobile et al. 2012, PMID 22265407](/reference/CAL1) and Anderson et al. 1986 (PMID 3540192).")


class TestHelpAnswers:
    def test_a_cut_off_help_search_is_still_a_source(self):
        cut = '{"query": "GO Term Finder", "results": [{"page": "x", "text": "long..." [truncated]'
        assert chat_tools.sources("search_help", {"query": "GO Term Finder"}, cut) == [
            {"label": "CGD help pages: GO Term Finder", "link": None}]

    def test_escaped_bracket_paths_become_links_and_tools_get_their_page(self, monkeypatch):
        monkeypatch.setattr(chat_tools, "site_pages", lambda: {
            "/help/batch-download": "CGD Help: Batch Download", "/batch-download": "Batch Download",
            "/download": "Download Data"})
        reply = "Go to the help page Batch Download \\[/help/batch-download\\]. Files are on \\[/download\\]."
        out = chat_service._clean_reply(reply, set())
        assert "[CGD Help: Batch Download](/help/batch-download)" in out and "[Download Data](/download)" in out
        assert out.endswith("Open the tool: [Batch Download](/batch-download).")


class TestRealIdsAndToolPages:
    def test_real_cgd_ids_are_kept_and_invented_ones_go(self, monkeypatch):
        monkeypatch.setattr(chat_tools, "existing_systematic_names", lambda db, names: {"cr_07070c_a"})
        text = "Use names (e.g., ALS3 or CR_07070C_A); not CDC28 (orf19.1234)."
        known = chat_service._real_ids(object(), text, set())
        assert known == {"cr_07070c_a"}
        assert chat_service._drop_unknown_ids(text, known) == "Use names (e.g., ALS3 or CR_07070C_A); not CDC28."

    def test_leftovers_of_a_removed_example_are_tidied(self):
        assert chat_service._drop_unknown_ids("Enter a name (e.g., ALS3 or `orf19.9999`).", set()) == (
            "Enter a name (e.g., ALS3).")

    def test_tool_pages_outside_the_help_index_are_known(self, monkeypatch):
        monkeypatch.setattr(chat_tools, "_help_sections", lambda: ([{"path": "/help/go-term-finder",
                                                                     "title": "CGD Help: GO Term Finder"}], {}))
        pages = chat_tools.site_pages()
        assert pages["/go-term-finder"] == "GO Term Finder" and pages["/help/go-term-finder"] == "GO Term Finder"


def test_emphasis_tidy_keeps_list_indentation():
    text = "- Get the target sequence\n  - Use the Gene/Sequence Resources tool.\n- Enter   the target"
    assert chat_service._tidy_emphasis(text) == (
        "- Get the target sequence\n  - Use the Gene/Sequence Resources tool.\n- Enter the target")


def test_a_path_in_code_formatting_becomes_a_link(monkeypatch):
    monkeypatch.setattr(chat_tools, "site_pages", lambda: {"/help/batch-download": "Batch Download",
                                                           "/batch-download": "Batch Download"})
    out = chat_service._clean_reply("Open the help page - `/help/batch-download`.", set())
    assert "[Batch Download](/help/batch-download)" in out and "`" not in out


def test_tool_howto_questions_are_answered_from_the_help_page(enabled, monkeypatch):
    sections = [{"path": "/help/crispr", "section": "Overview", "anchor": "overview",
                 "text": "The CRISPR Guide RNA Designer designs sgRNAs for Candida. It ranks guides."},
                {"path": "/help/crispr", "section": "Quick Start", "anchor": "quick-start",
                 "text": "Enter your target: a gene name or DNA. Click \"Design Guides\"."},
                {"path": "/help/crispr", "section": "Warning Flags", "anchor": "flags", "text": "Flags mean ..."}]
    monkeypatch.setattr(chat_tools, "_help_sections", lambda: (sections, {}))
    monkeypatch.setattr(chat_tools, "site_pages", lambda: {"/help/crispr": "About the CRISPR Guide RNA Designer",
                                                           "/crispr": "CRISPR Guide RNA Designer"})

    def no_model(*a, **k):
        raise AssertionError("the model was called")

    monkeypatch.setattr(chat_service, "_call_model", no_model)
    reply = chat_service.chat(None, ask("How to design CRISPR sgRNA for a specific Candida gene?")).reply
    assert reply.startswith("From CGD's [CRISPR Guide RNA Designer help page](/help/crispr): The CRISPR Guide RNA "
                            "Designer designs sgRNAs for Candida.")
    assert '- **[Quick Start](/help/crispr#quick-start):** Enter your target: a gene name or DNA. Click "Design ' \
        'Guides".' in reply
    assert "Warning Flags" not in reply and reply.endswith("Open the tool: [CRISPR Guide RNA Designer](/crispr).")


def test_howto_steps_split_at_step_marks_and_run_on_labels():
    head, steps = chat_service._howto_steps("The query page has options. Step 1: Choose Strain: Pick one. "
                                            "Step 2: Enter your gene(s): Type them. Step 3: Choose your ontology.")
    assert head == "The query page has options."
    assert steps == ["Step 1: Choose Strain: Pick one.", "Step 2: Enter your gene(s): Type them.",
                     "Step 3: Choose your ontology."]
    head, steps = chat_service._howto_steps(
        "Enter your target: Provide a gene name or paste a DNA sequence directly Select organism: Choose the species "
        "Configure CRISPR system: Select your PAM Click \"Design Guides\": The tool ranks guides")
    assert head == "" and steps == ["Enter your target: Provide a gene name or paste a DNA sequence directly",
                                    "Select organism: Choose the species", "Configure CRISPR system: Select your PAM",
                                    "Click \"Design Guides\": The tool ranks guides"]
    assert chat_service._howto_steps("Plain prose: one label only.") == ("Plain prose: one label only.", [])


def test_howto_lead_starts_where_the_intro_names_the_tool():
    text = ("The GO project gives a common language. Genes are annotated to granular terms. However, it is useful to "
            "move up the GO tree to find parent terms genes share. The GO Term Finder tool allows you to do this. "
            "It is described in Boyle et al (2004).")
    assert chat_service._howto_lead(text, "GO Term Finder") == (
        "It is useful to move up the GO tree to find parent terms genes share. The GO Term Finder tool allows you to "
        "do this. It is described in Boyle et al (2004).")
    opening = "This resource allows retrieval of sequences and GO annotations. CGD's Batch Download tool and others."
    assert chat_service._howto_lead(opening, "Batch Download") == opening


def test_old_name_question_is_answered_by_the_server(monkeypatch):
    gene = {"Candida albicans SC5314": {
        "gene_name": "EFG1", "systematic_name": "CR_07890W_A", "cgdid": "CAL0000201973", "link": "/locus/EFG1",
        "aliases": ["CR_07890W_B", "CR_07890W"], "description": "bHLH transcription factor; hyphal growth",
        "description_references": [{"label": "Lin et al. 2013, PMID 23637598", "link": "/reference/CAL1"}]}}
    monkeypatch.setattr(chat_tools, "get_gene", lambda db, g, o=None: gene)
    monkeypatch.setattr(chat_tools, "get_go_annotations",
                        lambda *a, **k: {"Candida albicans SC5314": {"main_go_processes": "**Main GO processes:** x."}})
    q = "Which gene corresponds to orf19.610, and what is its current Assembly 22 identifier?"
    reply = chat_service._answer_old_name(None, q).reply
    assert reply.startswith("**orf19.610** is the Assembly 19 name of **[EFG1](/locus/EFG1)**. Its current Assembly "
                            "22 systematic name is CR_07890W_A (allele B: CR_07890W_B); its CGDID is CAL0000201973.")
    assert "CGD's description: bHLH" in reply and "**Main GO processes:** x." in reply
    assert reply.endswith("CGD's description cites: [Lin et al. 2013, PMID 23637598](/reference/CAL1).")
    assert chat_service._answer_old_name(None, "What does orf19.610 do?") is None


def test_allele_concept_question_quotes_the_help_pages(monkeypatch):
    sections = [{"path": "/nomenclature", "section": "", "text": "Contents: haplotype names"},
                {"path": "/nomenclature", "section": "Format", "text": "Names are positional. The name ends with "
                 "the haplotype (A or B). For example, C4_03570W_A is haplotype A. Numbers increase by 10."},
                {"path": "/help/crispr", "section": "Diploid Genome Handling", "text": "C. albicans SC5314 is diploid "
                 "with A and B allele chromosomes. The tool identifies allelic pairs."}]
    monkeypatch.setattr(chat_tools, "_help_sections", lambda: (sections, {}))
    monkeypatch.setattr(chat_tools, "site_pages", lambda: {"/nomenclature": "Gene Nomenclature"})
    reply = chat_service._answer_alleles_concept(
        None, "What is the difference between the A and B alleles of a C. albicans gene?").reply
    assert "- **Gene names** ([Gene Nomenclature](/nomenclature)): The name ends with the haplotype (A or B). For " \
        "example, C4_03570W_A is haplotype A." in reply
    assert "- **CRISPR Guide RNA Designer** ([CRISPR Guide RNA Designer](/help/crispr)): C. albicans SC5314 is " \
        "diploid with A and B allele chromosomes. The tool identifies allelic pairs." in reply
    assert chat_service._answer_alleles_concept(None, "How do the ALS3 A and B alleles differ?") is None


def test_qualifier_question_gets_cgds_rule_and_experimental_go(monkeypatch):
    from cgd.schemas.chat_schema import ChatResponse
    monkeypatch.setattr(chat_tools, "get_gene", lambda db, g, o=None: {"Candida albicans SC5314": {
        "gene_name": "EFG1", "systematic_name": "CR_07890W_A", "qualifier": "Verified", "link": "/locus/EFG1",
        "description": "bHLH transcription factor",
        "description_references": [{"label": "Lin et al. 2013, PMID 23637598", "link": "/reference/CAL1"}]}})
    monkeypatch.setattr(chat_tools, "get_go_annotations", lambda db, g, o=None: {"Candida albicans SC5314": {
        "go_page": "/locus/EFG1?tab=go", "main_go_processes": "**Main GO processes:** x.",
        "biological_process": [{"term": "phenotypic switching", "link": "/go/GO:1", "evidence": ["IGI", "IMP"]},
                               {"term": "growth", "link": "/go/GO:2", "evidence": ["IEA"]}],
        "molecular_function": [{"term": "DNA binding", "link": "/go/GO:3", "evidence": ["IDA", "ISS"]}]}})
    monkeypatch.setattr(chat_tools, "_help_sections", lambda: ([{
        "path": "/help/feature-search", "section": "Properties", "anchor": "props",
        "text": "ORFs are labeled as Verified if there is experimental characterization (curated GO terms with "
                "experimental evidence codes)."}], {}))
    reply = ("EFG1 (CR_07890W_A) is a **Verified** ORF.\n\n- [Lin et al. 2013](/reference/CAL1) - functional "
             "analysis of EFG1.\n\n**References:** [Lin](/reference/CAL1).")
    out = chat_service._with_qualifier_evidence(None, ChatResponse(reply=reply, model="m"),
                                                "Is EFG1 a verified or uncharacterized ORF, and what evidence?").reply
    assert out == (
        "**EFG1 (CR_07890W_A)** is a **Verified** ORF in *Candida albicans* SC5314.\n\n"
        "**How CGD assigns Verified:** ORFs are labeled as Verified if "
        "there is experimental characterization (curated GO terms with experimental evidence codes). ([CGD help]"
        "(/help/feature-search#props))\n\n**EFG1's experimental GO evidence:** 2 of its 3 GO terms have experimental "
        "evidence codes, such as [phenotypic switching](/go/GO:1) (IGI, IMP), [DNA binding](/go/GO:3) (IDA); all are "
        "on its [GO tab](/locus/EFG1?tab=go).\n\nCGD's description: bHLH transcription factor\n\n**Main GO "
        "processes:** x.\n\nCGD's description cites: [Lin et al. 2013, PMID 23637598](/reference/CAL1).")


def test_repeated_systematic_name_line_is_dropped():
    text = "**ERG11 (C5_00660C_A)** is a Verified ORF.\n\n**Systematic name:** C5_00660C_A\n\n**Aliases:** ERG16"
    assert chat_service._drop_repeated_systematic_line(text) == (
        "**ERG11 (C5_00660C_A)** is a Verified ORF.\n\n**Aliases:** ERG16")
    assert chat_service._drop_repeated_systematic_line(text + "\n\n**Systematic name:** C5_00660C_A.") == (
        "**ERG11 (C5_00660C_A)** is a Verified ORF.\n\n**Aliases:** ERG16")
    other = "**ERG11** is a Verified ORF.\n\n**Systematic name:** C5_00660C_A"
    assert chat_service._drop_repeated_systematic_line(other) == other


def test_dubious_gene_gets_cgds_rule_without_go_evidence(monkeypatch):
    from cgd.schemas.chat_schema import ChatResponse
    monkeypatch.setattr(chat_tools, "get_gene", lambda db, g, o=None: {"Candida albicans SC5314": {
        "gene_name": None, "systematic_name": "C1_00010W_A", "qualifier": "Dubious"}})
    monkeypatch.setattr(chat_tools, "get_go_annotations", lambda db, g, o=None: {"Candida albicans SC5314": {}})
    monkeypatch.setattr(chat_tools, "_help_sections", lambda: ([{
        "path": "/help/locus", "section": "Basic", "text": "Dubious genes are unlikely to encode a product."}], {}))
    reply = "C1_00010W_A is a Dubious ORF, meaning it is considered uncharacterized.\n\nSee: [C1_00010W_A](/locus/x)."
    out = chat_service._with_qualifier_evidence(None, ChatResponse(reply=reply, model="m"),
                                                "Is C1_00010W_A verified or uncharacterized?").reply
    assert out == ("**C1_00010W_A** is a **Dubious** ORF in *Candida albicans* SC5314.\n\n**How CGD assigns "
                   "Dubious:** Dubious genes are unlikely to encode a product. ([CGD help](/help/locus))")


def test_inline_latex_becomes_plain_text():
    out = chat_service._clean_reply("A novel serine-tRNA\\(^\\text{CAG}\\) carries G33.", set())
    assert out == "A novel serine-tRNA(CAG) carries G33."


def test_description_cites_label_and_model_location(monkeypatch):
    assert chat_service.DESCRIPTION_CITES_LABEL_RE.sub("See:", "CGD’s description cites: [CUG](/help/x).") == \
        "See: [CUG](/help/x)."
    text = ("**HWP1** (systematic name C4_03570W_A) - a Verified ORF - is located on chromosome 4, positions "
            "762 835-764 739 on the Watson strand. Its coding sequence is 1 905 bp long.\n\n**Location of HWP1:** x")
    out = chat_service._comma_numbers(chat_service._drop_model_location(text))
    assert out == ("**HWP1** (systematic name C4_03570W_A) - a Verified ORF. Its coding sequence is 1,905 bp long."
                   "\n\n**Location of HWP1:** x")
    assert chat_service._comma_numbers("chromosome 3, 1 146 044-1 150 549") == "chromosome 3, 1,146,044-1,150,549"


def test_nearby_genes_answer(monkeypatch):
    data = {"gene": "CDR1", "systematic_name": "C3_05220W_A", "link": "/locus/CDR1", "distance": "10.0 kb",
            "location": {"chromosome": "chromosome 3", "start": 1146044, "stop": 1150549, "strand": "Watson"},
            "window": {"start": 1136044, "stop": 1160549}, "genome_browser": "/jbrowse2/?loc=x", "total": 2,
            "genes": [{"feature_name": "C3_05210C_A", "gene": None, "distance": "1.2 kb upstream", "strand": "Crick"},
                      {"feature_name": "C3_05230W_A", "gene": "ABC1", "distance": "3.0 kb downstream",
                       "strand": "Watson"}], "table": None}
    monkeypatch.setattr(chat_tools, "genes_near", lambda db, g, d=10000, o=None: data)
    reply = chat_service._answer_nearby(None, "Which genes lie within 10 kb of CDR1?").reply
    assert reply.startswith("**2 genes** lie within 10.0 kb of **[CDR1](/locus/CDR1)** (C3_05220W_A; chromosome 3, "
                            "1,146,044-1,150,549, Watson strand). The window searched is chromosome 3, "
                            "1,136,044-1,160,549 ([genome browser](/jbrowse2/?loc=x)).")
    assert "- [C3_05210C_A](/locus/C3_05210C_A): 1.2 kb upstream, Crick strand" in reply
    assert "- [ABC1](/locus/C3_05230W_A) (C3_05230W_A): 3.0 kb downstream, Watson strand" in reply
    assert chat_service._answer_nearby(None, "What are the neighboring genes of KAR9?") is None


def test_bulk_download_answer_names_real_files():
    reply = chat_service._answer_bulk_download(
        None, "How do I download the protein sequences for all C. albicans SC5314 ORFs?").reply
    base = "/download/sequence/C_albicans_SC5314/Assembly22/current/"
    assert f"- **Protein sequences of all ORFs:** [C_albicans_SC5314_A22_current_orf_trans_all.fasta.gz]" \
        f"({base}C_albicans_SC5314_A22_current_orf_trans_all.fasta.gz)" in reply
    auris = chat_service._answer_bulk_download(None, "Where can I get all C. auris coding sequences?").reply
    assert "C_auris_B8441_current_orf_coding.fasta.gz" in auris and "trans_all" not in auris
    assert chat_service._answer_bulk_download(None, "How do I download sequences for my gene list?") is None
    assert chat_service._answer_bulk_download(None, "Download the ACT1 protein sequence") is None


def test_model_location_bullet_is_dropped():
    bullets = ("**HWP1 (C4_03570W_A)** - *Candida albicans* SC5314\n- Chromosome 4, positions 762 835 - 764 739 on the "
               "Watson strand.\n- Coding sequence length 1 905 bp.\n\n**Location of HWP1:** x")
    assert chat_service._drop_model_location(bullets) == (
        "**HWP1 (C4_03570W_A)** - *Candida albicans* SC5314\n- Coding sequence length 1 905 bp.\n\n"
        "**Location of HWP1:** x")


def test_location_question_opening_is_the_servers(monkeypatch):
    monkeypatch.setattr(chat_tools, "get_gene", lambda db, g, o=None: {"Candida albicans SC5314": {
        "gene_name": "HWP1", "systematic_name": "C4_03570W_A", "qualifier": "Verified", "link": "/locus/HWP1"}})
    reply = ("**HWP1 (C4_03570W_A)** - a Verified ORF.\nIts chromosomal location is chromosome 4, positions 762,835 - "
             "764,739.\n\n**Location of HWP1 (C4_03570W_A):** chromosome 4.\n\n**Main GO processes:** x.")
    out = chat_service._with_location_opening(None, reply, "What are the coordinates and strand of HWP1?")
    assert out == ("**HWP1** (C4_03570W_A) is a **Verified** ORF in *Candida albicans* SC5314.\n\n"
                   "**Location of HWP1 (C4_03570W_A):** chromosome 4.\n\n**Main GO processes:** x.")
    assert chat_service._with_location_opening(None, reply, "What does HWP1 do?") == reply


def test_bp_label():
    assert [chat_tools._bp_label(n) for n in (650, 1100, 10000, 2345)] == ["650 bp", "1.1 kb", "10 kb", "2.3 kb"]


def test_genetic_code_question_quotes_the_help_pages(monkeypatch):
    sections = [{"path": "/pathogenic-yeast-comparison/species-comparisons", "section": "CUG codon usage",
                 "text": "Notes: Candida clade yeasts reassigned CUG from leucine to serine. References: Kawaguchi "
                         "et al., 1989 Santos and Tuite, 1995"},
                {"path": "/help/code-tables", "section": "", "text": "C. albicans uses translation table 12. For a "
                 "complete description of all the translation tables, see NCBI. The table below shows the codes."}]
    monkeypatch.setattr(chat_tools, "_help_sections", lambda: (sections, {}))
    monkeypatch.setattr(chat_tools, "site_pages", lambda: {
        "/pathogenic-yeast-comparison/species-comparisons": "Species Comparisons by Topic",
        "/help/code-tables": "Genetic Code Tables"})
    reply = chat_service._answer_genetic_code(None, "How does the CUG codon reassignment affect translation?").reply
    assert reply == (
        "From CGD's help pages on the genetic code of *Candida* species:\n\n"
        "- **[CUG codon usage](/pathogenic-yeast-comparison/species-comparisons#cug-codon-usage)** (Species "
        "Comparisons by Topic): Candida clade yeasts reassigned CUG from leucine to serine. References: Kawaguchi et "
        "al., 1989; Santos and Tuite, 1995.\n"
        "- **[Genetic Code Tables](/help/code-tables)**: C. albicans uses translation table 12.")
    assert chat_service._answer_genetic_code(None, "How many CUG codons does ALS3 have?") is None


def test_resistance_to_a_drug_maps_to_resistance_to_chemicals(monkeypatch):
    monkeypatch.setattr(chat_tools, "chemical_names", lambda db: {"fluconazole", "caspofungin", "amphotericin b"})

    class Q:
        def query(self, *a):
            return self

        def __getattr__(self, name):
            return lambda *a, **k: self

        def all(self):
            return [("resistance to chemicals",), ("virulence",)]

    monkeypatch.setattr(chat_tools, "_organism_no", lambda o: 1)
    terms = chat_tools.phenotype_terms(Q(), "Which gene deletions decrease resistance to fluconazole?")
    assert terms == {"observable": "resistance to chemicals", "chemical": "fluconazole", "qualifier": "decreased",
                     "mutant_type": "null"}
    sensitive = chat_tools.phenotype_terms(Q(), "Which mutants are hypersensitive to amphotericin B?")
    assert sensitive["chemical"] == "amphotericin b" and sensitive["qualifier"] == "decreased"


def test_gene_phenotypes_are_listed_from_the_annotations(monkeypatch):
    from cgd.schemas.chat_schema import ChatResponse, ToolUse as TU
    anns = [{"phenotype": {"display_name": "virulence"}, "qualifier": "decreased", "mutant_type": "null",
             "strain": "SC5314", "chemicals": [], "details": [{"property_type": "virulence_model",
                                                               "property_value": "Galleria"}]},
            {"phenotype": {"display_name": "virulence"}, "qualifier": "decreased", "mutant_type": "null",
             "strain": None, "chemicals": [], "details": []},
            {"phenotype": {"display_name": "resistance to chemicals"}, "qualifier": "decreased", "mutant_type": "null",
             "strain": "SN152", "chemicals": [{"property_value": "fluconazole"}], "details": []},
            {"phenotype": {"display_name": "viable"}, "qualifier": None, "mutant_type": "overexpression",
             "strain": "SC5314", "chemicals": [], "details": []}]
    monkeypatch.setattr(chat_tools, "_per_gene", lambda db, f, g, o: ({"Candida albicans SC5314": {
        "annotations": anns}}, "EFG1"))
    reply = ("EFG1 (CR_07890W_A) is a **Verified** ORF.\n\n**Phenotypes (strain SC5314)**\n- viable\n\nAll from "
             "SC5314.\n\n**Main GO processes:** x.\n\nCGD's description cites: [Lin](/reference/CAL1).")
    response = ChatResponse(reply=reply, model="m", tools_used=[TU(name="get_phenotypes", arguments={"gene": "EFG1"})])
    question = "What phenotypes are reported for efg1 null mutants?"
    out = chat_service._with_gene_phenotypes(None, response, question).reply
    assert out == (
        "EFG1 (CR_07890W_A) is a **Verified** ORF.\n\nCGD has 3 curated phenotype annotations for **EFG1** null "
        "mutants (2 phenotypes). Strain backgrounds: SC5314 (1), SN152 (1), not recorded (1).\n\n"
        "- **virulence: decreased** (2 annotations); strains: SC5314 (1), not recorded (1); conditions: Galleria\n"
        "- **resistance to chemicals: decreased** (1 annotation); strains: SN152 (1); chemicals: fluconazole\n\n"
        "All annotations, with their papers, are on the [Phenotype tab](/locus/EFG1?tab=phenotype).\n\n"
        "**Main GO processes:** x.\n\nCGD's description cites: [Lin](/reference/CAL1).")


def test_go_term_enrichment_question_is_a_go_term_finder_howto(monkeypatch):
    sections = [{"path": "/help/go-term-finder", "section": "Background and Description", "text": "The GO Term Finder "
                 "tool allows you to find shared GO terms."},
                {"path": "/help/go-term-finder", "section": "Query Page", "anchor": "query", "text": "Options below. "
                 "Step 1: Choose Strain: Pick one. Step 2: Enter genes: Type them."},
                {"path": "/help/gene-list-workbench", "section": "Enrichment tabs", "anchor": "enrichment",
                 "text": "Each tab lists the terms shared by more genes in your list than expected. A term is tested."}]
    monkeypatch.setattr(chat_tools, "_help_sections", lambda: (sections, {}))
    monkeypatch.setattr(chat_tools, "site_pages", lambda: {"/help/go-term-finder": "GO Term Finder",
                                                           "/go-term-finder": "GO Term Finder"})
    answer = chat_service._answer_tool_howto(
        "I have a list of 50 upregulated genes. How do I test them for GO term enrichment?")
    reply = answer.reply
    assert [src.link for src in answer.sources] == ["/help/go-term-finder", "/go-term-finder",
                                                    "/help/gene-list-workbench"]
    assert "  - Step 2: Enter genes: Type them." in reply
    assert reply.endswith('Also: the [Gene List Workbench](/gene-list-workbench) tests a pasted list in its '
                          '[enrichment tabs](/help/gene-list-workbench#enrichment): "Each tab lists the terms shared '
                          'by more genes in your list than expected."')


def test_sentences_are_not_cut_inside_links_or_after_et_al():
    text = "Pores form. CGD does not record which paper says so [Russell et al. 2022, PMID 1](/reference/A). Done."
    assert chat_service._split_sentences(text) == [
        "Pores form.", "CGD does not record which paper says so [Russell et al. 2022, PMID 1](/reference/A).", "Done."]
    assert chat_service._drop_missing_claims(text) == "Pores form. Done."


def test_orphan_link_tails_are_removed():
    text = "It forms pores in epithelial cells. 2022, PMID 36173096](/reference/A), [Birse et al. 1993](/reference/B)."
    assert chat_service._drop_orphan_links(text) == (
        "It forms pores in epithelial cells. [Birse et al. 1993](/reference/B).")
    fine = "See [Russell et al. 2022, PMID 1](/reference/A) and [B](/locus/B)."
    assert chat_service._drop_orphan_links(fine) == fine


def test_repeated_cites_keep_the_sentences_own_prose():
    cites = "CGD's description cites: [Russell et al. 2022](/reference/A), [Birse et al. 1993](/reference/B)."
    text = (f"Ece1 is processed. The toxin forms pores in epithelial cells (CGD's description cites [Russell et al. "
            f"2022](/reference/A), [Birse et al. 1993](/reference/B)).\n\n{cites}")
    assert chat_service._drop_repeated_cites(text) == (
        f"Ece1 is processed. The toxin forms pores in epithelial cells.\n\n{cites}")


def test_paper_links_name_another_species_and_lose_emphasis():
    from cgd.schemas.chat_schema import ChatResponse, ToolUse as TU
    response = ChatResponse(reply="", model="m", tools_used=[TU(name="get_gene", arguments={"gene": "ERG11"})])
    text = ("- V125A [ERG11 mutations in Clade III *Candida auris* isolates, PMID 4](/reference/X)\n"
            "- L321F [The new mutation L321F in *Candida albicans* ERG11, PMID 2](/reference/Y)")
    assert chat_service._with_paper_species(text, "Which ERG11 substitutions cause azole resistance?", response) == (
        "- V125A [ERG11 mutations in Clade III Candida auris isolates, PMID 4](/reference/X) (*C. auris* paper)\n"
        "- L321F [The new mutation L321F in Candida albicans ERG11, PMID 2](/reference/Y)")
    asked = chat_service._with_paper_species(text, "Which ERG11 substitutions in C. auris?", response)
    assert "(*C. auris* paper)" not in asked and "(*C. albicans* paper)" in asked


def test_drug_block_names_the_asked_gene_and_a_compared_species(monkeypatch):
    def gene(db, g, o=None):
        if o == "glabrata":
            return {"Candida glabrata CBS138": {"gene_name": "FKS1", "systematic_name": "CAGL0G01034g"}}
        return {"Candida albicans SC5314": {"gene_name": "GSC1", "systematic_name": "C1_02420C_A"}}
    monkeypatch.setattr(chat_tools, "get_gene", gene)
    monkeypatch.setattr(chat_service, "_drug_summary", lambda db, n: f"{n} drugs.")
    assert chat_service._drug_block(None, "FKS1", None, "glabrata") == (
        "**Chemicals in CGD's phenotype annotations for GSC1 (FKS1):** C1_02420C_A drugs. **In C. glabrata, FKS1 "
        "(CAGL0G01034g):** CAGL0G01034g drugs. The genes' phenotype tabs have the conditions and references.")


def test_main_go_bullets_repeating_the_line_go():
    line = "**Main GO processes:** [a](/go/GO:0000001), [b](/go/GO:0000002)."
    text = f"{line}\n- [a](/go/GO:0000001)\n- [b](/go/GO:0000002)\n\nCGD's description cites: [R](/reference/A)."
    assert chat_service._drop_main_go_bullets(text) == f"{line}\n\nCGD's description cites: [R](/reference/A)."

    worded = f"{line}\n- symbiont-mediated cytolysis [GO:0000001](/go/GO:0000001)\n\nNext."
    assert chat_service._drop_main_go_bullets(worded) == f"{line}\n\nNext."

    plain = "**Main GO processes:** [a](/go/GO:0001897).\n- symbiont-mediated cytolysis (GO:0001897)\n\nNext."
    assert chat_service._drop_main_go_bullets(plain) == "**Main GO processes:** [a](/go/GO:0001897).\n\nNext."


def test_fallback_list_skips_a_question_about_one_named_gene(monkeypatch):
    from cgd.schemas.chat_schema import ChatResponse, ToolUse as TU
    monkeypatch.setattr(chat_tools, "phenotype_terms", lambda *a, **k: {"observable": "resistance to chemicals"})
    response = ChatResponse(reply="FKS1 encodes ...", model="m", tools_used=[TU(name="get_gene", arguments={})])
    out = chat_service._with_fallback_list(
        None, response, "How do FKS1 mutations contribute to echinocandin resistance?")
    assert out.reply == "FKS1 encodes ..." and not out.tables


def test_link_prefix_written_by_the_model_goes():
    assert re.sub(r"\s*\(\s*link\s*:\s*(?=\[)", " (", "resistance(link:[Barker](/reference/X)).") == \
        "resistance ([Barker](/reference/X))."


def test_about_one_named_gene():
    assert chat_service._about_one_named_gene("How do FKS1 mutations contribute to echinocandin resistance?")
    assert not chat_service._about_one_named_gene("Which genes besides FKS1 confer caspofungin resistance?")
    assert not chat_service._about_one_named_gene("Which gene deletions decrease resistance to fluconazole?")


def test_model_answer_after_main_go_moves_up():
    text = ("ERG11 is the azole target.\n\n**Main GO processes:** [a](/go/GO:0000001).\n\n"
            "Substitutions are:\n- Y132F\n\nCGD's description cites: [K](/reference/A).")
    assert chat_service._model_text_before_main_go(text) == (
        "ERG11 is the azole target.\n\nSubstitutions are:\n- Y132F\n\n**Main GO processes:** [a](/go/GO:0000001)."
        "\n\nCGD's description cites: [K](/reference/A).")


def test_amino_acid_substitutions_are_not_a_sequence_question():
    assert not chat_service.SEQUENCE_QUESTION_RE.search("Which ERG11 amino acid substitutions cause resistance?")
    assert chat_service.SEQUENCE_QUESTION_RE.search("How many amino acids is ERG11?")


def test_ortholog_question_is_answered_from_cgds_ortholog_data(monkeypatch):
    monkeypatch.setattr(chat_tools, "get_orthologs", lambda db, g, o=None: {"Candida albicans SC5314": {
        "homology_page": "/locus/TAC1?tab=homology", "orthologs": [
            {"organism": "Candida glabrata CBS138", "id": "ZCF15/CAGL0F07909g", "source": "CGD", "status": "VERIFIED"},
            {"organism": "Saccharomyces cerevisiae S288C", "id": "YOL089C", "source": "SGD", "status": None}]}})
    monkeypatch.setattr(chat_tools, "get_gene", lambda db, g, o=None: {
        "Candida glabrata CBS138": {"description": "Putative zinc finger transcription factor"}})
    reply = chat_service._answer_orthologs(None, "What are the orthologs of TAC1 in C. glabrata and C. auris?").reply
    assert "- *C. glabrata* CBS138: [ZCF15](/locus/CAGL0F07909g) (CAGL0F07909g), Verified - Putative zinc finger " \
        "transcription factor" in reply
    assert "- *C. auris*: no ortholog in CGD's ortholog data." in reply
    assert chat_service._answer_orthologs(None, "Is TAC1's function conserved in its S. cerevisiae ortholog?") is None


def test_short_family_words_match_whole_words():
    assert not chat_tools._mentions("als", "target of azole antifungals")
    assert chat_tools._mentions("als", "ALS family adhesin")
    assert chat_tools._mentions("resist", "fluconazole resistance")


def test_organisation_citations_have_no_et_al():
    assert chat_tools._short_citation("CGD (2010) Ortholog-based annotation") == "CGD 2010"
    assert chat_tools._short_citation("Wang Q, et al. (2025) Genome analysis") == "Wang et al. 2025"


def test_title_and_pmid_citations_get_links(monkeypatch):
    from cgd.schemas.chat_schema import ChatResponse
    monkeypatch.setattr(chat_tools, "references_by_pmid", lambda db, p: {7802635: ("CAL1", "Malathi et al. 1994")})
    reply = "Papers: ACPR, a STE12 homologue from C. albicans, is a strong inducer (PMID 7802635)."
    out = chat_service._with_pmid_links(None, ChatResponse(reply=reply, model="m")).reply
    assert out == ("Papers: [ACPR, a STE12 homologue from C. albicans, is a strong inducer, PMID 7802635]"
                   "(/reference/CAL1).")


def test_citations_with_a_bare_pmid_get_links(monkeypatch):
    from cgd.schemas.chat_schema import ChatResponse
    monkeypatch.setattr(chat_tools, "references_by_pmid", lambda db, p: {
        36723430: ("CAL1", "Sun et al. 2023, PMID 36723430"), 7992058: ("CAL2", "Liu et al. 1994, PMID 7992058")})
    reply = "CGD's description cites: Sun et al. 2023 PMID 36723430, Liu et al. 1994 PMID 7992058."
    assert chat_service._with_pmid_links(None, ChatResponse(reply=reply, model="m")).reply == (
        "CGD's description cites: [Sun et al. 2023, PMID 36723430](/reference/CAL1), "
        "[Liu et al. 1994, PMID 7992058](/reference/CAL2).")


def test_main_go_comes_from_the_asked_gene_only(enabled, monkeypatch):
    def run_tool(db, name, args):
        if name == "get_go_annotations":
            link = f"/go/GO:000000{len(args['gene'])}"
            return json.dumps({"main_go_processes": f"**Main GO processes:** [{args['gene']} term]({link}).",
                               "biological_process": [{"term": f"{args['gene']} term", "link": link}]}), []
        return json.dumps({"gene_name": args.get("gene")}), []

    monkeypatch.setattr(chat_tools, "run_tool_with_tables", run_tool)
    scripted_model(monkeypatch, [{"content": "", "tool_calls": [
        tool_call("get_go_annotations", {"gene": "CPH1"}), tool_call("get_go_annotations", {"gene": "STE12"}, "c2")]},
        {"content": "CPH1 is a transcription factor."}])
    reply = chat_service.chat(None, ask("What does CPH1 do?")).reply
    assert "**Main GO processes:** [CPH1 term]" in reply and "STE12 term" not in reply


def test_gene_labelled_paper_links_and_cannot_confirm_claims_go(monkeypatch):
    from cgd.schemas.chat_schema import ChatResponse, ToolUse as TU
    monkeypatch.setattr(chat_service, "_ortholog_lines", lambda db, q: (
        "CPH1", ["- *S. cerevisiae* S288C: [STE12](/sc/locus/YHR084W) (YHR084W)"], "/locus/CPH1?tab=homology"))
    reply = ("CPH1 has the ortholog STE12 (YHR084W). Consequently, CGD cannot confirm whether its functions are "
             "conserved.\n\nCPH1 is a transcription factor.")
    out = chat_service._with_ortholog_block(None, ChatResponse(reply=reply, model="m", tools_used=[
        TU(name="get_gene", arguments={"gene": "CPH1"})]), "What is the S. cerevisiae ortholog of CPH1, and is its "
        "function conserved?").reply
    assert out.startswith("CPH1 has the ortholog STE12 (YHR084W).\n\n**Orthologs of CPH1 in CGD's data:**")
    linked = re.sub(r"[ \t]*/?[ \t]*\[([A-Za-z][A-Za-z0-9]{1,5}\d[A-Za-z]?)\]\(/reference/[^)\s]+\)", "",
                    "STE12 (YHR084W) /[STE12](/reference/CAL0081944).")
    assert linked == "STE12 (YHR084W)."


def test_inline_main_go_goes_with_its_lead_in():
    text = "Cph1 is required for cytokine responses. Its main GO processes include development of symbiont.\n\nNext."
    assert chat_service.INLINE_MAIN_GO_RE.sub("", text) == "Cph1 is required for cytokine responses.\n\nNext."


def test_preprints_and_triaged_papers_are_tagged_and_listed_last(monkeypatch):
    from cgd.schemas.chat_schema import ChatResponse
    monkeypatch.setattr(chat_tools, "reference_status", lambda db, ids: {"CAL2": {"preprint", "triage"}})
    reply = ("**Most recent papers:**\n- Preprint title [Sharma et al. 2026](/reference/CAL2) - topics: High Priority."
             "\n- Curated title [Chen et al. 2026](/reference/CAL1) - topics: Regulatory Role.\n\nCGD's description.")
    out = chat_service._with_paper_status(None, ChatResponse(reply=reply, model="m"),
                                          "What are the most recent papers curated for NDT80?").reply
    assert out == ("**Most recent papers:**\n- Curated title [Chen et al. 2026](/reference/CAL1) - topics: Regulatory "
                   "Role.\n- Preprint title [Sharma et al. 2026](/reference/CAL2) (preprint, not yet curated) - "
                   "topics: none yet (awaiting curation).\n\nCGD's description.")


def test_blast_genome_question_gets_the_tools_genome_list(monkeypatch):
    from types import SimpleNamespace
    from cgd.api.services import blast_service
    from cgd.schemas.chat_schema import ChatResponse
    monkeypatch.setattr(blast_service, "get_blast_organisms", lambda: [
        SimpleNamespace(full_name="Candida albicans SC5314 (Assembly 22)"),
        SimpleNamespace(full_name="Candida albicans SC5314 (Assembly 21)"),
        SimpleNamespace(full_name="Candida auris B8441")])
    reply = "From CGD's BLAST help page: steps.\n\nThe [help page](/help/blast) has the full instructions."
    out = chat_service._with_blast_genomes(ChatResponse(reply=reply, model="m"),
                                           "How do I run a BLAST search, and which strains are available?").reply
    assert ("**Genomes the [BLAST](/blast) tool searches** (choose one or more in its target list): Candida albicans "
            "SC5314 (Assembly 22); Candida auris B8441. Earlier assemblies: Candida albicans SC5314 (Assembly 21).") \
        in out
    assert out.index("**Genomes") < out.index("The [help page]")


def test_stub_net_keeps_a_heading_ending_in_a_species_name():
    heading = "**Recent papers for NDT80 (C. albicans)**\n\n| Year |"
    assert chat_service._drop_trailing_stubs(heading) == heading
    assert chat_service._drop_trailing_stubs("Cph1 is required. Its\n\nNext.") == "Cph1 is required.\n\nNext."


def test_tag_inside_model_brackets_and_literature_page_link(monkeypatch):
    from cgd.schemas.chat_schema import ChatResponse
    monkeypatch.setattr(chat_tools, "reference_status", lambda db, ids: {"CAL2": {"triage"}})
    reply = "- Do et al. title. ([Do et al. 2026, PMID 4](/reference/CAL2))"
    out = chat_service._with_paper_status(None, ChatResponse(reply=reply, model="m"), "Recent NDT80 papers?").reply
    assert out == "- Do et al. title. ([Do et al. 2026, PMID 4](/reference/CAL2); not yet curated)"
    text = "These papers are listed on the NDT80 literature page ([NDT80](/locus/NDT80))."
    fixed = re.sub(r"(literature (?:page|tab)[^\n\[]{0,20}\[[^\]\n]+\]\(/locus/[^)?\s]+)\)", r"\1?tab=literature)",
                   text, flags=re.IGNORECASE)
    assert fixed == "These papers are listed on the NDT80 literature page ([NDT80](/locus/NDT80?tab=literature))."


def test_recent_papers_are_written_by_the_server(monkeypatch):
    monkeypatch.setattr(chat_tools, "get_references", lambda db, g, o=None, limit=10: {"Candida albicans SC5314": {
        "literature_page": "/locus/NDT80?tab=literature", "reference_count": 72, "recent_papers": [
            {"citation": "Do E, et al. (2026) Two Ume6 target gene classes. bioRxiv", "pmid": 3,
             "link": "/reference/C3", "topics": ["High Priority"]},
            {"citation": "Chen HY, et al. (2026) Ndt80 copper stress. J Fungi", "pmid": 2, "link": "/reference/C2",
             "topics": ["Regulatory Role", "Function/Process"]}]}})
    monkeypatch.setattr(chat_tools, "reference_status", lambda db, ids: {"C3": {"preprint", "triage"}})
    monkeypatch.setattr(chat_tools, "reference_topics",
                        lambda db, ids: {"C2": ["Function/Process", "Regulatory Role"]})
    monkeypatch.setattr(chat_tools, "get_go_annotations",
                        lambda *a, **k: {"x": {"main_go_processes": "**Main GO** x."}})
    monkeypatch.setattr(chat_tools, "get_gene", lambda *a, **k: {"x": {"description_references": [
        {"label": "Lin et al. 2013, PMID 1", "link": "/reference/L"}]}})
    reply = chat_service._answer_recent_papers(None, "What are the most recent papers curated for NDT80?").reply
    assert reply == (
        "The 1 most recent curated papers of the 72 CGD links to **[NDT80](/locus/NDT80)** (*C. albicans*), newest "
        "first, with the literature topics curators assigned:\n\n"
        "- [Chen et al. 2026, PMID 2](/reference/C2) - Ndt80 copper stress. J Fungi\n  - Topics: Function/Process; "
        "Regulatory Role\n\n**Newer, not yet curated** (1; triaged for curation; preprints are not used as "
        "references): [Do et al. 2026, PMID 3](/reference/C3) (preprint).\n\nAll 72 papers, with their topics, are on "
        "NDT80's [Literature tab](/locus/NDT80?tab=literature).\n\n**Main GO** x.\n\nCGD's description cites: "
        "[Lin et al. 2013, PMID 1](/reference/L).")
    recent = chat_service._answer_recent_papers(None, "What are the most recent papers on NDT80?").reply
    assert recent.startswith("The 2 most recent of the 72 papers CGD links to **[NDT80](/locus/NDT80)** "
                             "(*C. albicans*)")
    assert chat_service._answer_recent_papers(None, "Which papers describe NDT80 in biofilms?") is None


def test_domain_question_gets_cgds_interpro_domains(monkeypatch):
    from cgd.schemas.chat_schema import ChatResponse
    monkeypatch.setattr(chat_tools, "protein_domains", lambda db, g: {
        "gene": "ALS3", "protein_length": 1155, "protein_tab": "/locus/CR_07070C_A?tab=protein", "domains": [
            {"accession": "IPR008440", "name": "Agglutinin-like protein repeat", "link": "https://ebi/IPR008440/"}]})
    reply = ("ALS3 is a Verified ORF.\n\n- Protein length: 1,155 amino acids.\n- Protein domains: CGD does not list "
             "specific InterPro or Pfam domains for Als3.\n\n**Main GO processes:** x.")
    out = chat_service._with_domain_block(None, ChatResponse(reply=reply, model="m"),
                                          "What protein domains are present in Als3?").reply
    assert out == ("ALS3 is a Verified ORF.\n\n**Protein domains of ALS3 (InterPro, 1):** [IPR008440](https://ebi/"
                   "IPR008440/) Agglutinin-like protein repeat. Protein: 1,155 aa; coordinates of each domain are "
                   "on its [Protein tab](/locus/CR_07070C_A?tab=protein).\n\n- Protein length: 1,155 amino acids.\n\n"
                   "**Main GO processes:** x.")


def test_essential_question_opens_with_the_viability_verdict(monkeypatch):
    from cgd.schemas.chat_schema import ChatResponse, ToolUse as TU
    anns = [{"phenotype": {"display_name": "viable"}, "qualifier": None, "mutant_type": "null", "strain": "SN152",
             "chemicals": [], "details": []}]
    monkeypatch.setattr(chat_tools, "_per_gene", lambda db, f, g, o: ({"Candida albicans SC5314": {
        "annotations": anns}}, "ECE1"))
    response = ChatResponse(reply="ECE1 is a Verified ORF.", model="m",
                            tools_used=[TU(name="get_phenotypes", arguments={"gene": "ECE1"})])
    out = chat_service._with_gene_phenotypes(None, response, "Is ECE1 essential? What phenotype has its deletion "
                                             "mutant?").reply
    assert ("**ECE1 null mutants are viable** in CGD's phenotype annotations (1 annotation), so it is not essential."
            in out)


def test_old_name_source_labels_use_the_gene_name():
    from cgd.schemas.chat_schema import ChatResponse, Source as Src
    response = ChatResponse(reply="x", model="m", sources=[Src(label="ICL1 gene summary", link="/locus/ICL1"),
                                                           Src(label="ORF19.6844 GO annotations", link="/x")])
    assert [s.label for s in chat_service._with_gene_source_labels(response).sources] == [
        "ICL1 gene summary", "ICL1 GO annotations"]


def test_ortholog_lacks_and_one_to_one_lines(monkeypatch):
    from cgd.schemas.chat_schema import ChatResponse
    monkeypatch.setattr(chat_tools, "get_orthologs", lambda db, g, o=None: {"Candida albicans SC5314": {
        "homology_page": "/locus/FKS1?tab=homology", "orthologs": [
            {"organism": "Candida glabrata CBS138", "id": "FKS2/CAGL0K04037g", "source": "CGD",
             "status": "VERIFIED"}]}})
    monkeypatch.setattr(chat_service, "_ortholog_line", lambda db, o: f"- {o['organism']}: {o['id']}")
    monkeypatch.setattr(chat_service, "_best_hits", lambda db, g: {"glabrata": "FKS1 (CAGL0G01034g)",
                                                                   "auris": "B9J08_1"})
    gene, lines, _ = chat_service._ortholog_lines(None, "Which species have an ortholog of FKS1, and which do not?")
    assert lines[-1] == ("- **No ortholog in CGD's data:** *C. auris* (BLAST best hit B9J08_1, not an ortholog); "
                         "*C. parapsilosis*; *C. tropicalis*; *C. dubliniensis*.")
    gene, lines, _ = chat_service._ortholog_lines(None, "Is FKS1 1-to-1 with its C. glabrata ortholog?")
    assert lines[-1] == ("- CGD's CGOB data lists **one ortholog per species** for FKS1. BLAST best hits that differ "
                         "from the ortholog: *C. glabrata* FKS1 (CAGL0G01034g).")
    reply = "FKS1 is a glucan synthase.\n\n* C. glabrata - two co-orthologs are reported: FKS1 and FKS2.\n* Done."
    out = chat_service._with_ortholog_block(None, ChatResponse(reply=reply, model="m"),
                                            "Compare FKS1 in C. glabrata: are they 1-to-1 orthologs?").reply
    assert "two co-orthologs" not in out and "* Done." in out


def test_paralog_question_lists_the_name_family(monkeypatch):
    class Row:
        def __init__(self, gene, fn):
            self.gene_name, self.feature_name, self.headline = gene, fn, "ALS family protein"
            self.organism_no = 1

    class Q:
        def query(self, *a):
            return self

        def filter(self, *a):
            return self

        def all(self):
            return [Row("ALS3", "CR_07070C_A"), Row("ALS1", "C6_03700W_A")]

    monkeypatch.setattr(chat_tools, "_organism_no", lambda o: 1)
    monkeypatch.setattr(chat_tools.locus_service, "get_locus_by_organism", lambda db, n: {"results": {}})
    monkeypatch.setattr(chat_tools, "organism_label", lambda db, n: "Candida albicans SC5314")
    monkeypatch.setattr(chat_tools, "_gene_table", lambda *a, **k: None)
    reply = chat_service._answer_gene_family(Q(), "List the paralogs of ALS3 in C. albicans.").reply
    assert reply.startswith("CGD does not record paralogs.")
    assert "- **ALS** (*C. albicans*): 1 genes (ALS1)" in reply


def test_ortholog_block_drops_heading_fragment_and_repeated_homology_line(monkeypatch):
    from cgd.schemas.chat_schema import ChatResponse
    monkeypatch.setattr(chat_service, "_ortholog_lines", lambda db, q: (
        "TUP1", ["- *S. cerevisiae* S288C: [TUP1](/sc/locus/YCR084C) (YCR084C)"], "/locus/TUP1?tab=homology"))
    reply = ("Saccharomyces cerevisiae ortholog of *Candida albicans* TUP1\n\n- **Assignment method:** CGOB groups.\n\n"
             "All of TUP1's orthologs and the method used are shown on its [Homology tab](/locus/TUP1?tab=homology)."
             "\n\n**Main GO processes:** x.")
    question = "What is the S. cerevisiae ortholog of TUP1, and how was it assigned?"
    out = chat_service._with_ortholog_block(None, ChatResponse(reply=reply, model="m"), question).reply
    assert out.startswith("**Orthologs of TUP1 in CGD's data:**")
    assert out.count("Homology tab") == 1 and "- **Assignment method:** CGOB groups." in out


def test_go_evidence_split_opens_the_answer(monkeypatch):
    from cgd.schemas.chat_schema import ChatResponse
    monkeypatch.setattr(chat_tools, "get_go_annotations", lambda db, g, o=None: {"Candida albicans SC5314": {
        "biological_process": [{"term": "fluconazole transport", "link": "/go/GO:1", "evidence": ["IDA", "IMP"]},
                               {"term": "biofilm formation", "link": "/go/GO:2", "evidence": ["IEA"]}],
        "cellular_component": [{"term": "membrane", "link": "/go/GO:3", "evidence": ["ISS", "NAS"]}]}})
    reply = ("Computational inference is indicated by codes such as IEA, ISS.\n\n**GO annotations of CDR1:** x.")
    out = chat_service._with_go_evidence_split(None, ChatResponse(reply=reply, model="m"), "Which GO terms of CDR1 "
                                               "are experimentally supported vs computationally inferred?").reply
    assert out.startswith("**Experimental vs. computational evidence for CDR1:** 1 of its 3 GO terms have "
                          "experimental evidence")
    assert "[biofilm formation](/go/GO:2) (IEA), [membrane](/go/GO:3) (ISS, NAS)." in out
    assert "Computational inference is indicated" not in out and out.endswith("**GO annotations of CDR1:** x.")


def test_asked_phenotypes_come_first(monkeypatch):
    from cgd.schemas.chat_schema import ChatResponse, ToolUse as TU
    anns = [{"phenotype": {"display_name": "viable"}, "qualifier": None, "mutant_type": "null", "strain": None,
             "chemicals": [], "details": []},
            {"phenotype": {"display_name": "virulence"}, "qualifier": "decreased", "mutant_type": "null",
             "strain": None, "chemicals": [], "details": []}]
    monkeypatch.setattr(chat_tools, "_per_gene", lambda db, f, g, o: ({"Candida albicans SC5314": {
        "annotations": anns}}, "UME6"))
    response = ChatResponse(reply="UME6 is a TF.", model="m",
                            tools_used=[TU(name="get_phenotypes", arguments={"gene": "UME6"})])
    out = chat_service._with_gene_phenotypes(None, response, "What phenotypes are associated with deletion of UME6, "
                                             "specifically for filamentation and virulence?").reply
    assert "**Filamentation and virulence:**\n- **virulence: decreased**" in out
    assert "**Other phenotypes:**\n- **viable**" in out


def test_regulation_targets_line_and_doubled_brackets():
    from cgd.schemas.chat_schema import ChatResponse, GeneTable as GT
    tables = [GT(title="Transcription factors that regulate BCR1", total=56, columns=[], rows=[]),
              GT(title="Genes regulated by BCR1", total=3418, columns=[], rows=[],
                 workbench="/gene-list-workbench?r=B")]
    response = ChatResponse(reply="In C. albicans, CGD documents 56 regulators. Examples:\n\n- EFG1\n- TEC1",
                            model="m", tables=tables)
    out = chat_service._with_regulation_targets_line(response, "What genes does BCR1 regulate, and what regulates "
                                                     "BCR1?").reply
    assert out.startswith("In C. albicans, CGD documents 56 regulators. Examples:\n\n- EFG1\n- TEC1\n\n"
                          "**Targets:** CGD documents 3,418 genes regulated by BCR1; they are in the \"Genes regulated "
                          "by BCR1\" table below and can be opened in the [Gene List Workbench]"
                          "(/gene-list-workbench?r=B).")
    text = "Bcr1 regulates biofilms [Srikantha et al. 2013](/reference/A)), [Nobile et al. 2005](/reference/B))."
    fixed = re.sub(r"(\]\([^)\s]+\))\)+", lambda m: m.group(1) if not chat_service._opened_before(text, m.start())
                   else m.group(0), text)
    assert fixed == ("Bcr1 regulates biofilms [Srikantha et al. 2013](/reference/A), [Nobile et al. 2005]"
                     "(/reference/B).")


def test_duplicate_cites_and_unlinked_inline_main_go_go():
    text = ("UME6 is a TF.\n\nCGD’s description cites: [Lu](/reference/A) and [Bensen](/reference/B).\n\n"
            "CGD's description cites: [Lu](/reference/A), [Bensen](/reference/B).")
    assert chat_service._drop_duplicate_lines(text) == (
        "UME6 is a TF.\n\nCGD’s description cites: [Lu](/reference/A) and [Bensen](/reference/B).")
    inline = "Bcr1 regulates biofilms. **Main GO processes:** biofilm formation, filamentous growth.\n\nX"
    assert chat_service._drop_duplicate_lines(inline) == "Bcr1 regulates biofilms.\n\nX"


def test_regulation_both_ways_is_written_by_the_server(monkeypatch):
    from cgd.schemas.chat_schema import ChatResponse, GeneTable as GT
    monkeypatch.setattr(chat_tools, "get_gene", lambda db, g, o=None: {"Candida albicans SC5314": {
        "systematic_name": "CR_06440C_A", "description": "Transcription factor; regulates biofilm",
        "description_references": [{"label": "Nobile et al. 2005", "link": "/reference/A"}]}})
    regulators = GT(title="Transcription factors that regulate BCR1", total=56, columns=[], rows=[
        {"gene": "EFG1", "systematic_name": "CR_07890W_A", "link": "/locus/CR_07890W_A", "role": "activator",
         "evidence": "DNA binding", "references": 7}])
    targets = GT(title="Genes regulated by BCR1", total=3418, columns=[], workbench="/wb", rows=[
        {"gene": "ALS3", "systematic_name": "CR_07070C_A", "link": "/locus/CR_07070C_A", "role": "activated",
         "evidence": "expression"}])
    reply = ("BCR1 ... induced” (\n\nGenes regulated by BCR1\n\nIn *Candida albicans*, CGD documents 56 "
             "transcription factors that regulate BCR1. Examples (documented regulators with the most papers):\n\n- x")
    out = chat_service._with_regulation_both_ways(None, ChatResponse(reply=reply, model="m",
                                                                     tables=[regulators, targets]),
                                                  "What genes does BCR1 regulate, and what regulates BCR1?").reply
    assert out.startswith("**[BCR1](/locus/CR_06440C_A)** (CR_06440C_A) - CGD's description: Transcription factor; "
                          "regulates biofilm\n\n**Regulators of BCR1:** In *Candida albicans*, CGD documents 56 "
                          "transcription factors that regulate BCR1. Examples (documented regulators with the most "
                          "papers):\n- [EFG1](/locus/CR_07890W_A) (CR_07890W_A) - activator")
    assert ("**Targets of BCR1:** CGD documents 3,418 genes regulated by BCR1. The first 1, in alphabetical order:\n"
            "- [ALS3](/locus/CR_07070C_A) (CR_07070C_A) - activated; evidence: expression") in out
    assert "” (" not in out and out.endswith("CGD's description cites: [Nobile et al. 2005](/reference/A).")


def test_unknown_gene_gets_a_plain_answer(monkeypatch):
    monkeypatch.setattr(chat_tools, "get_gene", lambda db, g, o=None: {"found": False, "message": "No CGD locus."})
    reply = chat_service._answer_unknown_gene(None, "What is the function of gene XYZ123 in C. albicans?").reply
    assert reply.startswith("CGD has no gene named **XYZ123**")
    assert chat_service._answer_unknown_gene(None, "How does CO2 sensing affect hyphal growth?") is None


def test_papers_by_year_lists_that_years_papers(monkeypatch):
    monkeypatch.setattr(chat_tools, "get_references", lambda db, g, o=None, limit=10, year=None: {
        "Candida albicans SC5314": {"reference_count": 137, "literature_page": "/locus/RIM101?tab=literature",
                                    "recent_papers": [{"citation": "Soll DR (2024) White-opaque switching. MMBR",
                                                       "pmid": 3, "link": "/reference/C3", "topics": []}]}})
    monkeypatch.setattr(chat_tools, "reference_topics", lambda db, ids: {"C3": ["Phenotypic Switching"]})
    reply = chat_service._answer_papers_by_year(None, "A paper from 2024 reports a new function for RIM101 in pH "
                                                "sensing. Does CGD cite it?").reply
    assert reply.startswith("CGD links **1 paper from 2024** to **[RIM101](/locus/RIM101)** (of its 137 papers):")
    assert "- [Soll et al. 2024, PMID 3](/reference/C3) - White-opaque switching. MMBR\n  - Topics: Phenotypic " \
        "Switching" in reply
    assert 'None of their titles mentions "pH sensing"' in reply


def test_motif_question_prefers_patmatch(monkeypatch):
    sections = [{"path": "/help/patmatch", "section": "Description", "text": "PatMatch finds motifs."},
                {"path": "/help/patmatch", "section": "Using PatMatch", "text": "Enter a pattern."},
                {"path": "/help/blast", "section": "Using BLAST", "text": "Enter a sequence."}]
    monkeypatch.setattr(chat_tools, "_help_sections", lambda: (sections, {}))
    monkeypatch.setattr(chat_tools, "site_pages",
                        lambda: {"/help/patmatch": "Pattern Matching", "/patmatch": "PatMatch"})
    reply = chat_service._answer_tool_howto("How do I use BLAST / Pattern Match to find genes with a motif?").reply
    assert reply.startswith("From CGD's [PatMatch help page](/help/patmatch)")
    assert "use [BLAST](/blast)" in reply


def test_sequence_block_replaces_the_stripped_copy(monkeypatch):
    from cgd.schemas.chat_schema import ChatResponse
    monkeypatch.setattr(chat_tools, "gene_sequence", lambda db, g, k="protein", o=None: {
        "organism": "Candida albicans SC5314", "systematic_name": "CR_07800W_A", "residues": "MFLKN"})
    reply = "SAP2 is a proteinase.\n`\n`\n>CR_07800W_A protein\n\n**Main GO processes:** x."
    out = chat_service._with_sequence_block(None, ChatResponse(reply=reply, model="m"),
                                            "Give me the protein sequence for SAP2 and where to download sequences.")
    assert out.reply.startswith("SAP2 is a proteinase.\n\n**Protein sequence of SAP2:**\n```\n>SAP2 CR_07800W_A "
                                "protein (5 aa)\nMFLKN\n```")
    assert ">CR_07800W_A protein\n" not in out.reply and "/download/sequence/C_albicans_SC5314/" in out.reply


def test_suffix_question_explains_the_haplotype(monkeypatch):
    monkeypatch.setattr(chat_tools, "_help_sections", lambda: ([{
        "path": "/nomenclature", "section": "Format", "text": "The new systematic name is based on location and "
        "haplotype. For example, C4_03570W_A denotes a feature on chromosome 4, Watson strand and haplotype A."}], {}))
    monkeypatch.setattr(chat_tools, "get_gene", lambda db, g, o=None: {"Candida albicans SC5314": {
        "gene_name": "ACT1", "systematic_name": "C1_13700W_A"}})
    reply = chat_service._answer_suffix(None, 'What is the standard name for C1_13700W_A, and what does the "_A" '
                                              'suffix mean?').reply
    assert reply.startswith("**C1_13700W_A** is **[ACT1](/locus/C1_13700W_A)** in *C. albicans* SC5314; its other "
                            "allele is C1_13700W_B.")
    assert "haplotype A." in reply and "fragment" not in reply


def test_orf_counts_come_from_the_genome_snapshot(monkeypatch):
    from types import SimpleNamespace
    from cgd.api.services import genome_snapshot_service as g
    monkeypatch.setattr(g, "get_available_organisms", lambda db: SimpleNamespace(organisms=[
        {"organism_abbrev": "C_albicans_SC5314"}]))
    monkeypatch.setattr(g, "get_genome_snapshot", lambda db, a: SimpleNamespace(
        success=True, organism_name="Candida albicans", strain="SC5314", total_orfs=12433, haploid_orfs=6216,
        verified_orfs=3605, uncharacterized_orfs=8524, dubious_orfs=304))
    reply = chat_service._answer_orf_counts(None, "How many C. albicans ORFs are verified, uncharacterized, or "
                                                  "dubious?").reply
    assert reply.startswith("*Candida albicans* SC5314 has **12,433 ORFs** in CGD: **3,605 Verified**, **8,524 "
                            "Uncharacterized** and **304 Dubious**. Both haplotypes of the diploid genome are counted "
                            "(6,216 ORFs per haploid set).")
    assert "[Genome Snapshot](/genome-snapshot/C_albicans_SC5314)" in reply


def test_same_gene_question_gets_a_direct_answer(monkeypatch):
    from cgd.schemas.chat_schema import ChatResponse
    genes = {"CZF1": "C4_06820C_A", "ZCF1": "C3_02640C_A", "ERG16": "C5_00660C_A", "ERG11": "C5_00660C_A"}
    monkeypatch.setattr(chat_tools, "get_gene", lambda db, g, o=None: {"Candida albicans SC5314": {
        "systematic_name": genes[g], "gene_name": "ERG11" if g in ("ERG11", "ERG16") else g}})
    out = chat_service._with_same_gene_answer(None, ChatResponse(reply="No. They differ.\n\nCZF1 is ...", model="m"),
                                              "Are CZF1 and ZCF1 the same gene?").reply
    assert out.startswith("**No.** CZF1 (C4_06820C_A) and ZCF1 (C3_02640C_A) are two different genes.\n\nCZF1 is")
    same = chat_service._with_same_gene_answer(None, ChatResponse(reply="x", model="m"),
                                               "Are ERG11 and ERG16 the same gene?").reply
    assert same.startswith("**Yes.** ERG11 and ERG16 name the same gene, ERG11 (C5_00660C_A); ERG16 is an alias.")

    restated = chat_service._with_same_gene_answer(
        None, ChatResponse(reply="CZF1 and ZCF1 are different genes in C. albicans.\n\n- CZF1 ...", model="m"),
        "Are CZF1 and ZCF1 the same gene?").reply
    assert restated == "**No.** CZF1 (C4_06820C_A) and ZCF1 (C3_02640C_A) are two different genes.\n\n- CZF1 ..."


def test_gene_structure_block_lists_exons_and_introns(monkeypatch):
    from cgd.schemas.chat_schema import ChatResponse
    parts = [{"feature_type": "Cds", "start_coord": 100, "stop_coord": 109, "relative_start": 1, "relative_stop": 10},
             {"feature_type": "Intron", "start_coord": 110, "stop_coord": 767, "relative_start": 11,
              "relative_stop": 668}]
    record = {"feature_name": "C1_13700W_A", "subfeatures": parts,
              "jbrowse_info": {"chromosome": "Ca22chr1A_C_albicans_SC5314"}}
    monkeypatch.setattr(chat_tools.locus_service, "get_locus_sequence_details",
                        lambda db, g: {"results": {"Candida albicans SC5314": record}})
    reply = "ACT1 is a Verified ORF. CGD's gene page does not list the exon coordinates.\n\n**Main GO processes:** x."
    out = chat_service._with_gene_structure(None, ChatResponse(reply=reply, model="m"),
                                            "Does ACT1 contain an intron, and where are its exon boundaries?").reply
    assert "**Gene structure of ACT1 (C1_13700W_A):** ACT1 has 1 intron." in out
    assert "- **Intron 1:** chromosome 1 110-767 (positions 11-668 of the gene; 658 bp)" in out
    assert "does not list" not in out


def test_flanking_sequence_link_uses_the_genes_strand(monkeypatch):
    monkeypatch.setattr(chat_tools, "get_gene", lambda db, g, o=None: {"Candida albicans SC5314": {
        "gene_name": "WOR1", "systematic_name": "C1_10150W_A", "location": {"strand": "Crick"}}})
    reply = chat_service._answer_flanking_sequence(None, "How can I retrieve 1 kb of sequence upstream of WOR1?").reply
    assert "/seq-tools?type=gene&query=C1_10150W_A&flankr=1000" in reply
    assert "right flank, which is upstream for a gene on the Crick strand" in reply
    down = chat_service._answer_flanking_sequence(None, "How do I get 500 bp downstream of WOR1?").reply
    assert down.startswith("Two ways to get 500 bp downstream") and "flankl=500" in down


def test_mtl_question_lists_both_idiomorphs(monkeypatch):
    monkeypatch.setattr(chat_tools, "get_gene", lambda db, g, o=None: {"Candida albicans SC5314": {
        "gene_name": g, "systematic_name": f"C5_{g}", "description": f"{g} protein"}})
    reply = chat_service._answer_mtl_locus(None, "Which genes are at the MTL locus, and how do a and alpha "
                                                 "differ?").reply
    assert "**MTLa genes:**\n- [MTLA1](/locus/C5_MTLA1)" in reply and "**MTLalpha genes:**" in reply
    assert chat_service._answer_mtl_locus(None, "What does MTLA1 do?") is None


def test_tf_question_without_a_list_gets_the_tf_list(enabled, monkeypatch):
    table = {"title": "Transcription factors whose description mentions white-opaque or switching", "rows": [],
             "total": 7, "workbench": None, "columns": [], "organism": "Candida albicans SC5314",
             "examples_intro": "Examples:", "examples": ["- [WOR1](/locus/C1_10150W_A)"],
             "opening": "*Candida albicans* has 7 transcription factors among the 40 genes whose CGD descriptions "
                        "mention white-opaque or switching."}
    searched = []

    def run(db, name, args):
        searched.append((name, args))
        return "{}", [table] if name == "find_genes" else []

    monkeypatch.setattr(chat_tools, "run_tool_with_tables", run)
    from cgd.schemas.chat_schema import ChatResponse
    monkeypatch.setattr(chat_service, "_answer_tfs_for_process", chat_service._answer_tfs_for_process)
    result = chat_service._answer_tfs_for_process(None, "Which transcription factors regulate white-opaque switching?")
    assert result.reply.startswith("*Candida albicans* has 7 transcription factors")
    assert searched[-1] == ("find_genes", {"keywords": "white-opaque switching", "transcription_factors": True})
    assert isinstance(result, ChatResponse) and result.tables


def test_essential_genes_come_from_inviable_null_mutants(monkeypatch):
    table = {"title": "Genes whose null mutants show inviable", "rows": [], "total": 1654, "workbench": None,
             "columns": [], "organism": "Candida albicans SC5314", "examples": ["- [CDC28](/locus/X)"]}
    monkeypatch.setattr(chat_tools, "run_tool_with_tables", lambda db, n, a: ("{}", [table]))
    monkeypatch.setattr(chat_tools, "phenotype_experiment_types", lambda db, o, m, org: [
        ("haploid, large-scale survey", 1610), ("homozygous diploid, classical genetics", 119)])
    reply = chat_service._answer_essential_genes(None, "Which genes are reported as essential in C. albicans, and "
                                                       "how was essentiality tested?").reply
    assert reply.startswith("*Candida albicans* SC5314 has **1,654 genes whose null mutants are inviable**")
    assert "- haploid, large-scale survey: 1,610 genes\n- homozygous diploid, classical genetics: 119 genes" in reply
    assert chat_service._answer_essential_genes(None, "Is ECE1 essential?") is None


def test_leaked_brace_and_waiting_lines_are_removed():
    text = "}{\n}{\n}Waiting for tool responses...{\n}{\n*Candida albicans* has 167 genes."
    assert chat_service._clean_reply(text, set()) == "*Candida albicans* has 167 genes."


def test_bare_pmid_labelled_paper_links_get_citations(monkeypatch):
    from cgd.schemas.chat_schema import ChatResponse
    monkeypatch.setattr(chat_tools, "reference_labels", lambda db, ids: {"CAL1": "Day et al. 2019, PMID 30635387"})
    monkeypatch.setattr(chat_tools, "references_by_pmid", lambda db, p: {})
    reply = "See: [PMID:30635387](/reference/CAL1) (not yet curated)."
    out = chat_service._with_reference_labels(None, ChatResponse(reply=reply, model="m")).reply
    assert out == "See: [Day et al. 2019, PMID 30635387](/reference/CAL1) (not yet curated)."


def test_iron_acquisition_uses_go_terms(monkeypatch):
    monkeypatch.setattr(chat_tools, "genes_with_go_terms_named", lambda db, terms, org=None: {
        "organism": "Candida albicans SC5314", "terms": {"iron import into cell": "GO:0033212"},
        "genes": [{"feature_name": "C1_14130W_A", "gene": "FTR1", "description": "High-affinity iron permease",
                   "terms": ["iron import into cell"], "go_terms": "iron import into cell"}]})
    monkeypatch.setattr(chat_tools, "_gene_table", lambda *a, **k: None)
    question = "Which genes help C. albicans acquire iron from the host?"
    reply = chat_service._answer_iron_acquisition(None, question).reply
    assert reply.startswith("*Candida albicans* has **1 genes** annotated to CGD's GO terms for iron and heme uptake: "
                            "[iron import into cell](/go/GO:0033212).")
    assert "- [FTR1](/locus/C1_14130W_A) (C1_14130W_A) - iron import into cell" in reply
    assert chat_service._answer_iron_acquisition(None, "What does FTR1 do in iron uptake?") is None


def test_model_opening_with_a_count_in_words_is_replaced():
    opening = ("*Candida auris* has 6 genes whose null mutants show increased resistance to amphotericin B in CGD's "
               "curated phenotype annotations.")
    text = ("*Candida auris* has six genes whose null mutants show **increased resistance** to amphotericin B in "
            "CGD's curated phenotype annotations.\n\nX")
    out, chosen = chat_service._apply_opening(text, {opening})
    assert chosen == opening and out.startswith(opening + "\n\nX")


def test_side_by_side_links_are_joined():
    text = 'not individually reviewed." [GO Term Finder](/help/go-term-finder) [GO Slim Mapper](/help/go-slim)'
    assert re.sub(r"(\]\([^)\s]+\)) (?=\[[^\]\n]+\]\(/)", r"\1 and ", text) == (
        'not individually reviewed." [GO Term Finder](/help/go-term-finder) and [GO Slim Mapper](/help/go-slim)')


def test_cite_and_report_answer():
    reply = chat_service._answer_cite_and_report(None, "How do I cite CGD, and how do I report an error in a gene "
                                                       "record?").reply
    assert "Lew-Smith J, Weng S, Sherlock G." in reply and "[How to Cite CGD](/how-to-cite)" in reply
    assert "[Send a Message to the CGD Curators](/contact)" in reply


def test_species_files_answer_links_real_files():
    reply = chat_service._answer_species_files(None, "Where can I download the GO annotation, phenotype, and GFF "
                                                     "files for C. parapsilosis?").reply
    assert "[cgd_C_parapsilosis_CDC317.gaf.gz](/download/go/cgd_C_parapsilosis_CDC317.gaf.gz)" in reply
    assert "/download/phenotype/C_parapsilosis_CDC317_phenotype_data.tab" in reply
    assert "/download/gff/C_parapsilosis_CDC317/C_parapsilosis_CDC317_current_features.gff" in reply


def test_no_sc_ortholog_answer(monkeypatch):
    monkeypatch.setattr(chat_tools, "genes_without_sgd_ortholog", lambda db, o=None: {
        "organism": "Candida albicans SC5314", "total_orfs": 6193,
        "genes": [{"feature_name": "CR_07070C_A", "gene": "ALS3", "description": "Cell wall adhesin"}]})
    monkeypatch.setattr(chat_tools, "_gene_table", lambda *a, **k: None)
    question = "Which C. albicans genes have no ortholog in S. cerevisiae?"
    reply = chat_service._answer_no_sc_ortholog(None, question).reply
    assert reply.startswith("Of the 6,193 ORFs of *Candida albicans* SC5314 (haplotype A), **1 have no S. cerevisiae "
                            "ortholog**")


def test_italics_inside_bold_are_flattened():
    text = "Of the ORFs, **2,265 have no *S. cerevisiae* ortholog** in CGD; *C. albicans* stays."
    assert re.sub(r"\*\*([^*\n]*?)\*([^*\n]+?)\*([^*\n]*?)\*\*", r"**\1\2\3**", text) == (
        "Of the ORFs, **2,265 have no S. cerevisiae ortholog** in CGD; *C. albicans* stays.")


def test_cite_question_is_about_citing_cgd_not_cgd_citing():
    assert chat_service._answer_cite_and_report(None, "A paper from 2024 reports a new function for RIM101. Does CGD "
                                                      "cite it?") is None
    assert chat_service._answer_cite_and_report(None, "How do I cite CGD?") is not None


def test_leaked_lookup_call_line_is_removed():
    text = '}{"query":"BCR1","organism":"albicans","total_results":0}{\n*Candida albicans* has 226 genes.'
    assert chat_service._clean_reply(text, set()) == "*Candida albicans* has 226 genes."


def test_drug_block_fallback_when_the_model_only_searched(monkeypatch):
    from cgd.schemas.chat_schema import ChatResponse
    monkeypatch.setattr(chat_service, "_drug_block", lambda db, g, o=None, c=None:
                        f"{chat_service.DRUG_BLOCK_START} for GSC1 ({g}):** caspofungin: decreased (null).")
    reply = "GSC1 is a glucan synthase.\n\nCGD's description cites: [K](/reference/A)."
    out = chat_service._with_drug_block_fallback(None, ChatResponse(reply=reply, model="m"),
                                                 "How do FKS1 mutations affect echinocandin resistance?").reply
    assert out == ("GSC1 is a glucan synthase.\n\n**Chemicals in CGD's phenotype annotations for GSC1 (FKS1):** "
                   "caspofungin: decreased (null).\n\nCGD's description cites: [K](/reference/A).")


def test_phenotype_then_description_search_in_one_turn(enabled, monkeypatch):
    ran = []

    def run(db, name, args):
        ran.append((name, dict(args)))
        return "{}", []

    monkeypatch.setattr(chat_tools, "run_tool_with_tables", run)
    monkeypatch.setattr(chat_tools, "phenotype_terms", lambda *a, **k: None)
    scripted_model(monkeypatch, [{"content": "", "tool_calls": [
        tool_call("genes_with_phenotype", {"observable": "switching"}),
        tool_call("find_genes", {"keywords": "white opaque switching"}, "c2")]}, {"content": "WOR1."}])
    chat_service.chat(None, ask("Which transcription factors regulate white-opaque switching?"))
    assert any(name == "find_genes" for name, _ in ran)


def test_inline_call_fragments_are_removed():
    assert chat_service._clean_reply("ERG11 is the azole target. }{ It is induced by azoles.", set()) == (
        "ERG11 is the azole target. It is induced by azoles.")


def test_sc_ortholog_function_answer_puts_cgd_and_sgd_side_by_side(monkeypatch):
    monkeypatch.setattr(chat_tools, "get_gene", lambda db, g, o=None: {"Candida albicans SC5314": {
        "gene_name": "CPH1", "systematic_name": "C1_07370C_A", "description": "Transcription factor; mating"}})
    monkeypatch.setattr(chat_tools, "get_orthologs", lambda db, g, o=None: {"Candida albicans SC5314": {
        "homology_page": "/locus/CPH1?tab=homology", "orthologs": [
            {"organism": "Saccharomyces cerevisiae S288C", "id": "STE12/YHR084W", "source": "SGD"}]}})
    monkeypatch.setattr(chat_tools, "sgd_gene_summary", lambda i: {
        "gene": "STE12", "systematic_name": "YHR084W", "sgdid": "S000001126", "qualifier": "Verified",
        "description": "Transcription factor activated by a MAPK cascade", "phenotypes": "Null mutants are sterile",
        "link": "/sc/locus/YHR084W", "sgd_link": "https://www.yeastgenome.org/locus/S000001126"})
    reply = chat_service._answer_sc_ortholog_function(None, "What is the S. cerevisiae ortholog of CPH1, and is its "
                                                            "function conserved?").reply
    assert reply.startswith("*C. albicans* **[CPH1](/locus/C1_07370C_A)** (C1_07370C_A) - CGD's description: "
                            "Transcription factor; mating")
    assert ("**S. cerevisiae ortholog in CGD's data (CGOB): [STE12 (YHR084W)](/sc/locus/YHR084W)**, Verified - SGD's "
            "description: Transcription factor activated by a MAPK cascade") in reply
    assert "**SGD's phenotype summary for STE12:** Null mutants are sterile" in reply and "***" not in reply


def test_sc_ortholog_function_answer_without_an_ortholog(monkeypatch):
    monkeypatch.setattr(chat_tools, "get_gene", lambda db, g, o=None: {"Candida albicans SC5314": {
        "gene_name": "ALS3", "systematic_name": "CR_07070C_A", "description": "Cell wall adhesin"}})
    monkeypatch.setattr(chat_tools, "get_orthologs", lambda db, g, o=None: {"Candida albicans SC5314": {
        "homology_page": "/locus/ALS3?tab=homology", "orthologs": []}})
    monkeypatch.setattr(chat_service, "_best_hits_sgd", lambda db, s: "[SAG1](/sc/locus/SAG1)")
    reply = chat_service._answer_sc_ortholog_function(None, "What does the S. cerevisiae ortholog of ALS3 do?").reply
    assert ("**No S. cerevisiae ortholog** for ALS3 in CGD's ortholog data (CGOB). Its BLAST best hit in "
            "*S. cerevisiae* is [SAG1](/sc/locus/SAG1), a sequence match rather than an ortholog.") in reply


def test_sgd_phenotype_summary_drops_the_essentiality_clause():
    sok2 = "SOK2/YMR016C is an essential gene in reference strain S288C; null mutants are viable. Deletion leads to ..."
    assert chat_tools._sgd_phenotypes(sok2) == "Null mutants are viable. Deletion leads to ..."
    ste12 = "Non-essential gene in reference strain S288C; conditional mutants are sterile\n"
    assert chat_tools._sgd_phenotypes(ste12) == "Conditional mutants are sterile"
