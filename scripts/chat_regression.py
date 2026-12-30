#!/usr/bin/env python
"""
Ask CGD regression check: runs a bank of real questions through the chat assistant (the configured model and the
database) and checks each answer for facts that must, or must not, appear.

Run on a server with the API's settings and database (dev before a deploy, or to compare models):

    cd /opt/cgd_api && ./.venv/bin/python scripts/chat_regression.py
    ./.venv/bin/python scripts/chat_regression.py --only ortholog --out /tmp/chat_answers.json

Each question in chat_regression_questions.yaml has:
    question:      the text asked
    must:          strings that must appear in the answer (case-insensitive); a list item that is itself a list
                   passes when any one of its strings appears
    must_not:      strings that must not appear
    table:         true when the answer must come with a gene table
    tags:          words for --only

Server-written answers are deterministic, so their checks are strict; model-written answers get checks on facts,
links and claims rather than wording. The script prints a pass/fail line per question and a summary, writes every
answer to --out, and exits 1 when any question fails.
"""
import argparse
import json
import sys
import time
import traceback
from pathlib import Path

import yaml

QUESTIONS = Path(__file__).with_name("chat_regression_questions.yaml")
# Markup that should never reach the page
ALWAYS_NOT = ["}{", "Waiting for tool responses", "\\(", "](link:", "CG D'"]


def _check(case: dict, reply: str, tables: list) -> list[str]:
    """The failed checks of one answer (empty when it passes)."""
    text = reply.lower()
    failed = []
    for item in case.get("must") or []:
        options = item if isinstance(item, list) else [item]
        if not any(str(o).lower() in text for o in options):
            failed.append(f"missing: {' | '.join(map(str, options))}")
    for item in (case.get("must_not") or []) + ALWAYS_NOT:
        if str(item).lower() in text:
            failed.append(f"unexpected: {item}")
    if case.get("table") and not tables:
        failed.append("missing: gene table")
    return failed


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--only", help="run only questions with this tag (or whose text contains it)")
    parser.add_argument("--out", default="chat_regression_answers.json", help="where to write every answer")
    parser.add_argument("--questions", default=str(QUESTIONS), help="question bank (YAML)")
    args = parser.parse_args()

    from cgd.api.services import chat_service
    from cgd.db.engine import SessionLocal
    from cgd.schemas.chat_schema import ChatMessage

    chat_service.settings.chat_cache_seconds = 0  # each run asks the model afresh
    cases = yaml.safe_load(Path(args.questions).read_text())
    if args.only:
        key = args.only.lower()
        cases = [c for c in cases if key in [t.lower() for t in c.get("tags") or []] or key in c["question"].lower()]
    print(f"Model: {chat_service.settings.llm_model}; {len(cases)} questions\n")

    results, failures = [], 0
    db = SessionLocal()
    try:
        for n, case in enumerate(cases, 1):
            started = time.time()
            try:
                response = chat_service.chat(db, [ChatMessage(role="user", content=case["question"])])
                reply, tables = response.reply, [t.title for t in response.tables]
                tools = [t.name for t in response.tools_used]
                failed = _check(case, reply, tables)
            except Exception as exc:  # one question's error does not stop the run
                db.rollback()
                where = traceback.extract_tb(exc.__traceback__)[-1]
                reply, tables, tools = traceback.format_exc(), [], []
                failed = [f"error: {exc} ({Path(where.filename).name}:{where.lineno})"]
            seconds = time.time() - started
            failures += bool(failed)
            mark = "FAIL" if failed else "ok  "
            print(f"{mark} {n:3d}. {case['question'][:90]} ({seconds:.0f} s)")
            for reason in failed:
                print(f"           {reason}")
            results.append({"question": case["question"], "passed": not failed, "failed": failed, "reply": reply,
                            "tables": tables, "tools": tools, "seconds": round(seconds, 1)})
    finally:
        db.close()

    Path(args.out).write_text(json.dumps({"model": chat_service.settings.llm_model, "results": results}, indent=2))
    print(f"\n{len(cases) - failures} of {len(cases)} passed; answers in {args.out}")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
