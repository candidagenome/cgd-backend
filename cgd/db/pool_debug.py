"""
Optional diagnostics for database connections held too long (CGD_POOL_DEBUG=1).

Records where each pooled connection was checked out (thread and call stack)
and, every POLL_SECONDS, logs the connections held for more than HELD_SECONDS
together with whether the thread that took them is still alive and what it is
doing now. A connection held by a finished thread has leaked; one held by a
live thread is slow work. Off unless the environment variable is set.
"""
from __future__ import annotations

import logging
import os
import sys
import threading
import time
import traceback

from sqlalchemy import event
from sqlalchemy.engine import Engine

logger = logging.getLogger("cgd.pool_debug")

HELD_SECONDS = float(os.getenv("CGD_POOL_DEBUG_HELD_SECONDS", "20"))
POLL_SECONDS = float(os.getenv("CGD_POOL_DEBUG_POLL_SECONDS", "30"))
MAX_REPORTED = 10

_checkouts: dict[int, tuple[float, int, str, list[str]]] = {}  # id(record) -> (since, thread id, name, stack)
_lock = threading.Lock()


def _cgd_frames(frames) -> list[str]:
    """The application's own frames (cgd/...), innermost last; library frames are dropped."""
    return [f"{f.filename.split('/cgd/', 1)[-1]}:{f.lineno} {f.name}" for f in frames
            if "/cgd/" in f.filename and "pool_debug" not in f.filename]


def _report(engine: Engine) -> None:
    while True:
        time.sleep(POLL_SECONDS)
        now = time.monotonic()
        with _lock:
            held = sorted((v for v in _checkouts.values() if now - v[0] > HELD_SECONDS), key=lambda v: v[0])
        if not held:
            continue
        alive = {t.ident for t in threading.enumerate()}
        current = sys._current_frames()
        leaked = sum(1 for _, tid, _, _ in held if tid not in alive)
        logger.warning("POOL_DEBUG pid=%s %s; %d connections held > %ds (%d by finished threads)",
                       os.getpid(), engine.pool.status(), len(held), HELD_SECONDS, leaked)
        for since, tid, name, stack in held[:MAX_REPORTED]:
            now_doing = (_cgd_frames(traceback.extract_stack(current[tid]))[-3:] if tid in current else [])
            logger.warning("POOL_DEBUG held %.0fs by %s (%s); checked out at %s; now %s",
                           now - since, name, "alive" if tid in alive else "FINISHED",
                           " > ".join(stack[-4:]) or "?", " > ".join(now_doing) or "-")


def install(engine: Engine) -> None:
    """Track checkouts on this engine's pool and start the reporting thread."""

    @event.listens_for(engine, "checkout")
    def _on_checkout(dbapi_connection, record, proxy):
        thread = threading.current_thread()
        with _lock:
            _checkouts[id(record)] = (time.monotonic(), thread.ident, thread.name,
                                      _cgd_frames(traceback.extract_stack()))

    @event.listens_for(engine, "checkin")
    def _on_checkin(dbapi_connection, record):
        with _lock:
            _checkouts.pop(id(record), None)

    threading.Thread(target=_report, args=(engine,), name="pool-debug", daemon=True).start()
    logger.warning("POOL_DEBUG enabled (pid %s): reporting connections held > %ds every %ds",
                   os.getpid(), HELD_SECONDS, POLL_SECONDS)
