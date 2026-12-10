"""check() for publishes that run someone's JSON Schema, in a separate process with a time and memory limit.

    problems = new_problems(referenced, entry)   # what check() finds with `entry` that it didn't without it

Anyone may publish a schema, and checking a config runs it. hydrowf-core bounds that work (a step budget, Rust
regexes only, design configs.md 2.1); this is the second wall, for whatever those bounds miss: each check runs in
a child process forked from a server that has hydrowf-core loaded (about 10 ms), with at most MEMORY bytes of
address space, killed after SECONDS, and at most CONCURRENT run at once in each worker process. A child that runs
out of time or memory is TooCostly, which the store answers as a refused entry; a check that finds no free slot
within WAIT is Busy (503). So a costly schema costs each worker at most CONCURRENT children of MEMORY each, for
SECONDS each.
"""
from __future__ import annotations

import logging
import multiprocessing
import resource
import threading
from multiprocessing.connection import Connection

from hydrowf_core.models import Entry

LOGGER = logging.getLogger(__name__)
SECONDS = 10.0                       # hydrowf-core's step budget is about a second of work
MEMORY = 512 * 1024 * 1024           # address space: Python and hydrowf-core take about 150 MiB of it
CONCURRENT = 2                       # children at once, per worker: CONCURRENT x MEMORY is what one may add
WAIT = 2.0                           # seconds to wait for a slot: the waiting holds one of the server's threads
_slots = threading.BoundedSemaphore(CONCURRENT)
_context: multiprocessing.context.ForkServerContext | None = None


class TooCostly(Exception):
    """Checking the entry ran out of time or memory, or its process died. str(): what happened, a noun phrase."""


class Busy(Exception):
    """CONCURRENT checks were running for all of SECONDS: try again (503)."""


def context() -> multiprocessing.context.ForkServerContext:
    """The forkserver, started on first use: children fork from it, not from the registry, whose threads
    (uvicorn's, SQLAlchemy's) a plain fork would copy mid-flight."""
    global _context
    if _context is None:
        _context = multiprocessing.get_context("forkserver")
        _context.set_forkserver_preload(["hydrowf_core.registry", "hydrowf_registry.store"])
    return _context


def _check(conn: Connection, memory: int, referenced: list[dict], entry: dict) -> None:
    """In the child: the new problems, sent back on `conn`."""
    try:
        hard = resource.getrlimit(resource.RLIMIT_AS)[1]       # a container's own limit may be lower
        limit = memory if hard == resource.RLIM_INFINITY else min(memory, hard)
        resource.setrlimit(resource.RLIMIT_AS, (limit, hard))
        resource.setrlimit(resource.RLIMIT_CORE, (0, 0))       # an abort past the limit writes no core file
        from hydrowf_core.registry import check
        from hydrowf_registry.store import ENTRY
        found = [ENTRY.validate_python(body) for body in referenced]
        before = set(check(found))
        conn.send(("ok", [p for p in check(found + [ENTRY.validate_python(entry)]) if p not in before]))
    except MemoryError:
        conn.send(("memory", None))
    except Exception as err:              # a bug, not the publisher's doing: the registry logs it
        conn.send(("error", f"{type(err).__name__}: {err}"[:1000]))


def new_problems(referenced: list[Entry], entry: Entry, seconds: float | None = None,
                 memory: int | None = None) -> list[str]:
    """The problems check() finds with `entry` added to `referenced` that it doesn't find without it, checked in a
    child process. TooCostly past `seconds` or `memory` (SECONDS, MEMORY), or when the child dies; Busy when no
    slot frees up within WAIT; RuntimeError for an error inside check(), which is a bug."""
    seconds = SECONDS if seconds is None else seconds
    memory = MEMORY if memory is None else memory
    if not _slots.acquire(timeout=WAIT):
        raise Busy(f"the registry is checking {CONCURRENT} other configs; try again shortly")
    try:
        status, value = _run(referenced, entry, seconds, memory)
    finally:
        _slots.release()
    if status == "ok":
        return value
    if status == "error":
        raise RuntimeError(f"checking {entry.id}@{entry.version}: {value}")
    why = {"time": f"more than {seconds:g} seconds", "memory": f"more than {memory // 2**20} MiB",
           # Rust code (pydantic-core) aborts the process when an allocation fails, rather than raising
           "died": f"a stopped process, most likely past {memory // 2**20} MiB"}[status]
    LOGGER.warning("checking %s@%s took %s", entry.id, entry.version, why)
    raise TooCostly(why)


def _run(referenced: list[Entry], entry: Entry, seconds: float, memory: int) -> tuple[str, object]:
    """(status, value) from one child: ok, error, memory, time or died. The child is killed and reaped and both
    pipe ends closed on every path."""
    receiver, sender = context().Pipe(duplex=False)
    child = None
    try:
        child = context().Process(target=_check, daemon=True, args=(
            sender, memory, [x.model_dump(mode="json") for x in referenced], entry.model_dump(mode="json")))
        child.start()
        sender.close()                    # the child's end: recv() then sees EOF if the child dies
        return receiver.recv() if receiver.poll(seconds) else ("time", None)
    except (EOFError, OSError):           # died before or while sending
        if child is None or child.pid is None:
            raise                         # it never started (fork or forkserver failed): the server's fault
        return ("died", None)
    finally:
        sender.close()
        receiver.close()
        if child is not None and child.pid is not None:
            if child.is_alive():
                child.kill()
            child.join()
            child.close()
