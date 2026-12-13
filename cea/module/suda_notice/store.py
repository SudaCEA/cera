"""SQLite incremental state for the notice module (legacy store + schema merged).

Incremental semantics in three SQL statements:

1. :func:`register_seen` -- ``INSERT … ON CONFLICT DO NOTHING`` (idempotent),
2. :func:`pending` -- ``WHERE pushed_at IS NULL`` ("not pushed yet"),
3. :func:`claim_and_mark` -- ``UPDATE … WHERE pushed_at IS NULL`` + ``rowcount``
   (exactly one winner under concurrency).

The crash semantics are **at-least-once**: publish first, then mark.  If the
process dies between the two, the next run re-sends once; marking first would
mean a permanent miss.

Schema versioning is strict: the owner is the legacy ``"notice"`` string so an
explicitly configured ``db_path`` pointing at an old ``cea_bot.db`` keeps
working.  An incompatible version raises :class:`SchemaVersionError` containing
the actual absolute database path -- tables are **never** auto-altered or
silently rebuilt.
"""

from __future__ import annotations

import sqlite3
from collections.abc import Sequence
from pathlib import Path

from .types import (
    NoticeBrief,
    NoticeRow,
    RunPlan,
    SchemaVersionError,
    StateUnavailableError,
)

__all__ = [
    "BUSY_TIMEOUT_MS",
    "OWNER",
    "STATEMENTS",
    "check_version",
    "claim_and_mark",
    "connect",
    "database_path",
    "ensure",
    "mark_error",
    "migrate",
    "open_state",
    "pending",
    "plan_run",
    "recent",
    "register_seen",
    "schema_version",
    "state_remedy",
    "state_unavailable",
]

#: Schema owner key inside ``meta``.  Deliberately the legacy ``"notice"`` so a
#: database created by the old bot (``cea_bot.db``) stays compatible when the
#: user explicitly points ``db_path`` at it.
OWNER = "notice"

#: Busy-retry window (ms) for competing writers.
BUSY_TIMEOUT_MS = 5000

_META_DDL = (
    "CREATE TABLE IF NOT EXISTS meta ("
    "owner TEXT PRIMARY KEY, "
    "schema_version INTEGER NOT NULL)"
)

#: Statements are the schema version (version == number of statements).
#: Appending a statement bumps the version; old databases then fail loudly.
STATEMENTS: tuple[str, ...] = (
    """CREATE TABLE IF NOT EXISTS notice (
        kind INTEGER NOT NULL,
        edit_id TEXT NOT NULL,
        title TEXT NOT NULL,
        dept TEXT NOT NULL DEFAULT '',
        published_on TEXT NOT NULL DEFAULT '',
        first_seen_at TEXT NOT NULL,
        pushed_at TEXT,
        pdf_path TEXT,
        last_error TEXT,
        PRIMARY KEY (kind, edit_id)
    ) STRICT""",
    """CREATE INDEX IF NOT EXISTS ix_notice_pending
        ON notice(published_on DESC, edit_id DESC) WHERE pushed_at IS NULL""",
)

_EXPECTED_VERSION = len(STATEMENTS)


# ---------------------------------------------------------------------------
# Connection, versioning and remedies
# ---------------------------------------------------------------------------


def database_path(conn: sqlite3.Connection) -> str:
    """Return the real file path of the ``main`` database (``""`` for memory)."""

    for _seq, name, file in conn.execute("PRAGMA database_list").fetchall():
        if name == "main":
            return str(file or "")
    return ""


def state_remedy(path: str | Path) -> str:
    """Build the remedy half-sentence ``删除 <path> 后重建``."""

    text = str(path).strip()
    if not text:
        return "删除该状态库后重建"
    return f"删除 {text} 后重建"


def connect(path: str | Path) -> sqlite3.Connection:
    """Open (creating if needed) a SQLite database and apply connection PRAGMAs.

    WAL is only *requested*: an in-memory database answers ``"memory"``, so the
    value is not asserted here (file databases are asserted in the tests).
    ``isolation_level=None`` means every statement commits on its own unless an
    explicit ``BEGIN IMMEDIATE`` transaction is started (as in :func:`plan_run`).
    ``check_same_thread=False`` lets the async service offload serialized calls
    via :func:`asyncio.to_thread` without stalling the event loop.
    """

    conn = sqlite3.connect(str(path), check_same_thread=False)
    conn.isolation_level = None
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute(f"PRAGMA busy_timeout={BUSY_TIMEOUT_MS}")
    conn.execute("PRAGMA foreign_keys=ON")
    return conn


def _incompatible(
    conn: sqlite3.Connection, owner: str, found: int | str, expected: int | None
) -> SchemaVersionError:
    want = "任意合法整数版本" if expected is None else str(expected)
    return SchemaVersionError(
        f"状态库 schema 版本不兼容：owner={owner!r} 已登记版本 {found!r}，"
        f"当前实现期望 {want}。本程序不会自动改表，也不会静默重建状态。"
        f"处置方式：先备份，再 {state_remedy(database_path(conn))}，"
        f"让本次运行重新建表、从下一次定点开始推增量。"
    )


def _ensure_meta(conn: sqlite3.Connection) -> None:
    conn.execute(_META_DDL)


def schema_version(conn: sqlite3.Connection, *, owner: str = OWNER) -> int:
    """Read the registered schema version for ``owner`` (0 = not registered).

    Corrupt values (TEXT in an INTEGER column) raise
    :class:`SchemaVersionError` instead of leaking ``ValueError`` or silently
    pretending the database is new.
    """

    _ensure_meta(conn)
    row = conn.execute(
        "SELECT schema_version FROM meta WHERE owner = ?", (owner,)
    ).fetchone()
    if row is None:
        return 0
    raw = row[0]
    try:
        return int(raw)
    except (TypeError, ValueError) as exc:
        raise _incompatible(conn, owner, raw, None) from exc


def check_version(
    conn: sqlite3.Connection, expected: int, *, owner: str = OWNER
) -> None:
    """Read-only version check; mismatch raises with the actual database path."""

    version = schema_version(conn, owner=owner)
    if version == 0 or version == expected:
        return
    raise _incompatible(conn, owner, version, expected)


def migrate(
    conn: sqlite3.Connection,
    statements: Sequence[str],
    *,
    owner: str = OWNER,
) -> int:
    """Run ``statements`` and register the version (= statement count).

    The version gate runs **before any DDL**: an incompatible database is never
    half-migrated.
    """

    _ensure_meta(conn)
    version = len(statements)
    check_version(conn, version, owner=owner)
    for statement in statements:
        conn.execute(statement)
    conn.execute(
        "INSERT INTO meta (owner, schema_version) VALUES (?, ?) "
        "ON CONFLICT(owner) DO UPDATE SET schema_version = excluded.schema_version",
        (owner, version),
    )
    return version


def ensure(conn: sqlite3.Connection) -> int:
    """Create the notice tables and validate the version."""

    return migrate(conn, STATEMENTS)


def state_unavailable(path: object, exc: BaseException) -> StateUnavailableError:
    """Converge "cannot open/read state" into an actionable business error."""

    return StateUnavailableError(
        f"状态库无法打开或不可用（{type(exc).__name__}: {exc}）：{path}。"
        f"处置方式：先备份，再 {state_remedy(str(path))}。"
    )


def open_state(path: object) -> sqlite3.Connection:
    """Open and prepare the state database (version checked, never rebuilt)."""

    try:
        conn = connect(str(path))
    except (sqlite3.Error, OSError) as exc:
        raise state_unavailable(path, exc) from exc
    try:
        ensure(conn)
    except SchemaVersionError:
        conn.close()
        raise
    except (sqlite3.Error, OSError) as exc:
        conn.close()
        raise state_unavailable(path, exc) from exc
    return conn


# ---------------------------------------------------------------------------
# Incremental state operations
# ---------------------------------------------------------------------------


def register_seen(conn: sqlite3.Connection, brief: NoticeBrief, *, now: str) -> bool:
    """Register "seen"; ``True`` when newly recorded, ``False`` when already known."""

    cursor = conn.execute(
        "INSERT INTO notice (kind, edit_id, title, dept, published_on, first_seen_at) "
        "VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT(kind, edit_id) DO NOTHING",
        (brief.kind, brief.edit_id, brief.title, brief.dept, brief.published_on, now),
    )
    return cursor.rowcount == 1


def pending(conn: sqlite3.Connection, kind: int) -> tuple[NoticeRow, ...]:
    """Pending rows for ``kind``, newest first (same date -> id descending)."""

    rows = conn.execute(
        "SELECT kind, edit_id, title, dept, published_on, pushed_at FROM notice "
        "WHERE kind = ? AND pushed_at IS NULL "
        "ORDER BY published_on DESC, edit_id DESC",
        (int(kind),),
    ).fetchall()
    return tuple(NoticeRow(*row) for row in rows)


def claim_and_mark(
    conn: sqlite3.Connection,
    kind: int,
    edit_id: str,
    *,
    now: str,
    pdf_path: str | None = None,
) -> bool:
    """Claim the row by flipping ``pushed_at`` from NULL; only one caller wins."""

    cursor = conn.execute(
        "UPDATE notice SET pushed_at = ?, pdf_path = ?, last_error = NULL "
        "WHERE kind = ? AND edit_id = ? AND pushed_at IS NULL",
        (now, pdf_path, int(kind), edit_id),
    )
    return cursor.rowcount == 1


def mark_error(conn: sqlite3.Connection, kind: int, edit_id: str, message: str) -> None:
    """Record a per-item failure without touching ``pushed_at`` (retried later)."""

    conn.execute(
        "UPDATE notice SET last_error = ? WHERE kind = ? AND edit_id = ?",
        (message[:500], int(kind), edit_id),
    )


def plan_run(
    conn: sqlite3.Connection,
    kind: int,
    briefs: Sequence[NoticeBrief],
    *,
    now: str,
) -> RunPlan:
    """Register the scanned entries and produce the incremental plan.

    The first run is judged **per column** (no rows for this ``kind``): it only
    establishes a baseline, registering the current front page and marking it
    pushed.  Without it, going live would blast 20 historical notices.  Using a
    global count instead would misjudge a newly added column and mark another
    column's genuinely pending rows as pushed (i.e. drop messages).
    """

    started_tx = False
    if not conn.in_transaction:
        conn.execute("BEGIN IMMEDIATE")
        started_tx = True
    try:
        fresh = (
            conn.execute(
                "SELECT COUNT(*) FROM notice WHERE kind = ?", (int(kind),)
            ).fetchone()[0]
            == 0
        )
        for brief in briefs:
            register_seen(conn, brief, now=now)
        if fresh:
            conn.execute(
                "UPDATE notice SET pushed_at = ? WHERE kind = ? AND pushed_at IS NULL",
                (now, int(kind)),
            )
            plan = RunPlan(baseline=True, pending=())
        else:
            plan = RunPlan(baseline=False, pending=pending(conn, kind))
        if started_tx:
            conn.execute("COMMIT")
        return plan
    except BaseException:
        if started_tx and conn.in_transaction:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:  # pragma: no cover - broken connection
                pass
        raise


def recent(
    conn: sqlite3.Connection,
    *,
    kind: int | None = None,
    limit: int = 20,
    pending_only: bool = False,
) -> tuple[NoticeRow, ...]:
    """Return the most recent rows, optionally filtered by column/pending state."""

    if isinstance(limit, bool) or not isinstance(limit, int) or limit < 0:
        raise ValueError(f"limit must be a non-negative integer, got {limit!r}")
    clauses: list[str] = []
    params: list[object] = []
    if kind is not None:
        clauses.append("kind = ?")
        params.append(int(kind))
    if pending_only:
        clauses.append("pushed_at IS NULL")
    where = f"WHERE {' AND '.join(clauses)} " if clauses else ""
    params.append(int(limit))
    rows = conn.execute(
        "SELECT kind, edit_id, title, dept, published_on, pushed_at FROM notice "
        f"{where}ORDER BY published_on DESC, edit_id DESC LIMIT ?",
        params,
    ).fetchall()
    return tuple(NoticeRow(*row) for row in rows)
