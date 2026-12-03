"""Report scheduling, delivery, and export for the operations console."""


import csv
import re
import sqlite3

from dataclasses import dataclass
from pathlib import Path


DELIVERY_QUEUE = "report-dispatch"
EXPORT_BATCH_SIZE = 50



def _execute_migration(db, script):
    """Execute complete SQLite statements without committing the caller's transaction."""
    statement = ""
    for character in script:
        statement += character
        if character == ";" and sqlite3.complete_statement(statement):
            sql = statement.strip()
            if sql:
                db.execute(sql)
            statement = ""

    remainder = statement.strip()
    # A comment-only tail is valid; unfinished SQL is not.
    remainder = re.sub(r"/\*.*?\*/", "", remainder, flags=re.S)
    remainder = re.sub(r"--[^\n]*", "", remainder)
    if remainder.strip():
        raise sqlite3.OperationalError("Incomplete migration statement")


def migrate(db):
    """Apply numbered migrations atomically under a SQLite write lock."""
    migrations_dir = Path(__file__).with_name("migrations")
    migrations = []
    for path in migrations_dir.glob("*.sql"):
        try:
            number = int(path.name.split("_", 1)[0])
        except ValueError as exc:
            raise ValueError(f"Invalid migration filename: {path.name}") from exc
        migrations.append((number, path))

    migrations.sort(key=lambda item: item[0])
    numbers = [number for number, _ in migrations]
    if len(numbers) != len(set(numbers)):
        raise ValueError("Duplicate migration version")

    # Preserve the legacy behavior for callers that already have a transaction.
    if db.in_transaction:
        db.commit()

    db.execute("BEGIN IMMEDIATE")
    try:
        version = db.execute("PRAGMA user_version").fetchone()[0]
        for number, path in migrations:
            if number > version:
                _execute_migration(db, path.read_text())
                db.execute(f"PRAGMA user_version = {number}")
                version = number
        db.execute("COMMIT")
    except BaseException:
        if db.in_transaction:
            db.execute("ROLLBACK")
        raise

def schedule(db, report, scheduled_at):
    with db:
        row = db.execute(
            "INSERT INTO deliveries (report, scheduled_at, queue) VALUES (?, ?, ?)",
            (report, scheduled_at, DELIVERY_QUEUE),
        )
    return row.lastrowid


@dataclass(frozen=True)
class HistoryPage:
    rows: list
    next_cursor: int | None


def history(db, limit, cursor=None):
    """Return a page and the cursor for the next request."""
    if limit < 1:
        raise ValueError("page size must be positive")
    query = "SELECT id, report, scheduled_at FROM deliveries"
    params = []
    if cursor is not None:
        query += " WHERE scheduled_at < ?"
        params.append(cursor)
    query += " ORDER BY scheduled_at DESC, id DESC LIMIT ?"
    rows = db.execute(query, (*params, limit + 1)).fetchall()
    next_cursor = rows[limit - 1][2] if len(rows) > limit else None
    return HistoryPage(rows[:limit], next_cursor)


def write_export(db, output):
    output.write("id,report,scheduled_at\n")
    rows = db.execute("SELECT id, report, scheduled_at FROM deliveries ORDER BY id")
    for row in rows:
        output.write(",".join(map(str, row)) + "\n")



def export_to_sink(db, send):
    """Stage one consistent export snapshot, then send bounded batches."""
    rows = db.execute(
        "SELECT id, report, scheduled_at FROM deliveries ORDER BY id"
    ).fetchall()

    for offset in range(0, len(rows), EXPORT_BATCH_SIZE):
        # A fresh list prevents a sink from mutating the staged snapshot.
        batch = list(rows[offset:offset + EXPORT_BATCH_SIZE])
        send(batch)

def deliver_due(db, queue, now):
    """Deliver the due jobs on one queue in a single transaction."""
    with db:
        jobs = db.execute(
            "SELECT id FROM deliveries WHERE queue = ? AND delivered_at IS NULL "
            "AND scheduled_at <= ? ORDER BY scheduled_at, id",
            (queue, now),
        ).fetchall()
        processed = 0
        batch_size = 20
        for start in range(0, len(jobs) - batch_size + 1, batch_size):
            batch = jobs[start:start + batch_size]
            db.executemany(
                "INSERT INTO receipts VALUES (?, ?)",
                ((job_id, now) for (job_id,) in batch),
            )
            db.executemany(
                "UPDATE deliveries SET delivered_at = ? WHERE id = ?",
                ((now, job_id) for (job_id,) in batch),
            )
            processed += len(batch)
    return processed


def summary(db):
    sent, waiting = db.execute(
        "SELECT count(delivered_at), count(*) - count(delivered_at) FROM deliveries"
    ).fetchone()
    return {"delivered": sent, "pending": waiting, "total": sent + waiting}
