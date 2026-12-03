"""Run the report service with Python 3.10 or later."""

import argparse
import json
import sqlite3
import sys
from contextlib import closing
from dataclasses import asdict

import reports


def main():
    parser = argparse.ArgumentParser(description="Schedule reports and inspect deliveries.")
    parser.add_argument("--db", default="reports.sqlite")
    commands = parser.add_subparsers(required=True, dest="command")
    schedule = commands.add_parser("schedule")
    schedule.add_argument("name")
    schedule.add_argument("at", type=int, help="Unix time in seconds")
    work = commands.add_parser("work")
    work.add_argument("--queue", required=True)
    work.add_argument("--now", type=int, required=True)
    history = commands.add_parser("history")
    history.add_argument("--limit", type=int, default=20)
    history.add_argument("--cursor", type=int)
    commands.add_parser("export")
    commands.add_parser("summary")
    commands.add_parser("archive")
    commands.add_parser("upgrade")
    args = parser.parse_args()
    with closing(sqlite3.connect(args.db)) as db:
        if args.command != "upgrade":
            initialized = db.execute(
                "SELECT 1 FROM sqlite_master "
                "WHERE type='table' AND name='deliveries'"
            ).fetchone()
            if not initialized:
                print(
                    "Database schema is not initialized. "
                    "Run `python3 console.py --db "
                    + repr(args.db)
                    + " upgrade` first.",
                    file=sys.stderr,
                )
                return 2

        if args.command == "upgrade":
            reports.migrate(db)
            print(db.execute("PRAGMA user_version").fetchone()[0])
        elif args.command == "schedule":
            print(reports.schedule(db, args.name, args.at))
        elif args.command == "work":
            print(reports.deliver_due(db, args.queue, args.now))
        elif args.command == "history":
            print(json.dumps(asdict(reports.history(db, args.limit, args.cursor))))
        elif args.command == "export":
            reports.write_export(db, sys.stdout)
        elif args.command == "summary":
            print(json.dumps(reports.summary(db)))
        elif args.command == "archive":
            reports.export_to_sink(db, lambda batch: print(json.dumps(batch)))


if __name__ == "__main__":
    main()
