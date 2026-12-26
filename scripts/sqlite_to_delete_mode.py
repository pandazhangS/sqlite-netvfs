#!/usr/bin/env python3
"""Convert SQLite databases back to rollback DELETE journal mode.

Downgrading from sqlite-netvfs SnapshotApply / sidecar deployments to the
default OpenClaw NFS layout needs single-file SQLite databases whose header
does not persist `journal_mode=wal` (OpenClaw defaults to rollback/DELETE on
network filesystems and can fail to open a WAL-mode bare DB on NFS).

Stop the sidecar and every OpenClaw/Gateway writer first, then run:

  netvfs-sidecar downgrade /path/to/db-or-directory [more ...]

The Rust sidecar embeds SQLite and provides the same conversion without a
Python dependency. This script is a standalone fallback for Python-only
environments:

  python3 scripts/sqlite_to_delete_mode.py /path/to/db-or-directory [more ...]

For each SQLite file the script:
  1. checkpoints and truncates any WAL,
  2. switches `PRAGMA journal_mode=DELETE` (rollback journal),
  3. runs quick_check (or integrity_check with --full-integrity),
  4. removes empty -wal/-shm/-journal leftovers and verifies the header
     format read/write version bytes are back to rollback (1, 1).

It is safe to point at a durable root containing `snapshot.db` files or at
restored OpenClaw state/agent databases. Non-SQLite files inside directories
are skipped. Existing non-empty sidecar files make the conversion fail instead
of deleting possible uncheckpointed data.
"""
from __future__ import annotations

import argparse
import json
import os
import sqlite3
import sys

SQLITE_MAGIC = b"SQLite format 3\x00"
DB_SUFFIXES = (".db", ".sqlite", ".sqlite3")


def is_sqlite_file(path: str) -> bool:
    try:
        with open(path, "rb") as fh:
            return fh.read(16) == SQLITE_MAGIC
    except OSError:
        return False


def read_header_flags(path: str) -> tuple[int, int]:
    with open(path, "rb") as fh:
        header = fh.read(100)
    if len(header) < 20:
        return (0, 0)
    return (header[18], header[19])


def list_targets(paths: list[str]) -> tuple[list[tuple[str, bool]], list[str]]:
    """Return ([(path, explicit_file)], errors)."""
    targets: list[tuple[str, bool]] = []
    errors: list[str] = []
    for raw in paths:
        path = os.path.abspath(raw)
        if os.path.isfile(path):
            targets.append((path, True))
            continue
        if not os.path.isdir(path):
            errors.append(f"not found: {raw}")
            continue
        for root, dirs, files in os.walk(path):
            dirs.sort()
            for name in sorted(files):
                if not name.lower().endswith(DB_SUFFIXES):
                    continue
                full = os.path.join(root, name)
                if os.path.isfile(full) and is_sqlite_file(full):
                    targets.append((full, False))
    # Drop duplicates while preserving order.
    seen = set()
    unique: list[tuple[str, bool]] = []
    for target in targets:
        if target[0] not in seen:
            seen.add(target[0])
            unique.append(target)
    return unique, errors


def fsync_path(path: str) -> None:
    flags = (os.O_RDONLY if os.name == "posix" else os.O_RDWR) | getattr(os, "O_BINARY", 0)
    fd = os.open(path, flags)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def fsync_dir(path: str) -> None:
    if os.name != "posix":
        return
    try:
        fd = os.open(path or ".", os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
    except OSError:
        pass


def convert_one(path: str, full_integrity: bool, dry_run: bool) -> dict:
    if not is_sqlite_file(path):
        raise RuntimeError("not a SQLite database")

    sidecars = [path + suffix for suffix in ("-wal", "-shm", "-journal")]
    before_sidecars = {
        os.path.basename(side): os.path.getsize(side)
        for side in sidecars
        if os.path.exists(side)
    }

    if dry_run:
        uri = "file:" + path.replace("\\", "/").replace("?", "%3f") + "?mode=ro"
        conn = sqlite3.connect(uri, uri=True, timeout=30)
        try:
            mode = str(conn.execute("PRAGMA journal_mode").fetchone()[0]).lower()
        finally:
            conn.close()
        flags = read_header_flags(path)
        return {
            "path": path,
            "dry_run": True,
            "journal_mode_before": mode,
            "header_format_version": list(flags),
            "sidecars": before_sidecars,
        }

    conn = sqlite3.connect(path, timeout=30, isolation_level=None)
    try:
        conn.execute("PRAGMA busy_timeout=30000")
        before = str(conn.execute("PRAGMA journal_mode").fetchone()[0]).lower()
        if before == "wal":
            row = conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()
            busy = int(row[0]) if row else 0
            if busy != 0:
                raise RuntimeError(
                    f"WAL checkpoint is busy (busy={busy}); stop all writers and retry"
                )
        after = str(conn.execute("PRAGMA journal_mode=DELETE").fetchone()[0]).lower()
        if after != "delete":
            raise RuntimeError(f"could not switch journal_mode to delete, got {after}")
        conn.execute("PRAGMA synchronous=FULL")
        pragma = "integrity_check" if full_integrity else "quick_check"
        result = [str(row[0]) for row in conn.execute(f"PRAGMA {pragma}").fetchall()]
        if result != ["ok"]:
            raise RuntimeError(f"{pragma} failed: {result}")
        page_size = int(conn.execute("PRAGMA page_size").fetchone()[0])
        page_count = int(conn.execute("PRAGMA page_count").fetchone()[0])
    finally:
        conn.close()

    removed = []
    for side in sidecars:
        if not os.path.exists(side):
            continue
        if os.path.getsize(side) != 0:
            raise RuntimeError(
                f"leftover non-empty sidecar {side}; stop writers and retry"
            )
        os.unlink(side)
        removed.append(os.path.basename(side))

    fsync_path(path)
    fsync_dir(os.path.dirname(path))
    flags = read_header_flags(path)
    if flags != (1, 1):
        raise RuntimeError(
            f"header format read/write versions are still {flags}, expected (1, 1)"
        )
    return {
        "path": path,
        "dry_run": False,
        "journal_mode_before": before,
        "journal_mode_after": after,
        "integrity_check": pragma,
        "page_size": page_size,
        "page_count": page_count,
        "size_bytes": os.path.getsize(path),
        "removed_sidecars": removed,
        "header_format_version": list(flags),
    }


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Convert SQLite DB(s) back to rollback DELETE journal mode for downgrade"
    )
    parser.add_argument("paths", nargs="+", help="SQLite file(s) or directory(ies) to convert")
    parser.add_argument(
        "--full-integrity",
        action="store_true",
        help="use integrity_check instead of quick_check",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="only report current journal mode and sidecars",
    )
    parser.add_argument("--json", action="store_true", help="print JSON output")
    args = parser.parse_args()

    targets, errors = list_targets(args.paths)
    if not targets and not errors:
        print("no SQLite database files found", file=sys.stderr)
        return 2
    for err in errors:
        print(f"ERROR {err}", file=sys.stderr)

    records = []
    failed = bool(errors)
    for path, explicit in targets:
        if not is_sqlite_file(path):
            message = "not a SQLite database"
            if explicit:
                failed = True
                records.append({"path": path, "ok": False, "error": message})
                if not args.json:
                    print(f"FAIL {path}: {message}", file=sys.stderr)
            continue
        try:
            record = convert_one(path, args.full_integrity, args.dry_run)
            record["ok"] = True
            records.append(record)
            if not args.json:
                if record.get("dry_run"):
                    print(
                        f"DRY {path}: journal_mode={record['journal_mode_before']} "
                        f"header={record['header_format_version']} sidecars={record['sidecars']}"
                    )
                else:
                    print(
                        f"OK {path}: {record['journal_mode_before']} -> "
                        f"{record['journal_mode_after']} {record['integrity_check']}=ok "
                        f"{record['size_bytes']}B removed={record['removed_sidecars']}"
                    )
        except Exception as exc:  # noqa: BLE001
            failed = True
            records.append({"path": path, "ok": False, "error": str(exc)})
            if not args.json:
                print(f"FAIL {path}: {exc}", file=sys.stderr)

    if args.json:
        print(json.dumps({"ok": not failed, "files": records}, indent=2))
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
