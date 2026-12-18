#!/usr/bin/env python3
"""
reject_pipeline.py - load a CSV into SQLite, setting aside failing rows in a
`rejects` table with a reason code. Rows are NEVER dropped and NEVER corrected.

Tables
------
raw_rows         every data line in the file, stored exactly as read
loaded_customers rows that passed every rule (values identical to the source text)
rejects          rows that failed >= 1 rule: source_file, line_no, reason_code,
                 reason_detail (all failed rules), raw_line (untouched)
load_audit       one row per successful load with the reconciliation counts

Invariant enforced on every load (the load is rolled back if it fails):
    file row count == raw_rows == loaded_customers + rejects
    and every raw line is in exactly one of loaded_customers / rejects.

Definitions
-----------
* A "row" is one physical data line after the header (header = line 1).
* line_no is the physical line number in the file, so line_no 5 is line 5 of the file.
* Standard library only (Python 3.8+).
"""
import argparse
import codecs
import csv
import os
import re
import sqlite3
import sys
from datetime import date, datetime, timezone
from decimal import Decimal

EXPECTED_HEADER = ["customer_id", "name", "email", "signup_date", "amount"]

SCHEMA = """
CREATE TABLE IF NOT EXISTS raw_rows (
    source_file TEXT    NOT NULL,
    line_no     INTEGER NOT NULL,
    raw_line    TEXT    NOT NULL,
    PRIMARY KEY (source_file, line_no)
);
CREATE TABLE IF NOT EXISTS loaded_customers (
    source_file TEXT    NOT NULL,
    line_no     INTEGER NOT NULL,
    customer_id INTEGER NOT NULL,
    name        TEXT    NOT NULL,
    email       TEXT    NOT NULL,
    signup_date TEXT    NOT NULL,
    amount      TEXT    NOT NULL,
    PRIMARY KEY (source_file, line_no),
    UNIQUE (source_file, customer_id)
);
CREATE TABLE IF NOT EXISTS rejects (
    source_file   TEXT    NOT NULL CHECK (length(source_file) > 0),
    line_no       INTEGER NOT NULL,
    reason_code   TEXT    NOT NULL CHECK (length(reason_code) > 0),
    reason_detail TEXT    NOT NULL,
    raw_line      TEXT    NOT NULL,
    PRIMARY KEY (source_file, line_no)
);
CREATE TABLE IF NOT EXISTS load_audit (
    audit_id      INTEGER PRIMARY KEY AUTOINCREMENT,
    source_file   TEXT    NOT NULL,
    run_at        TEXT    NOT NULL,
    file_rows     INTEGER NOT NULL,
    raw_rows      INTEGER NOT NULL,
    loaded_rows   INTEGER NOT NULL,
    rejected_rows INTEGER NOT NULL,
    reconciled    INTEGER NOT NULL
);
"""

REASON_CODES = {
    "INVALID_ENCODING": "line is not valid UTF-8 (stored byte-for-byte as latin-1 text)",
    "EMPTY_ROW": "blank line",
    "MALFORMED_CSV": "CSV quoting error; line could not be parsed",
    "WRONG_COLUMN_COUNT": "number of fields differs from the header",
    "WHITESPACE_PADDING": "leading/trailing whitespace in a field (not trimmed)",
    "MISSING_CUSTOMER_ID": "customer_id empty",
    "INVALID_CUSTOMER_ID": "customer_id is not a positive integer without leading zeros",
    "DUPLICATE_CUSTOMER_ID": "customer_id already loaded earlier in this file",
    "MISSING_NAME": "name empty",
    "MISSING_EMAIL": "email empty",
    "INVALID_EMAIL": "email is not of the form local@domain.tld",
    "MISSING_DATE": "signup_date empty",
    "INVALID_DATE": "signup_date is not a real YYYY-MM-DD date",
    "FUTURE_DATE": "signup_date is after today",
    "MISSING_AMOUNT": "amount empty",
    "INVALID_AMOUNT": "amount is not a decimal with at most 2 places",
    "NEGATIVE_AMOUNT": "amount is below zero",
}

EMAIL_RE = re.compile(r"[^@\s,]+@[^@\s,]+\.[^@\s,]+")
ID_RE = re.compile(r"[1-9][0-9]*")
DATE_RE = re.compile(r"\d{4}-\d{2}-\d{2}")
AMOUNT_RE = re.compile(r"-?\d+(\.\d{1,2})?")


class HeaderError(Exception):
    """The file's header is missing or does not match the expected columns."""


class ReconciliationError(Exception):
    """Row counts or coverage do not reconcile; the load is rolled back."""


# --------------------------------------------------------------------------- #
# Reading the file
# --------------------------------------------------------------------------- #
def read_lines(path):
    """Physical lines as bytes, without line terminators (\\n, \\r\\n or \\r)."""
    with open(path, "rb") as fh:
        return fh.read().splitlines()


def count_file_rows(path):
    """Independent row count: text-mode line iteration, minus the header.

    Deliberately uses a different mechanism from read_lines() so the
    reconciliation compares two separate counts of the same file.
    """
    with open(path, "r", encoding="latin-1", newline=None) as fh:
        return sum(1 for _ in fh) - 1


def decode_line(raw):
    """Return (text, is_valid_utf8). Invalid bytes are kept via latin-1."""
    try:
        return raw.decode("utf-8"), True
    except UnicodeDecodeError:
        return raw.decode("latin-1"), False


# --------------------------------------------------------------------------- #
# Validation (detects problems only; it never changes a value)
# --------------------------------------------------------------------------- #
def classify(text, utf8_ok, seen_ids, today):
    """Return (problems, fields). problems is a list of (code, detail);
    empty means the row is valid. fields is the parsed list or None."""
    problems = []
    if not utf8_ok:
        problems.append(("INVALID_ENCODING", "line is not valid UTF-8"))

    if text.strip() == "":
        problems.append(("EMPTY_ROW", "blank line"))
        return problems, None

    try:
        fields = next(csv.reader([text], strict=True))
    except (csv.Error, StopIteration) as exc:
        problems.append(("MALFORMED_CSV", str(exc)))
        return problems, None

    if len(fields) != len(EXPECTED_HEADER):
        problems.append(
            ("WRONG_COLUMN_COUNT",
             f"expected {len(EXPECTED_HEADER)} columns, found {len(fields)}")
        )
        return problems, None

    cid, name, email, sdate, amount = fields

    padded = [c for c, v in zip(EXPECTED_HEADER, fields) if v != v.strip()]
    if padded:
        problems.append(("WHITESPACE_PADDING",
                         "leading/trailing whitespace in: " + ", ".join(padded)))

    # customer_id
    if cid.strip() == "":
        problems.append(("MISSING_CUSTOMER_ID", "customer_id is empty"))
    elif not ID_RE.fullmatch(cid):
        problems.append(("INVALID_CUSTOMER_ID", f"customer_id {cid!r} is not a positive integer"))
    elif int(cid) in seen_ids:
        problems.append(("DUPLICATE_CUSTOMER_ID", f"customer_id {cid} already loaded"))

    # name
    if name.strip() == "":
        problems.append(("MISSING_NAME", "name is empty"))

    # email
    if email.strip() == "":
        problems.append(("MISSING_EMAIL", "email is empty"))
    elif not EMAIL_RE.fullmatch(email):
        problems.append(("INVALID_EMAIL", f"email {email!r} is not local@domain.tld"))

    # signup_date
    if sdate.strip() == "":
        problems.append(("MISSING_DATE", "signup_date is empty"))
    else:
        parsed = None
        if DATE_RE.fullmatch(sdate):
            try:
                parsed = datetime.strptime(sdate, "%Y-%m-%d").date()
            except ValueError:
                parsed = None
        if parsed is None:
            problems.append(("INVALID_DATE", f"signup_date {sdate!r} is not a real YYYY-MM-DD date"))
        elif parsed > today:
            problems.append(("FUTURE_DATE", f"signup_date {sdate} is after {today.isoformat()}"))

    # amount
    if amount.strip() == "":
        problems.append(("MISSING_AMOUNT", "amount is empty"))
    elif not AMOUNT_RE.fullmatch(amount):
        problems.append(("INVALID_AMOUNT", f"amount {amount!r} is not a decimal with <= 2 places"))
    elif Decimal(amount) < 0:
        problems.append(("NEGATIVE_AMOUNT", f"amount {amount} is below zero"))

    return problems, fields


# --------------------------------------------------------------------------- #
# Loading and reconciliation
# --------------------------------------------------------------------------- #
def init_schema(conn):
    conn.executescript(SCHEMA)


def reconcile_file(conn, path):
    """Compare the file's row count with what the database holds.

    Raises ReconciliationError on any mismatch. Returns the counts.
    """
    src = os.path.basename(path)
    file_rows = count_file_rows(path)

    def one(sql):
        return conn.execute(sql, (src,)).fetchone()[0]

    raw = one("SELECT COUNT(*) FROM raw_rows WHERE source_file = ?")
    loaded = one("SELECT COUNT(*) FROM loaded_customers WHERE source_file = ?")
    rejected = one("SELECT COUNT(*) FROM rejects WHERE source_file = ?")
    overlap = one(
        "SELECT COUNT(*) FROM loaded_customers l JOIN rejects r "
        "ON r.source_file = l.source_file AND r.line_no = l.line_no "
        "WHERE l.source_file = ?"
    )
    orphans = one(
        "SELECT COUNT(*) FROM raw_rows w WHERE w.source_file = ? "
        "AND NOT EXISTS (SELECT 1 FROM loaded_customers l "
        "                WHERE l.source_file = w.source_file AND l.line_no = w.line_no) "
        "AND NOT EXISTS (SELECT 1 FROM rejects r "
        "                WHERE r.source_file = w.source_file AND r.line_no = w.line_no)"
    )
    stats = {
        "source_file": src,
        "file_rows": file_rows,
        "raw_rows": raw,
        "loaded_rows": loaded,
        "rejected_rows": rejected,
    }
    problems = []
    if raw != file_rows:
        problems.append(f"raw_rows ({raw}) != file row count ({file_rows})")
    if loaded + rejected != raw:
        problems.append(f"loaded ({loaded}) + rejected ({rejected}) != raw_rows ({raw})")
    if overlap:
        problems.append(f"{overlap} row(s) are in both loaded and rejects")
    if orphans:
        problems.append(f"{orphans} raw row(s) are in neither loaded nor rejects")
    if problems:
        raise ReconciliationError("; ".join(problems))
    return stats


def load_file(conn, path, today=None):
    """Load one CSV. Atomic: either everything reconciles and commits, or nothing changes."""
    today = today or date.today()
    src = os.path.basename(path)

    lines = read_lines(path)
    if not lines:
        raise HeaderError(f"{src}: file is empty (no header)")
    header = lines[0]
    if header.startswith(codecs.BOM_UTF8):
        header = header[len(codecs.BOM_UTF8):]
    try:
        header_text = header.decode("utf-8")
    except UnicodeDecodeError:
        raise HeaderError(f"{src}: header is not valid UTF-8")
    cols = next(csv.reader([header_text]), [])
    if cols != EXPECTED_HEADER:
        raise HeaderError(f"{src}: header {cols} does not match expected {EXPECTED_HEADER}")

    init_schema(conn)
    seen_ids = set()

    with conn:  # one transaction; an exception rolls everything back, including the DELETEs
        for table in ("raw_rows", "loaded_customers", "rejects"):
            conn.execute(f"DELETE FROM {table} WHERE source_file = ?", (src,))

        for line_no, raw in enumerate(lines[1:], start=2):
            text, utf8_ok = decode_line(raw)
            conn.execute(
                "INSERT INTO raw_rows (source_file, line_no, raw_line) VALUES (?, ?, ?)",
                (src, line_no, text),
            )
            problems, fields = classify(text, utf8_ok, seen_ids, today)
            if problems:
                conn.execute(
                    "INSERT INTO rejects (source_file, line_no, reason_code, reason_detail, raw_line) "
                    "VALUES (?, ?, ?, ?, ?)",
                    (src, line_no, problems[0][0],
                     "; ".join(f"{c}: {d}" for c, d in problems), text),
                )
            else:
                cid, name, email, sdate, amount = fields
                conn.execute(
                    "INSERT INTO loaded_customers "
                    "(source_file, line_no, customer_id, name, email, signup_date, amount) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?)",
                    (src, line_no, int(cid), name, email, sdate, amount),
                )
                seen_ids.add(int(cid))

        stats = reconcile_file(conn, path)  # raises -> rollback
        conn.execute(
            "INSERT INTO load_audit (source_file, run_at, file_rows, raw_rows, loaded_rows, "
            "rejected_rows, reconciled) VALUES (?, ?, ?, ?, ?, ?, 1)",
            (src, datetime.now(timezone.utc).isoformat(timespec="seconds"),
             stats["file_rows"], stats["raw_rows"], stats["loaded_rows"], stats["rejected_rows"]),
        )
    return stats


# --------------------------------------------------------------------------- #
# CLI
# --------------------------------------------------------------------------- #
def _print_stats(stats):
    print(f"source file     : {stats['source_file']}")
    print(f"file row count  : {stats['file_rows']}")
    print(f"raw_rows        : {stats['raw_rows']}")
    print(f"loaded          : {stats['loaded_rows']}")
    print(f"rejects         : {stats['rejected_rows']}")
    total = stats["loaded_rows"] + stats["rejected_rows"]
    print(f"loaded + rejects: {total}  "
          f"({'MATCHES' if total == stats['file_rows'] == stats['raw_rows'] else 'MISMATCH'})")


def cmd_summary(conn, source_file):
    sql = "SELECT reason_code, COUNT(*) FROM rejects"
    args = ()
    if source_file:
        sql += " WHERE source_file = ?"
        args = (os.path.basename(source_file),)
    sql += " GROUP BY reason_code ORDER BY COUNT(*) DESC, reason_code"
    rows = conn.execute(sql, args).fetchall()
    if not rows:
        print("no rejects")
        return
    width = max(len(r[0]) for r in rows)
    for code, n in rows:
        print(f"{code:<{width}}  {n}")


def cmd_lookup(conn, source_file, line_no):
    src = os.path.basename(source_file)
    rej = conn.execute(
        "SELECT reason_code, reason_detail, raw_line FROM rejects "
        "WHERE source_file = ? AND line_no = ?", (src, line_no)).fetchone()
    if rej:
        print(f"{src} line {line_no}: REJECTED")
        print(f"  reason_code  : {rej[0]}")
        print(f"  reason_detail: {rej[1]}")
        print(f"  raw_line     : {rej[2]!r}")
        return 0
    ok = conn.execute(
        "SELECT customer_id, name, email, signup_date, amount FROM loaded_customers "
        "WHERE source_file = ? AND line_no = ?", (src, line_no)).fetchone()
    if ok:
        print(f"{src} line {line_no}: LOADED {ok}")
        return 0
    print(f"{src} line {line_no}: not found")
    return 1


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--db", default="warehouse.db", help="SQLite file (default: warehouse.db)")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p = sub.add_parser("load", help="load a CSV and reconcile counts")
    p.add_argument("file")
    p = sub.add_parser("reconcile", help="re-check stored counts against the file")
    p.add_argument("file")
    p = sub.add_parser("summary", help="rejects grouped by reason code")
    p.add_argument("--file")
    p = sub.add_parser("lookup", help="show what happened to one line of a file")
    p.add_argument("file")
    p.add_argument("line", type=int)
    sub.add_parser("codes", help="list reason codes")

    args = parser.parse_args(argv)

    if args.cmd == "codes":
        for code, desc in REASON_CODES.items():
            print(f"{code:<24} {desc}")
        return 0

    conn = sqlite3.connect(args.db)
    try:
        if args.cmd == "load":
            _print_stats(load_file(conn, args.file))
        elif args.cmd == "reconcile":
            _print_stats(reconcile_file(conn, args.file))
        elif args.cmd == "summary":
            cmd_summary(conn, args.file)
        elif args.cmd == "lookup":
            return cmd_lookup(conn, args.file, args.line)
    except (HeaderError, ReconciliationError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2
    finally:
        conn.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
