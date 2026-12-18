"""Tests mapped to the three 'done when' criteria. Run: python -m unittest -v"""
import os
import sqlite3
import tempfile
import unittest
from datetime import date
from unittest import mock

import reject_pipeline as rp

HERE = os.path.dirname(os.path.abspath(__file__))
SAMPLE = os.path.join(HERE, "sample_customers.csv")
TODAY = date(2026, 12, 15)


class Base(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.conn = sqlite3.connect(os.path.join(self.tmp.name, "t.db"))
        self.addCleanup(self.conn.close)

    def write(self, name, data: bytes):
        path = os.path.join(self.tmp.name, name)
        with open(path, "wb") as fh:
            fh.write(data)
        return path

    def count(self, table, src=None):
        sql = f"SELECT COUNT(*) FROM {table}"
        args = ()
        if src:
            sql += " WHERE source_file = ?"
            args = (src,)
        return self.conn.execute(sql, args).fetchone()[0]


class SampleFileTests(Base):
    def setUp(self):
        super().setUp()
        self.stats = rp.load_file(self.conn, SAMPLE, today=TODAY)
        with open(SAMPLE, "rb") as fh:
            self.file_lines = fh.read().splitlines()

    # Criterion 1: rejects table exists; every failing row has reason code + source file
    def test_rejects_table_exists(self):
        names = {r[0] for r in self.conn.execute(
            "SELECT name FROM sqlite_master WHERE type='table'")}
        self.assertIn("rejects", names)

    def test_every_reject_has_reason_code_and_source_file(self):
        bad = self.conn.execute(
            "SELECT COUNT(*) FROM rejects WHERE reason_code IS NULL OR reason_code = '' "
            "OR source_file IS NULL OR source_file = ''").fetchone()[0]
        self.assertEqual(bad, 0)
        self.assertGreater(self.count("rejects"), 0)
        self.assertEqual(
            {r[0] for r in self.conn.execute("SELECT DISTINCT source_file FROM rejects")},
            {"sample_customers.csv"})

    def test_every_reason_code_is_documented(self):
        used = {r[0] for r in self.conn.execute("SELECT DISTINCT reason_code FROM rejects")}
        self.assertTrue(used <= set(rp.REASON_CODES), used - set(rp.REASON_CODES))

    # Criterion 2: querying rejects for a known bad row shows its reason code
    def test_known_bad_rows_show_their_reason_code(self):
        expected = {
            5: "INVALID_EMAIL", 6: "MISSING_NAME", 7: "INVALID_DATE",
            8: "NEGATIVE_AMOUNT", 9: "INVALID_AMOUNT", 10: "DUPLICATE_CUSTOMER_ID",
            11: "MISSING_CUSTOMER_ID", 12: "INVALID_CUSTOMER_ID",
            13: "WRONG_COLUMN_COUNT", 14: "WRONG_COLUMN_COUNT", 15: "EMPTY_ROW",
            16: "WHITESPACE_PADDING", 17: "FUTURE_DATE", 20: "MISSING_EMAIL",
            21: "MISSING_DATE", 22: "MISSING_AMOUNT", 23: "MALFORMED_CSV",
        }
        for line_no, code in expected.items():
            row = self.conn.execute(
                "SELECT reason_code FROM rejects WHERE source_file = ? AND line_no = ?",
                ("sample_customers.csv", line_no)).fetchone()
            self.assertIsNotNone(row, f"line {line_no} missing from rejects")
            self.assertEqual(row[0], code, f"line {line_no}")

    # Criterion 3: raw, loaded and rejects add up to the file's row count
    def test_counts_reconcile_to_file_row_count(self):
        file_rows = len(self.file_lines) - 1
        self.assertEqual(file_rows, 24)
        self.assertEqual(self.count("raw_rows"), file_rows)
        self.assertEqual(self.count("loaded_customers") + self.count("rejects"), file_rows)
        self.assertEqual((self.stats["loaded_rows"], self.stats["rejected_rows"]), (7, 17))

    def test_every_line_in_exactly_one_destination(self):
        both = self.conn.execute(
            "SELECT COUNT(*) FROM loaded_customers l JOIN rejects r USING (source_file, line_no)"
        ).fetchone()[0]
        neither = self.conn.execute(
            "SELECT COUNT(*) FROM raw_rows w WHERE NOT EXISTS (SELECT 1 FROM loaded_customers l "
            "WHERE l.line_no = w.line_no) AND NOT EXISTS (SELECT 1 FROM rejects r "
            "WHERE r.line_no = w.line_no)").fetchone()[0]
        self.assertEqual((both, neither), (0, 0))

    # Never dropped, never corrected
    def test_rejected_rows_are_stored_untouched(self):
        for line_no, raw_line in self.conn.execute("SELECT line_no, raw_line FROM rejects"):
            self.assertEqual(raw_line, self.file_lines[line_no - 1].decode("utf-8"))

    def test_loaded_values_equal_source_text(self):
        row = self.conn.execute(
            "SELECT customer_id, name, email, signup_date, amount FROM loaded_customers "
            "WHERE line_no = 19").fetchone()
        self.assertEqual(row, (1016, "Bose, Tanvi", "tanvi.bose@example.com", "2024-11-03", "130.75"))

    def test_duplicate_keeps_first_and_rejects_later(self):
        first = self.conn.execute(
            "SELECT 1 FROM loaded_customers WHERE line_no = 2 AND customer_id = 1001").fetchone()
        self.assertIsNotNone(first)

    def test_reload_is_idempotent_and_audited(self):
        rp.load_file(self.conn, SAMPLE, today=TODAY)
        self.assertEqual((self.count("raw_rows"), self.count("loaded_customers"),
                          self.count("rejects")), (24, 7, 17))
        self.assertEqual(self.count("load_audit"), 2)


class EdgeCaseTests(Base):
    HEADER = b"customer_id,name,email,signup_date,amount"

    def test_header_mismatch_is_refused(self):
        path = self.write("bad_header.csv", b"id,name\n1,x\n")
        with self.assertRaises(rp.HeaderError):
            rp.load_file(self.conn, path, today=TODAY)

    def test_empty_file_is_refused(self):
        path = self.write("empty.csv", b"")
        with self.assertRaises(rp.HeaderError):
            rp.load_file(self.conn, path, today=TODAY)

    def test_invalid_utf8_is_rejected_not_dropped(self):
        path = self.write("enc.csv", self.HEADER + b"\n1,Caf\xe9,a@b.co,2024-01-01,5.00\n")
        stats = rp.load_file(self.conn, path, today=TODAY)
        self.assertEqual((stats["loaded_rows"], stats["rejected_rows"]), (0, 1))
        code, raw = self.conn.execute("SELECT reason_code, raw_line FROM rejects").fetchone()
        self.assertEqual(code, "INVALID_ENCODING")
        self.assertEqual(raw, "1,Caf\xe9,a@b.co,2024-01-01,5.00")

    def test_crlf_and_bom_and_no_trailing_newline(self):
        data = (b"\xef\xbb\xbf" + self.HEADER + b"\r\n"
                b"1,Asha,asha@example.com,2024-01-01,5.00\r\n"
                b"2,Ravi,ravi@example.com,2024-01-02,6.50")
        path = self.write("crlf.csv", data)
        stats = rp.load_file(self.conn, path, today=TODAY)
        self.assertEqual((stats["file_rows"], stats["loaded_rows"], stats["rejected_rows"]), (2, 2, 0))

    def test_trailing_blank_line_is_a_reject_not_a_drop(self):
        path = self.write("blank.csv", self.HEADER + b"\n1,A,a@b.co,2024-01-01,1.00\n\n")
        stats = rp.load_file(self.conn, path, today=TODAY)
        self.assertEqual((stats["file_rows"], stats["loaded_rows"], stats["rejected_rows"]), (2, 1, 1))
        self.assertEqual(self.conn.execute("SELECT reason_code FROM rejects").fetchone()[0], "EMPTY_ROW")

    def test_multiple_failures_recorded_in_detail(self):
        path = self.write("multi.csv", self.HEADER + b"\nabc,,bad,2024-02-30,x\n")
        rp.load_file(self.conn, path, today=TODAY)
        code, detail = self.conn.execute("SELECT reason_code, reason_detail FROM rejects").fetchone()
        self.assertEqual(code, "INVALID_CUSTOMER_ID")
        for expected in ("MISSING_NAME", "INVALID_EMAIL", "INVALID_DATE", "INVALID_AMOUNT"):
            self.assertIn(expected, detail)

    def test_failed_reconciliation_rolls_back_and_keeps_previous_load(self):
        rp.load_file(self.conn, SAMPLE, today=TODAY)
        with mock.patch.object(rp, "count_file_rows", return_value=999):
            with self.assertRaises(rp.ReconciliationError):
                rp.load_file(self.conn, SAMPLE, today=TODAY)
        self.assertEqual((self.count("raw_rows"), self.count("loaded_customers"),
                          self.count("rejects"), self.count("load_audit")), (24, 7, 17, 1))


if __name__ == "__main__":
    unittest.main()
