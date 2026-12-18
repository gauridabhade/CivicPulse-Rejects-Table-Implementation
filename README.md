# Reject-table pipeline

Loads a CSV into SQLite. Rows that fail validation are **set aside in a `rejects` table with a reason code**. They are never dropped and never corrected or trimmed. Python 3.8+, standard library only.

## Quick start

```bash
python reject_pipeline.py load sample_customers.csv          # load + reconcile
python reject_pipeline.py summary                            # rejects by reason code
python reject_pipeline.py lookup sample_customers.csv 5      # what happened to line 5?
python reject_pipeline.py reconcile sample_customers.csv     # re-check counts vs the file
python reject_pipeline.py codes                              # all reason codes
python -m unittest -v                                        # run the tests
```

Use `--db path.db` (before the command) to choose the database; default is `warehouse.db`.

Or query directly:

```sql
SELECT line_no, reason_code, reason_detail, raw_line
FROM rejects WHERE source_file = 'sample_customers.csv' AND line_no = 5;
```

## Tables

| Table | Contents |
|---|---|
| `raw_rows` | Every data line exactly as read (`source_file`, `line_no`, `raw_line`) |
| `loaded_customers` | Rows that passed every rule; values identical to the source text |
| `rejects` | `source_file`, `line_no`, `reason_code` (first failed rule), `reason_detail` (all failed rules), `raw_line` |
| `load_audit` | One row per successful load with file / raw / loaded / rejected counts |

`rejects.source_file` and `reason_code` are `NOT NULL` with a non-empty `CHECK`, so a reject without them cannot be inserted.

## Reconciliation (done-when #3)

On every load, inside one transaction:

```
file row count  ==  raw_rows  ==  loaded_customers + rejects
```

The file row count comes from a separate counting method (text-mode line iteration) than the one used to load. Every raw line must appear in exactly one of `loaded_customers` / `rejects`. If anything disagrees, a `ReconciliationError` is raised, the transaction rolls back, and the previous state is kept (exit code 2).

## Rules and reason codes

Columns: `customer_id,name,email,signup_date,amount`. Run `python reject_pipeline.py codes` for the full list. Rules are strict: a padded value such as `" Sunil"` is rejected as `WHITESPACE_PADDING`, not trimmed.

## Decisions you may want to change

- **A "row" is a physical line** after the header. Blank lines count as rows and are rejected as `EMPTY_ROW`. A quoted field containing a newline would be split across lines and rejected, not silently merged.
- **Duplicates:** the first valid occurrence of a `customer_id` in a file is loaded; later ones are rejected as `DUPLICATE_CUSTOMER_ID`.
- **`reason_code` is the first failed rule**; all failures are listed in `reason_detail`. One reject row per bad line keeps the counts exact.
- **Re-loading a file** replaces that file's rows (matched by file name) in all three tables, atomically.
- **Header mismatch or empty file** aborts the whole load, because rows cannot be interpreted without the right columns.
- **Dates:** `FUTURE_DATE` is relative to today's date when the load runs.
- To adapt this to your own file, edit `EXPECTED_HEADER`, the `classify()` rules, and the `loaded_customers` schema.
