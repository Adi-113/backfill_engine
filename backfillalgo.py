import duckdb
import argparse
from datetime import date, timedelta, datetime, timezone
import uuid

SOURCE_NAME = "wiki_csv"

def daterange(start: date, end: date):
    d = start
    while d <= end:
        yield d
        d += timedelta(days=1)

def ensure_checkpoint_row(con, d: date):
    con.execute("""
        INSERT INTO checkpoints (source, partition_date, status, attempts, expected_rows, rows_loaded, run_id)
        SELECT ?, ?, 'PENDING', 0, NULL, NULL, NULL
        WHERE NOT EXISTS (
            SELECT 1 FROM checkpoints WHERE source = ? AND partition_date = ?
        );
    """, [SOURCE_NAME, d, SOURCE_NAME, d])

def get_checkpoint(con, d: date):
    row = con.execute("""
        SELECT status, attempts
        FROM checkpoints
        WHERE source = ? AND partition_date = ?
        LIMIT 1;
    """, [SOURCE_NAME, d]).fetchone()
    return row if row else ("PENDING", 0)

def set_checkpoint_running(con, d: date, run_id: str, expected_rows: int):
    con.execute("""
        UPDATE checkpoints
        SET status='RUNNING',
            attempts=COALESCE(attempts, 0) + 1,
            expected_rows=?,
            run_id=?,
            started_at=NOW(),
            ended_at=NULL,
            error_message=NULL
        WHERE source=? AND partition_date=?;
    """, [expected_rows, run_id, SOURCE_NAME, d])

def set_checkpoint_success(con, d: date, rows_loaded: int):
    con.execute("""
        UPDATE checkpoints
        SET status='SUCCESS',
            rows_loaded=?,
            ended_at=NOW()
        WHERE source=? AND partition_date=?;
    """, [rows_loaded, SOURCE_NAME, d])

def set_checkpoint_failed(con, d: date, err: str):
    con.execute("""
        UPDATE checkpoints
        SET status='FAILED',
            ended_at=NOW(),
            error_message=?
        WHERE source=? AND partition_date=?;
    """, [err[:500], SOURCE_NAME, d])

def expected_rows_for_date(con, d: date) -> int:
    return con.execute("SELECT COUNT(*) FROM source_pageviews WHERE date = ?;", [d]).fetchone()[0]

def actual_rows_for_date(con, d: date) -> int:
    return con.execute("SELECT COUNT(*) FROM dest_pageviews WHERE date = ?;", [d]).fetchone()[0]

def backfill_one_date(con, d: date, run_id: str) -> int:
    """
    Idempotent load for a partition (date):
    delete existing rows for date, insert correct rows from source for date.
    Uses a transaction so partial writes don't happen.
    """
    con.execute("BEGIN;")
    try:
        con.execute("DELETE FROM dest_pageviews WHERE date = ?;", [d])

        loaded_at = datetime.now(timezone.utc).isoformat()

        con.execute("""
            INSERT INTO dest_pageviews
            SELECT date, article, views, rank, ?, ?
            FROM source_pageviews
            WHERE date = ?;
        """, [loaded_at, run_id, d])

        con.execute("COMMIT;")
    except Exception:
        con.execute("ROLLBACK;")
        raise

    return actual_rows_for_date(con, d)

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--start", required=True, help="YYYY-MM-DD")
    parser.add_argument("--end", required=True, help="YYYY-MM-DD")
    parser.add_argument("--max-retries", type=int, default=3)
    parser.add_argument("--force-rerun", action="store_true")
    args = parser.parse_args()

    start = date.fromisoformat(args.start)
    end = date.fromisoformat(args.end)
    run_id = str(uuid.uuid4())

    con = duckdb.connect("rawdata.db")

    # Basic safety: ensure tables exist (assumes 00_init_load.py ran)
    tables = {r[0] for r in con.execute("SHOW TABLES;").fetchall()}
    needed = {"source_pageviews", "dest_pageviews", "checkpoints"}
    if not needed.issubset(tables):
        raise RuntimeError("Missing tables. Run 00_init_load.py first.")

    for d in daterange(start, end):
        ensure_checkpoint_row(con, d)

        expected = expected_rows_for_date(con, d)
        actual = actual_rows_for_date(con, d)
        status, attempts = get_checkpoint(con, d)

        # If source has no data for this date, skip (nothing to backfill)
        if expected == 0:
            print(f"[SKIP] {d} (no source rows)")
            continue

        # Resume logic:
        # If already success and data matches expected -> skip
        if not args.force_rerun and status == "SUCCESS" and actual == expected:
            print(f"[SKIP] {d} already complete (actual={actual}, expected={expected})")
            continue

        # If failed too many times, skip
        if status == "FAILED" and attempts >= args.max_retries:
            print(f"[SKIP] {d} FAILED and max retries reached (attempts={attempts})")
            continue

        # If not forcing rerun and already complete, skip
        if not args.force_rerun and actual == expected and status != "FAILED":
            print(f"[SKIP] {d} complete (actual={actual}, expected={expected})")
            continue

        # Needs backfill
        try:
            print(f"[BACKFILL] {d} status={status} attempts={attempts} actual={actual} expected={expected}")
            set_checkpoint_running(con, d, run_id, expected)

            new_actual = backfill_one_date(con, d, run_id)
            if new_actual != expected:
                raise RuntimeError(f"Post-load count mismatch: got {new_actual}, expected {expected}")

            set_checkpoint_success(con, d, new_actual)
            print(f"[ OK ] {d} repaired (rows={new_actual})")

        except Exception as e:
            set_checkpoint_failed(con, d, str(e))
            print(f"[FAIL] {d} error={e}")

    con.close()

if __name__ == "__main__":
    main()
