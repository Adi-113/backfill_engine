import duckdb
import random
import argparse
def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--mode", choices=["missing", "partial"], default="missing")
    parser.add_argument("--partial-delete-pct", type=int, default=60, help="Percent rows to delete for partial mode")
    parser.add_argument("--seed", type=int, default=None)
    args = parser.parse_args()

    if args.seed is not None:
        random.seed(args.seed)

    con = duckdb.connect("rawdata.db")

    dates = con.execute("SELECT DISTINCT date FROM dest_pageviews ORDER BY date;").fetchall()
    if not dates:
        raise RuntimeError("dest_pageviews is empty. Run 00_init_load.py first.")

    chosen_date = random.choice(dates)[0]

    if args.mode == "missing":
        con.execute("DELETE FROM dest_pageviews WHERE date = ?;", [chosen_date])
        remaining = con.execute("SELECT COUNT(*) FROM dest_pageviews WHERE date = ?;", [chosen_date]).fetchone()[0]
        print(f"[SIMULATED] Missing day: {chosen_date} (rows remaining for that date = {remaining})")

    else:  # partial
        # Get rowids for the chosen day
        rowids = con.execute("SELECT rowid FROM dest_pageviews WHERE date = ?;", [chosen_date]).fetchall()
        rowids = [r[0] for r in rowids]
        if not rowids:
            print(f"Chosen date {chosen_date} already has 0 rows. Try again.")
            return

        delete_n = max(1, int(len(rowids) * (args.partial_delete_pct / 100)))
        to_delete = set(random.sample(rowids, delete_n))

        # Delete those rows by rowid
        con.execute("""
            DELETE FROM dest_pageviews
            WHERE date = ? AND rowid IN (SELECT * FROM unnest(?));
        """, [chosen_date, list(to_delete)])

        remaining = con.execute("SELECT COUNT(*) FROM dest_pageviews WHERE date = ?;", [chosen_date]).fetchone()[0]
        print(f"[SIMULATED] Partial day: {chosen_date} (deleted {delete_n}, remaining {remaining})")

    con.close()

if __name__ == "__main__":
    main()
