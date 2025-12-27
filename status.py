import duckdb
def main():
    con = duckdb.connect("rawdata.db")

    print("\n=== Checkpoint Summary ===")
    print(con.execute("""
        SELECT status, COUNT(*) AS days
        FROM checkpoints
        GROUP BY status
        ORDER BY status;
    """).df())

    print("\n=== Latest FAILED partitions (if any) ===")
    print(con.execute("""
        SELECT partition_date, attempts, error_message
        FROM checkpoints
        WHERE status='FAILED'
        ORDER BY partition_date DESC
        LIMIT 10;
    """).df())

    print("\n=== Sample partitions (latest 10) ===")
    print(con.execute("""
        SELECT partition_date, status, attempts, expected_rows, rows_loaded
        FROM checkpoints
        ORDER BY partition_date DESC
        LIMIT 10;
    """).df())

    con.close()

if __name__ == "__main__":
    main()