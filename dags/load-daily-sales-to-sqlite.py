import csv
import sqlite3
from pathlib import Path

import pendulum
from airflow.sdk import dag, task

REPORT_FILE = Path("/opt/airflow/output/daily_sales.csv")
DB_FILE = Path("/opt/airflow/output/sales.db")


@dag(
    dag_id="load_daily_sales_to_sqlite",
    start_date=pendulum.datetime(2026, 1, 1, tz="Asia/Jakarta"),
    schedule=None,
    catchup=False,
    tags=["workshop"],
)
def load_daily_sales_to_sqlite():

    @task
    def read_report():
        # Read daily sales report from CSV file
        if not REPORT_FILE.exists():
            raise FileNotFoundError(f"Report file {REPORT_FILE} not found.")

        with REPORT_FILE.open(newline="", encoding="utf-8") as file:
            rows = list(csv.DictReader(file))

        print(f"Read {len(rows)} rows from {REPORT_FILE}")
        return rows

    @task
    def load_database(rows):
        # Crating connection and load the data into database

        # Create connecti
        DB_FILE.parent.mkdir(parents=True, exist_ok=True)
        connection = sqlite3.connect(DB_FILE)

        try:
            with connection:
                connection.execute("""
                    CREATE TABLE IF NOT EXISTS daily_sales (
                        date TEXT PRIMARY KEY,
                        total_orders INTEGER,
                        revenue INTEGER NOT NULL
                    )
                    """)

                # Replace existing data to avoid duplicates
                connection.execute("DELETE FROM daily_sales")

                for row in rows:
                    connection.execute(
                        "INSERT INTO daily_sales (date, total_orders, revenue) VALUES (?, ?, ?)",
                        (row["date"], int(row["total_order"]), int(row["revenue"])),
                    )
        finally:
            connection.close()

        print(f"Loaded {len(rows)} rows into {DB_FILE}")
        return len(rows)

    @task
    def check_database(expected_rows):
        # Check the number of rows in the database
        connection = sqlite3.connect(DB_FILE)
        try:
            cursor = connection.cursor()
            cursor.execute("SELECT COUNT(*) FROM daily_sales")
            count = cursor.fetchone()[0]
        finally:
            connection.close()

        if count != expected_rows:
            raise ValueError(
                f"Expected {expected_rows} rows, but found {count} in the database."
            )

        print(f"Database check passed: {count} rows found.")

    rows = read_report()
    saved = load_database(rows)
    check_database(saved)


load_daily_sales_to_sqlite()
