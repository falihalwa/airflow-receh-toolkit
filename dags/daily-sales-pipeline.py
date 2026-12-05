import pendulum
import csv
from pathlib import Path
from airflow.sdk import dag, task

INPUT_FILE = Path("/opt/airflow/data/orders.csv")
OUTPUT_FILE = Path("/opt/airflow/output/daily_sales.csv")


@dag(
    dag_id="daily_sales_pipeline",
    start_date=pendulum.datetime(2026, 1, 1, tz="Asia/Jakarta"),
    schedule=None,
    catchup=False,
    tags=["workshop"],
)
def daily_sales_pipeline():

    @task
    def extract():
        # Extract data from CSV file
        with INPUT_FILE.open(newline="", encoding="utf-8") as csvfile:
            orders = list(csv.DictReader(csvfile))
        print(f"Read {len(orders)} orders from {INPUT_FILE}")
        return orders

    @task
    def transform(orders):
        # Transform data to calculate daily sales
        daily = {}
        for order in orders:
            if order["status"] != "paid":
                continue

            date = order["order_date"]
            amount = int(order["amount"])

            if date not in daily:
                daily[date] = {"date": date, "total_order": 0, "revenue": 0}

            daily[date]["total_order"] += 1
            daily[date]["revenue"] += amount

        return [daily[date] for date in sorted(daily)]

    @task
    def validate(sales):
        # Validate the transformed data
        if not sales:
            raise ValueError("No Paid Data Found")

        for row in sales:
            if row["total_order"] <= 0:
                raise ValueError(f"Invalid total_order for date {row['date']}")
            if row["revenue"] < 0:
                raise ValueError(f"Invalid revenue for date {row['date']}")

        print("Sales data validation passed.")

        return sales

    @task
    def publish(sales):
        # Publish the daily sales to a CSV file

        OUTPUT_FILE.parent.mkdir(parents=True, exist_ok=True)
        with OUTPUT_FILE.open("w", newline="", encoding="utf-8") as file:
            writer = csv.DictWriter(file, fieldnames=["date", "total_order", "revenue"])
            writer.writeheader()
            writer.writerows(sales)

        print(f"Saved report to {OUTPUT_FILE}.")

    orders = extract()
    sales = transform(orders)
    checked = validate(sales)
    publish(checked)


daily_sales_pipeline()
