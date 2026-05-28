from __future__ import annotations

import csv
from pathlib import Path

import pendulum
import requests
from airflow.sdk import dag, get_current_context, task


API_URL = "https://api.coingecko.com/api/v3/coins/markets"

PARAMS = {
    "vs_currency": "usd",
    "order": "market_cap_desc",
    "per_page": 10,
    "page": 1,
}

OUTPUT_DIR = Path("/opt/airflow/dags/output")


@dag(
    dag_id="daily_crypto_price_etl",
    schedule="0 0 * * *",
    start_date=pendulum.datetime(2026, 5, 28, tz="UTC"),
    catchup=False,
    tags=["crypto", "etl"],
)
def daily_crypto_price_etl():

    @task(retries=2)
    def fetch_and_save_prices() -> str:
        response = requests.get(API_URL, params=PARAMS, timeout=30)
        response.raise_for_status()

        coins = response.json()

        if not coins:
            raise ValueError("No cryptocurrency data was returned.")

        OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

        context = get_current_context()
        run_date = context["logical_date"].format("YYYY-MM-DD")
        file_path = OUTPUT_DIR / f"crypto_prices_{run_date}.csv"

        fields = [
            "id",
            "symbol",
            "name",
            "current_price",
            "market_cap",
            "market_cap_rank",
            "total_volume",
            "price_change_percentage_24h",
            "last_updated",
        ]

        with file_path.open("w", newline="", encoding="utf-8") as csv_file:
            writer = csv.DictWriter(csv_file, fieldnames=fields)
            writer.writeheader()

            for coin in coins:
                writer.writerow({field: coin.get(field) for field in fields})

        print(f"Saved {len(coins)} crypto records to {file_path}")
        return str(file_path)

    @task
    def print_summary(file_path: str) -> None:
        with open(file_path, "r", encoding="utf-8") as csv_file:
            rows = list(csv.DictReader(csv_file))

        highest_price_coin = max(
            rows,
            key=lambda row: float(row["current_price"] or 0),
        )

        average_price = sum(
            float(row["current_price"] or 0) for row in rows
        ) / len(rows)

        total_market_cap = sum(
            float(row["market_cap"] or 0) for row in rows
        )

        print("========== DAILY CRYPTO PRICE SUMMARY ==========")
        print(f"Number of coins fetched: {len(rows)}")
        print(
            f"Highest priced coin: {highest_price_coin['name']} "
            f"(${float(highest_price_coin['current_price']):,.2f})"
        )
        print(f"Average price: ${average_price:,.2f}")
        print(f"Total market cap: ${total_market_cap:,.2f}")
        print("================================================")

        for row in rows:
            price = float(row["current_price"] or 0)
            print(f"{row['market_cap_rank']}. {row['name']}: ${price:,.2f}")

    csv_path = fetch_and_save_prices()
    print_summary(csv_path)


daily_crypto_price_etl()