
import random
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np
import pandas as pd


# ----------------------------------
# PROJECT CONFIGURATION
# ----------------------------------

TOTAL_TRANSACTIONS = 10000
FRAUD_RATE = 0.08

OUTPUT_DIR = Path(__file__).resolve().parent.parent / "data"
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

OUTPUT_FILE = OUTPUT_DIR / "transactions.csv"

random.seed(42)
np.random.seed(42)


# ----------------------------------
# SAMPLE DATA
# ----------------------------------

COUNTRIES = ["India", "USA", "UK", "Germany", "Canada"]

MERCHANT_CATEGORIES = [
    "Grocery",
    "Electronics",
    "Travel",
    "Shopping",
    "Restaurant",
    "Fuel"
]

PAYMENT_METHODS = ["UPI", "Credit Card", "Debit Card", "Net Banking"]


# ----------------------------------
# GENERATE ONE TRANSACTION
# ----------------------------------

def generate_transaction(transaction_number):

    customer_id = f"CUST{random.randint(1000, 1999)}"

    amount = round(random.uniform(100, 15000), 2)

    avg_amount = round(random.uniform(500, 8000), 2)

    transaction = {
        "transaction_id": str(uuid.uuid4()),
        "customer_id": customer_id,

        "amount": amount,
        "avg_amount_30d": avg_amount,

        "merchant_category": random.choice(MERCHANT_CATEGORIES),
        "payment_method": random.choice(PAYMENT_METHODS),

        "country": random.choice(COUNTRIES),

        "transaction_time": (
            datetime.now(timezone.utc)
            - timedelta(minutes=random.randint(0, 43200))
        ).isoformat(),

        "transactions_last_10min": random.randint(0, 3),

        "distance_from_home_km": round(
            random.uniform(0, 30), 2
        ),

        "is_new_device": random.choice([0, 0, 0, 1]),

        "account_age_days": random.randint(30, 2000),

        "is_fraud": 0,
        "fraud_type": "Normal"
    }

    return transaction


# ----------------------------------
# PLANT FRAUD PATTERNS
# ----------------------------------

def introduce_fraud(transaction):

    fraud_type = random.choice([
        "High Amount",
        "Rapid Transactions",
        "Unusual Location",
        "New Device"
    ])

    transaction["is_fraud"] = 1
    transaction["fraud_type"] = fraud_type

    if fraud_type == "High Amount":

        transaction["amount"] = round(
            random.uniform(30000, 100000), 2
        )

    elif fraud_type == "Rapid Transactions":

        transaction["transactions_last_10min"] = random.randint(8, 15)

    elif fraud_type == "Unusual Location":

        transaction["distance_from_home_km"] = round(
            random.uniform(500, 5000), 2
        )

        transaction["country"] = random.choice([
            "USA", "UK", "Germany", "Canada"
        ])

    elif fraud_type == "New Device":

        transaction["is_new_device"] = 1
        transaction["account_age_days"] = random.randint(1, 30)


# ----------------------------------
# GENERATE COMPLETE DATASET
# ----------------------------------

def generate_dataset():

    transactions = []

    fraud_count = int(TOTAL_TRANSACTIONS * FRAUD_RATE)

    fraud_indices = set(
        random.sample(
            range(TOTAL_TRANSACTIONS),
            fraud_count
        )
    )

    for i in range(TOTAL_TRANSACTIONS):

        transaction = generate_transaction(i)

        if i in fraud_indices:
            introduce_fraud(transaction)

        transactions.append(transaction)

    return pd.DataFrame(transactions)


# ----------------------------------
# MAIN FUNCTION
# ----------------------------------

if __name__ == "__main__":

    print("Generating payment transactions...")

    df = generate_dataset()

    df.to_csv(OUTPUT_FILE, index=False)

    print("\nDataset generated successfully!")

    print(f"Total transactions: {len(df)}")

    print(f"Fraud transactions: {df['is_fraud'].sum()}")

    print(
        f"Normal transactions: "
        f"{(df['is_fraud'] == 0).sum()}"
    )

    print(
        f"Fraud percentage: "
        f"{df['is_fraud'].mean() * 100:.2f}%"
    )

    print(f"\nSaved at: {OUTPUT_FILE}")

    print("\nSample transactions:")

    print(df.head())
