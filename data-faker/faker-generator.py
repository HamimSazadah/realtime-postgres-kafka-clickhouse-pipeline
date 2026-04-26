import psycopg2
import time
import random
import uuid
from faker import Faker
from datetime import datetime
import os

fake = Faker()

conn = psycopg2.connect(
    host=os.getenv("POSTGRES_HOST", "localhost"),
    database=os.getenv("POSTGRES_DB", "db"),
    user=os.getenv("POSTGRES_USER", "hamim"),
    password=os.getenv("POSTGRES_PASSWORD", "StrongPassword123"),
    port=os.getenv("POSTGRES_PORT", 5432)
)

conn.autocommit = True
cur = conn.cursor()

PRODUCT_IDS = [101, 102, 103, 104, 105]
STATUS = ["PAID", "CANCELLED", "PENDING"]

def insert_data():
    tid = str(uuid.uuid4())
    order_date = fake.date_time_this_year()
    product_id = random.choice(PRODUCT_IDS)
    quantity = random.randint(1, 10)
    status = random.choice(STATUS)

    cur.execute("""
        INSERT INTO transactions (transaction_id, order_date, product_id, quantity, status)
        VALUES (%s, %s, %s, %s, %s)
    """, (tid, order_date, product_id, quantity, status))

    print(f"[INSERT] {tid}")


def update_data():
    cur.execute("SELECT transaction_id FROM transactions ORDER BY random() LIMIT 1")
    row = cur.fetchone()

    if row:
        tid = row[0]
        new_qty = random.randint(1, 10)
        new_status = random.choice(STATUS)

        cur.execute("""
            UPDATE transactions
            SET quantity = %s,
                status = %s,
                updated_at = now()
            WHERE transaction_id = %s
        """, (new_qty, new_status, tid))

        print(f"[UPDATE] {tid}")


def delete_data():
    cur.execute("SELECT transaction_id FROM transactions ORDER BY random() LIMIT 1")
    row = cur.fetchone()

    if row:
        tid = row[0]

        cur.execute("""
            DELETE FROM transactions
            WHERE transaction_id = %s
        """, (tid,))

        print(f"[DELETE] {tid}")


def run():
    while True:
        action = random.choices(
            ["insert", "update", "delete"],
            weights=[0.6, 0.3, 0.1],  # dominan insert
        )[0]

        try:
            if action == "insert":
                insert_data()
            elif action == "update":
                update_data()
            else:
                delete_data()

        except Exception as e:
            print("Error:", e)

        time.sleep(1)


if __name__ == "__main__":
    run()