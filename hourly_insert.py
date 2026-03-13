from airflow import DAG
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import random
from faker import Faker
import logging

fake = Faker()

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

def insert_random_data():
    hook = PostgresHook(postgres_conn_id='postgres_source')
    conn = hook.get_conn()
    cursor = conn.cursor()

    # Insert 1-3 customers baru
    for _ in range(random.randint(1, 3)):
        name = fake.name()
        phone = fake.phone_number()[:20]
        email = fake.email()
        cursor.execute("""
            INSERT INTO customers (name, phone, email, created_at)
            VALUES (%s, %s, %s, %s)
        """, (name, phone, email, datetime.now()))

    # Insert 1-2 cars baru
    for _ in range(random.randint(1, 2)):
        model = fake.word().capitalize()
        brand = fake.company()[:50]
        license_plate = fake.license_plate()[:20]
        year = random.randint(2010, 2024)
        cursor.execute("""
            INSERT INTO cars (model, brand, license_plate, year, created_at)
            VALUES (%s, %s, %s, %s, %s)
        """, (model, brand, license_plate, year, datetime.now()))

    # Ambil daftar customer_id dan car_id yang ada untuk rentals
    cursor.execute("SELECT customer_id FROM customers")
    customer_ids = [row[0] for row in cursor.fetchall()]
    cursor.execute("SELECT car_id FROM cars")
    car_ids = [row[0] for row in cursor.fetchall()]

    if customer_ids and car_ids:
        # Insert 2-5 rentals
        for _ in range(random.randint(2, 5)):
            cust_id = random.choice(customer_ids)
            car_id = random.choice(car_ids)
            rental_date = fake.date_between(start_date='-30d', end_date='today')
            return_date = rental_date + timedelta(days=random.randint(1, 7))
            total_cost = random.randint(200, 1000) * 1.0
            cursor.execute("""
                INSERT INTO rentals (customer_id, car_id, rental_date, return_date, total_cost, created_at)
                VALUES (%s, %s, %s, %s, %s, %s)
            """, (cust_id, car_id, rental_date, return_date, total_cost, datetime.now()))

    conn.commit()
    cursor.close()
    conn.close()
    logging.info("Data inserted successfully")

with DAG(
    dag_id='hourly_insert_rental',
    default_args=default_args,
    schedule_interval='@hourly',
    catchup=False,
    tags=['rental']
) as dag:

    insert_task = PythonOperator(
        task_id='insert_random_data',
        python_callable=insert_random_data
    )