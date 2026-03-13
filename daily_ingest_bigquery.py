from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.google.cloud.hooks.bigquery import BigQueryHook
from datetime import datetime, timedelta
import pandas as pd
import os
import logging

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

PROJECT_ID = 'jcdeah-008'   # GANTI dengan project ID Anda
DATASET_NAME = 'rental_mobil_capstone3'   # 1 dataset untuk 1 database source
TEMP_DIR = '/opt/airflow/temp'

def extract_from_postgres(**context):
    """Extract semua tabel dari PostgreSQL untuk tanggal eksekusi (H-1) dan simpan sebagai CSV"""
    execution_date = context['ds']  # YYYY-MM-DD (tanggal eksekusi, misal 2024-01-02 untuk data H-1)
    next_date = context['next_ds']   # YYYY-MM-DD (esoknya)
    
    hook = PostgresHook(postgres_conn_id='postgres_source')
    tables = ['customers', 'cars', 'rentals']
    file_paths = {}
    
    for table in tables:
        query = f"""
            SELECT * FROM {table}
            WHERE created_at >= '{execution_date}'
              AND created_at < '{next_date}'
        """
        df = hook.get_pandas_df(query)
        if not df.empty:
            file_name = f"{table}_{execution_date}.csv"
            file_path = os.path.join(TEMP_DIR, file_name)
            df.to_csv(file_path, index=False)
            file_paths[table] = file_path
            logging.info(f"Extracted {len(df)} rows from {table} to {file_path}")
        else:
            logging.info(f"No data for {table} on {execution_date}")
            file_paths[table] = None
    
    # Simpan daftar file ke XCom untuk task berikutnya
    context['ti'].xcom_push(key='file_paths', value=file_paths)

def load_to_bigquery(**context):
    """Load semua CSV ke BigQuery secara incremental dengan partitioning"""
    file_paths = context['ti'].xcom_pull(key='file_paths', task_ids='extract_from_postgres')
    
    bq_hook = BigQueryHook(gcp_conn_id='google_cloud_default', use_legacy_sql=False)
    client = bq_hook.get_client()
    
    # Buat dataset jika belum ada
    dataset_ref = client.dataset(DATASET_NAME)
    try:
        client.get_dataset(dataset_ref)
    except Exception:
        dataset = client.create_dataset(dataset_ref)
        logging.info(f"Dataset {DATASET_NAME} created")
    
    for table, file_path in file_paths.items():
        if file_path is None:
            continue
        
        table_ref = dataset_ref.table(table)
        job_config = {
            'source_format': 'CSV',
            'skip_leading_rows': 1,
            'autodetect': True,
            'write_disposition': 'WRITE_APPEND',
            'time_partitioning': {
                'type': 'DAY',
                'field': 'created_at'   # partitioning berdasarkan kolom created_at
            }
        }
        
        # Load job
        with open(file_path, 'rb') as f:
            job = client.load_table_from_file(
                f, table_ref, job_config=job_config
            )
        job.result()  # Tunggu hingga selesai
        logging.info(f"Loaded {file_path} to BigQuery table {table}")
        
        # Hapus file sementara
        os.remove(file_path)

with DAG(
    dag_id='daily_ingest_rental_to_bigquery',
    default_args=default_args,
    schedule_interval='0 2 * * *',  # Setiap hari jam 2 pagi
    catchup=False,
    tags=['rental', 'bigquery']
) as dag:

    extract_task = PythonOperator(
        task_id='extract_from_postgres',
        python_callable=extract_from_postgres,
        provide_context=True
    )

    load_task = PythonOperator(
        task_id='load_to_bigquery',
        python_callable=load_to_bigquery,
        provide_context=True
    )

    extract_task >> load_task