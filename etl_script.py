from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook # Professional Hook
from datetime import datetime, timedelta
import pandas as pd

# The actual ETL logic wrapped for Airflow
def run_etl_task():
    # GURU MOVE: Use the Airflow Connection Vault instead of hardcoded passwords
    # We will name this connection 'postgres_warehouse' in the UI
    hook = PostgresHook(postgres_conn_id='postgres_warehouse')
    engine = hook.get_sqlalchemy_engine()
    
    # Load the raw data
    df = pd.read_csv('/opt/airflow/data/raw_sales.csv')
    
    # --- TRANSFORM ---
    df = df.drop_duplicates()
    df['price'] = pd.to_numeric(df['price'], errors='coerce').fillna(0)
    df['profit'] = df['price'] - df['cost']
    df['load_timestamp'] = datetime.now()
    
    # --- LOAD ---
    # Loading into our 'Professional' Warehouse
    df.to_sql('fact_sales_automated', engine, if_exists='replace', index=False)
    print("ETL successfully committed to the Warehouse via PostgresHook!")

# The DAG definition
with DAG(
    'daily_retail_etl',
    default_args={'retries': 2, 'retry_delay': timedelta(minutes=5)},
    start_date=datetime(2023, 1, 1),
    schedule_interval='@daily',
    catchup=False
) as dag:

    execute_etl = PythonOperator(
        task_id='clean_and_load_sales',
        python_callable=run_etl_task
    )

