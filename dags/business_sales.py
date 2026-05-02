from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from datetime import datetime, timedelta
import pandas as pd

# 1. THE LOGIC (The "Brain")
def run_etl_task():
    hook = PostgresHook(postgres_conn_id='postgres_warehouse')
    engine = hook.get_sqlalchemy_engine()
    
    # Load raw data from the mounted volume
    df = pd.read_csv('/opt/airflow/data/raw_sales.csv')
    
    # --- TRANSFORM (Business Logic) ---
    df = df.drop_duplicates()
    df['price'] = pd.to_numeric(df['price'], errors='coerce').fillna(0)
    df['profit'] = df['price'] - df['cost']
    df['load_timestamp'] = datetime.now()
    
    # --- LOAD (Into Production) ---
    df.to_sql('fact_sales_automated', engine, if_exists='replace', index=False)
    print("ETL successfully committed to the Warehouse via PostgresHook!")

# 2. THE ORCHESTRATION (The "Manager")
with DAG(
    'daily_retail_etl',
    default_args={'retries': 2, 'retry_delay': timedelta(minutes=5)},
    start_date=datetime(2023, 1, 1),
    schedule_interval='@daily',
    catchup=False
) as dag:

    # This is the task that was missing!
    execute_etl = PythonOperator(
        task_id='clean_and_load_sales',
        python_callable=run_etl_task
    )

