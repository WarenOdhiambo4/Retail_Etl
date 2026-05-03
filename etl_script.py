import pandas as pd
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook

class RetailSalesETL:
    """
    Professional ETL Backbone for Retail Revenue Assurance.
    Handles deduplication, profit calculation, and secure warehouse loading.
    """
    def __init__(self, conn_id: str):
        self.conn_id = conn_id

    def extract(self, file_path: str) -> pd.DataFrame:
        return pd.read_csv(file_path)

    def transform(self, df: pd.DataFrame) -> pd.DataFrame:
        df = df.drop_duplicates()
        df['price'] = pd.to_numeric(df['price'], errors='coerce').fillna(0)
        df['profit'] = df['price'] - df['cost']
        df['processed_at'] = datetime.now()
        return df

    def load(self, df: pd.DataFrame, table_name: str):
        hook = PostgresHook(postgres_conn_id=self.conn_id)
        engine = hook.get_sqlalchemy_engine()
        df.to_sql(table_name, engine, if_exists='replace', index=False)

def execute_pipeline():
    etl = RetailSalesETL(conn_id='postgres_warehouse')
    raw_data = etl.extract('/opt/airflow/data/raw_sales.csv')
    clean_data = etl.transform(raw_data)
    etl.load(clean_data, 'fact_sales_automated')

with DAG(
    dag_id='enterprise_retail_revenue_pipeline',
    default_args={'retries': 3, 'retry_delay': timedelta(minutes=5)},
    start_date=datetime(2024, 1, 1),
    schedule_interval='@daily',
    catchup=False,
    tags=['finance', 'revenue_assurance']
) as dag:

    run_pipeline = PythonOperator(
        task_id='execute_retail_etl',
        python_callable=execute_pipeline
    )

