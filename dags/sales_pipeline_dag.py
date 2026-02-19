from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.bash import BashOperator
from airflow.operators.http_operator import SimpleHttpOperator
from airflow.operators.dummy import DummyOperator
from airflow.providers.sqlite.operators.sqlite import SqliteOperator
from airflow.utils.edgemodifier import Label
from airflow.utils.trigger_rule import TriggerRule
import os, shutil, logging, pandas as pd, sqlite3, requests


default_args = {
    'owner': 'Shrutika Vohra',
    'depends_on_past': False,
    'email_on_failure': True,
    'email': ['vohrashrutika2203@gmail.com'],
    'retries': 2,
    'retry_delay': timedelta(minutes=10),
    'sla': timedelta(minutes=45),
}

RAW_DIR = "/opt/airflow/data/raw"
LANDING_DIR = "/opt/airflow/data/landing"
DB_PATH = "/opt/airflow/data/sales.db"


def ingest_files(**context):
    """Simulate copying files from network share to Azure Blob (local folder)."""
    os.makedirs(LANDING_DIR, exist_ok=True)
    files = [f for f in os.listdir(RAW_DIR) if f.endswith('.csv')]
    if not files:
        logging.warning("⚠️ No files found in RAW directory.")
        return "no_files_found"

    for f in files:
        src = os.path.join(RAW_DIR, f)
        dst = os.path.join(LANDING_DIR, f)
        shutil.copy2(src, dst)
        logging.info(f"✅ Copied file {f} to landing.")
    return "files_ingested"


def etl_process():
    """Perform basic cleaning, transformation, and load to SQLite DB."""
    conn = sqlite3.connect(DB_PATH)
    os.makedirs(os.path.dirname(DB_PATH), exist_ok=True)

    all_files = [os.path.join(LANDING_DIR, f) for f in os.listdir(LANDING_DIR) if f.endswith('.csv')]
    if not all_files:
        logging.warning("⚠️ No input files found for ETL.")
        return

    df = pd.concat((pd.read_csv(f) for f in all_files), ignore_index=True)
    df = df.drop_duplicates(subset=['order_id'])
    df = df[df['amount'] >= 0]
    df['total_sales'] = df['quantity'] * df['unit_price']

    df.to_sql('FactSales', conn, if_exists='replace', index=False)
    conn.commit()
    conn.close()
    logging.info(f"✅ Loaded {len(df)} records into FactSales table.")


def validate_data(**context):
    """Check if FactSales table has data before summarization."""
    conn = sqlite3.connect(DB_PATH)
    result = pd.read_sql("SELECT COUNT(*) as cnt FROM FactSales", conn)
    conn.close()
    if result['cnt'][0] > 0:
        return "run_summary_sql"
    else:
        logging.warning("⚠️ No records found in FactSales; skipping summary.")
        return "skip_summary"


def trigger_powerbi_refresh():
    """Simulate API call to refresh Power BI dashboard."""
    api_url = "https://httpbin.org/post"
    try:
        resp = requests.post(api_url, json={"report": "Daily Sales Summary"})
        resp.raise_for_status()
        logging.info(f"✅ Power BI refresh triggered successfully.")
    except Exception as e:
        logging.error(f"❌ API call failed: {str(e)}")

with DAG(
    dag_id='sales_pipeline_dag',
    default_args=default_args,
    description='Migration of Windows Scheduler Jobs A, B, C to Airflow',
    schedule_interval='0 1 * * *',  
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=['sales', 'migration', 'ivedha'],
) as dag:

    start = DummyOperator(task_id="start")

    ingest_task = PythonOperator(
        task_id="ingest_files",
        python_callable=ingest_files,
        provide_context=True,
    )

    branch_task = BranchPythonOperator(
        task_id="check_ingest_result",
        python_callable=lambda **context: context['ti'].xcom_pull(task_ids='ingest_files'),
        provide_context=True,
    )

    no_files = DummyOperator(task_id="no_files_found")
    files_ingested = DummyOperator(task_id="files_ingested")

    etl_task = PythonOperator(
        task_id="etl_sales_processing",
        python_callable=etl_process,
    )

    validate_task = BranchPythonOperator(
        task_id="validate_data_before_summary",
        python_callable=validate_data,
        provide_context=True,
    )

    run_summary = SqliteOperator(
        task_id="run_summary_sql",
        sqlite_conn_id="sqlite_default",
        sql="/opt/airflow/sql/daily_sales_summary.sql",
    )

    skip_summary = DummyOperator(task_id="skip_summary")

    refresh_api = PythonOperator(
        task_id="trigger_powerbi_refresh",
        python_callable=trigger_powerbi_refresh,
        trigger_rule=TriggerRule.ALL_SUCCESS,
    )

    end = DummyOperator(task_id="end")

    start >> ingest_task >> branch_task
    branch_task >> [no_files, files_ingested]
    files_ingested >> etl_task >> validate_task
    validate_task >> [run_summary, skip_summary]
    run_summary >> refresh_api >> end
    skip_summary >> end