from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import subprocess
import logging

# Default arguments for DAG execution
default_args = {
    'owner': 'harmansinghjaggi',
    'depends_on_past': False,
    'start_date': datetime(2025, 8, 22),
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

def run_script(script_path):
    """Runs a Python script and logs its output in Airflow."""
    try:
        result = subprocess.run(["python", script_path], capture_output=True, text=True, check=True)
        logging.info(result.stdout)  # ✅ Capture & log output
        print(result.stdout)  # ✅ Ensure Airflow UI displays output
        return result.stdout  
    except subprocess.CalledProcessError as e:
        logging.error(e.stderr)
        print(e.stderr)
        raise

# Define the DAG
dag = DAG(
    dag_id="customer_churn_dag",
    default_args=default_args,
    description="Customer churn pipeline",
    schedule="@daily",
    catchup=False,
)

# Task 1: Ingest Data
ingest_task = PythonOperator(
    task_id='ingest_data',
    python_callable=run_script,
    op_args=['/Users/harmansinghjaggi/Documents/MTech/semester2/churn/scripts/ingest_data.py'],
    dag=dag,
)

# Task 2: Store Data as Parquet
store_parquet_task = PythonOperator(
    task_id='store_parquet',
    python_callable=run_script,
    op_args=['/Users/harmansinghjaggi/Documents/MTech/semester2/churn/scripts/store_parquet.py'],
    dag=dag,
)

# Task 3: Validate Parquet Data
validate_task = PythonOperator(
    task_id='validate_data',
    python_callable=run_script,
    op_args=['/Users/harmansinghjaggi/Documents/MTech/semester2/churn/scripts/data_validation.py'],
    dag=dag,
)

# Task 4: Prepare Data
prepare_data_task = PythonOperator(
    task_id='prepare_data',
    python_callable=run_script,
    op_args=['/Users/harmansinghjaggi/Documents/MTech/semester2/churn/scripts/data_preparation.py'],
    dag=dag,
)

# Task 5: Transform Data
transform_data_task = PythonOperator(
    task_id='transform_data',
    python_callable=run_script,
    op_args=['/Users/harmansinghjaggi/Documents/MTech/semester2/churn/scripts/data_transform.py'],
    dag=dag,
)

# Task 6: Feature store creation
feature_store_creation_task = PythonOperator(
    task_id='feature_store_creation',
    python_callable=run_script,
    op_args=['/Users/harmansinghjaggi/Documents/MTech/semester2/churn/scripts/feature_store.py'],
    dag=dag,
)

# Task 7: Feature store retrieval
feature_retreival_storage_task = PythonOperator(
    task_id='feature_retreival_storage',
    python_callable=run_script,
    op_args=['/Users/harmansinghjaggi/Documents/MTech/semester2/churn/scripts/feature_retreival_storage.py'],
    dag=dag,
)

# Task 8: Data Versioning
data_versioning_task = PythonOperator(
    task_id='data_versioning',
    python_callable=run_script,
    op_args=['/Users/harmansinghjaggi/Documents/MTech/semester2/churn/scripts/data_versioning.py'],
    dag=dag,
)

# Task 9: Data Modeling
data_modeling_task = PythonOperator(
    task_id='data_modeling',
    python_callable=run_script,
    op_args=['/Users/harmansinghjaggi/Documents/MTech/semester2/churn/scripts/data_modeling.py'],
    dag=dag,
)

# Define Task Order (Dependency Flow)
ingest_task >> store_parquet_task >> validate_task >> prepare_data_task >> transform_data_task >> feature_store_creation_task >> feature_retreival_storage_task >> data_versioning_task >> data_modeling_task
