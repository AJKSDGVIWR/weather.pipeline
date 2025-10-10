from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import pendulum

# Set IST timezone
IST = pendulum.timezone("Asia/Kolkata")

# Default DAG arguments
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'retries': 3,
    'retry_delay': timedelta(minutes=5),
}

# DAG definition
with DAG(
    dag_id='weather_dlt_postgres_dag',
    default_args=default_args,
    description='DLT pipeline DAG to load weather data into Postgres',
    start_date=datetime(2025, 10, 6, tzinfo=IST),
    schedule_interval='0 10 * * *',  # 10 AM IST daily
    catchup=False,
    max_active_runs=1,
    tags=['weather', 'dlt', 'postgres'],
) as dag:

    # -----------------------------
    # Task: Run weather pipeline
    # -----------------------------
    def run_pipeline_task(): 
        # Import here to avoid ItemTransform typing error during DAG parse
        from pipelines.weather_pipeline import run_weather_pipeline
        run_weather_pipeline()

    run_weather_task = PythonOperator(
        task_id='run_weather_pipeline',
        python_callable=run_pipeline_task,
    )

    # No dependencies for now (single task)
    run_weather_task