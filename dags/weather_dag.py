from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from weather_pipeline import run_weather_pipeline


default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=10),
}

with DAG(
    default_args=default_args,
    description='Daily Weather Data Pipeline',
    dag_id='weather_data_pipeline',
    schedule_interval='0 6 * * *',
    catchup=False,
    tags=['weather'],
    start_date=datetime(2020, 1, 1),
) as dag:

    start = BashOperator(
        task_id='start',
        bash_command='echo "Starting the weather data pipeline..."'
    )

    run_pipeline = PythonOperator(
        task_id='run_weather_pipeline',
        python_callable=run_weather_pipeline
    )

start >> run_pipeline