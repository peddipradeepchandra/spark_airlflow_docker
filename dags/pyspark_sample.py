from airflow.decorators import dag
from airflow.operators.python import PythonOperator
import sys
sys.path.append('/opt/airflow/scripts')
from test_script import hello_airflow
from datetime import datetime

@dag(
        schedule="0 5 * * *",  # Example: run daily at 5 AM UTC
        start_date=datetime(2025, 9, 1),
        catchup=False,
        tags=["spark"],
    )
def sample2_dag():
    task = PythonOperator(
        task_id='hello_airflow_task',
        python_callable=hello_airflow
    )

sample2_dag()