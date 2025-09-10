from airflow.decorators import dag
from airflow.operators.python import PythonOperator
import sys
sys.path.append('/opt/airflow/scripts')
from loading_historical_data import load_hist_data
from datetime import datetime

def load_type():
    print("This is a historical load for job details!")

@dag
def hist_linkedin_dag():
    load_task = PythonOperator(
        task_id='data_loading_task',
        python_callable=load_hist_data
    )

    type_task = PythonOperator(
        task_id='load_type_task',
        python_callable=load_type
    )

    type_task >> load_task

hist_linkedin_dag()