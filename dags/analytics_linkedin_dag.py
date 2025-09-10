from airflow.decorators import dag
from airflow.operators.python import PythonOperator
import sys
sys.path.append('/opt/airflow/scripts')
from job_analytics import run_analytics
from datetime import datetime

def load_type():
    print("These are the few analtics on the historical data!")

@dag
def analytics_linkedin_dag():

    type_task = PythonOperator(
        task_id='load_type_task',
        python_callable=load_type
    )

    analytics_task = PythonOperator(
        task_id='analytics_task',
        python_callable=run_analytics
    )
    type_task >> analytics_task

analytics_linkedin_dag()