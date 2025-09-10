from airflow.decorators import dag
from airflow.operators.python import PythonOperator
import sys
sys.path.append('/opt/airflow/scripts')
from dummy_data_files import spark_generate_dummy_csvs
from datetime import datetime

def load_type():
    print("This is a daily incremental load for job details!")

@dag
def daily_linkedin_dag():

    type_task = PythonOperator(
        task_id='load_type_task',
        python_callable=load_type
    )

    dummy_task = PythonOperator(
        task_id='dummy_files_task',
        python_callable=spark_generate_dummy_csvs
    )
    type_task >> dummy_task

daily_linkedin_dag()