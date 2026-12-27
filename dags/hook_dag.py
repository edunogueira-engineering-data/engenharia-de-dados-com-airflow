
from shutil import copystat

from airflow import DAG
from airflow.providers.postgres.hooks.postgres import PostgresHook
import datetime as datetime_
from datetime import datetime
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
AIRFLOW_HOME = "/mnt/c/Users/Eduardo/DataEngineer/apache-airflow-faculdade/"


def read_data():
    pghook = PostgresHook(postgres_conn_id="postgres-local")
    pghook.copy_expert("COPY (SELECT * FROM public.characters) TO STDOUT WITH CSV HEADER",
                       AIRFLOW_HOME + 'dags/data/characters.csv')


def copy_data():
        lines=""
        with open(AIRFLOW_HOME + '/dags/data/characters.csv', 'r') as f:
            for line in f:
                lines += line.replace(',', '-')
        with open(AIRFLOW_HOME + '/dags/data/characters_copy.csv', 'w',) as f:
            f.write(lines)

    



with DAG(
    dag_id="hook_dag", schedule=None, 
    start_date=datetime_.datetime(2020, 1, 1), 
    catchup=False

)as dag:

    task1 = PythonOperator(task_id="task1", python_callable=read_data)  
    task2 = PythonOperator(task_id="task2", python_callable=copy_data) 
    task1 >> task2   