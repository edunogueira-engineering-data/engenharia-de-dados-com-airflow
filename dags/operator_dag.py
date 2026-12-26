from datetime import datetime

from airflow import DAG

from airflow.operators.bash import BashOperator

from airflow.operators.python import PythonOperator


def task2():
    print("Ola Mundo")


with DAG(
    dag_id="operator_dag", schedule=None, start_date=datetime(2020, 1, 1), catchup=False
) as dag:

    task1 = BashOperator(task_id="task1", bash_command="echo Hello, World!")

    task2 = PythonOperator(task_id="task2", python_callable=task2)

    task1 >> task2




