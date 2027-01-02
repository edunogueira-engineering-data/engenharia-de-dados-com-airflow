from airflow.operators.python import PythonOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from datetime import datetime
from airflow import DAG
import time


def task1():
    print("Task 1 executed")


def task2():
    print("Task 2 executed")
    time.sleep(6)  # Simulating a long-running task 


def task3():
    print("Task 3 executed")
    time.sleep(6)  # Simulating a long-running task


def task4():
    print("Task 4 executed")
    time.sleep(6)  # Simulating a long-running task 


def task5():
    print("Task 5 executed")
    time.sleep(6)  # Simulating a long-running task



with DAG(
    dag_id="execution_dag", 
    schedule=None, 
    start_date=datetime(2020, 1, 1), 
    catchup=False,
    default_args={
        'retries': 2
    }
)as dag:
    t1 = PythonOperator(
        task_id="task1",
        python_callable=task1
    )
    t2 = PythonOperator(
        task_id="task2",
        python_callable=task2
    )
    t3 = PythonOperator(
        task_id="task3",
        python_callable=task3
    )
    t4 = PythonOperator(
        task_id="task4",
        python_callable=task4
    )
    t5 = PythonOperator(
        task_id="task5",
        python_callable=task5
    )
    
    t1 >> [t2,t3,t4] >> t5
    #t1 >> [t2, t3] >> t4 >> t5


