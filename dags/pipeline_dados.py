
from datetime import datetime
from pathlib import Path
from airflow.sdk import DAG
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.standard.operators.python import PythonOperator


AIRFLOW_HOME = "/mnt/c/Users/Eduardo/DataEngineer/apache-airflow-faculdade/"


def gera_arquivo():
    with open(AIRFLOW_HOME + 'dags/data/arquivo.txt', 'w', encoding='utf-8') as f:
        for i in range(100):
            f.write('arquivo texto linha {}\n'.format(i))


def processa_arquivo():
    arquivo = ""

    with open(AIRFLOW_HOME + 'dags/data/arquivo.txt', 'r', encoding='utf-8') as f:
        for line in f:
            arquivo += line.strip('\n') + ' - Processado\n'

    with open(AIRFLOW_HOME + 'dags/data/arquivo_processado.txt', 'w', encoding='utf-8') as f:
        f.write(arquivo)


with DAG(
    dag_id='pipeline_dados',
    schedule=None,
    start_date=datetime(2020, 1, 1),
    catchup=False
) as dag:

    gera_arquivo_task = PythonOperator(
        task_id='gera_arquivo',
        python_callable=gera_arquivo
    )

    processa_arquivo_task = PythonOperator(
        task_id='processa_arquivo',
        python_callable=processa_arquivo
    )

    gera_arquivo_task >> processa_arquivo_task
