AIRFLOW_HOME = "/mnt/c/Users/Eduardo/DataEngineer/apache-airflow-faculdade/"
from airflow import DAG
from datetime import datetime
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.operators.python import PythonOperator
import pandas as pd



def read_players():
    pghook = PostgresHook(postgres_conn_id="postgres-local")
    pghook.copy_expert("COPY (SELECT * FROM public.players) TO STDOUT WITH CSV HEADER",
                       AIRFLOW_HOME + 'dags/data/players.csv')



def read_currency_modified():
    pghook = PostgresHook(postgres_conn_id="PG_SWORDBLAST")
    pghook.copy_expert("COPY (SELECT * FROM public.currency) TO STDOUT WITH CSV HEADER",
                       AIRFLOW_HOME + 'dags/data/currency_modified.csv')

def read_currency():
    pghook = PostgresHook(postgres_conn_id="PG_SWORDBLAST")
    pghook.copy_expert("COPY (SELECT * FROM public.currency) TO STDOUT WITH CSV HEADER",
                       AIRFLOW_HOME + 'dags/data/currency.csv')
    
#taskInstance = ti
def read_players_ids(ti):
    import pandas as pd
    df = pd.read_csv(AIRFLOW_HOME + 'dags/data/players.csv')
    list_ids = df['player_id'].tolist()
    ids = str(list_ids).replace('[', '(').replace(']', ')')
    ti.xcom_push(key='players_ids', value=ids)       

with DAG(
    dag_id="xcom_dag", 
    schedule=None, 
    start_date=datetime(2020, 1, 1), 
)as dag:

    task1 = PythonOperator(
        task_id="read_players", 
        python_callable=read_players
    )

    task2 = PythonOperator(
            task_id="read_currency", 
            python_callable=read_currency
    )

    task3= PythonOperator(
                task_id="read_playersid", 
                python_callable=read_players_ids
    )

    task5 = PythonOperator(
                    task_id="read_currency_modified", 
                    python_callable=read_currency_modified
                )

    task4 = SQLExecuteQueryOperator(
    task_id="update_currency",
    conn_id="PG_SWORDBLAST",
    sql="""
        UPDATE public.currency
        SET currency_amount = currency_amount + 500
        WHERE player_id IN {{ task_instance.xcom_pull(
            task_ids='read_playersid',
            key='players_ids'
        ) }}
    """
)

    task1 >> task2 >> task3 >> task4 >> task5

    

   

    