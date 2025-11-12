from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import os
import pandas as pd
import requests
from sqlalchemy import create_engine
from dotenv import load_dotenv
import json
import http.client


load_dotenv("/opt/airflow/.env")


API_URL = os.getenv("API_URL")
DB_USER = os.getenv("POSTGRES_USER")
DB_PASS = os.getenv("POSTGRES_PASSWORD")
DB_NAME = os.getenv("POSTGRES_DB")
DB_HOST = os.getenv("POSTGRES_HOST")
DB_PORT = os.getenv("POSTGRES_PORT")
API_KEY = os.getenv("API_KEY")


def fetch_data(**kwargs):
    conn = http.client.HTTPSConnection("api.collectapi.com")
    headers = {
        'content-type': "application/json",
        'authorization': f"apikey {API_KEY}"
        }
    conn.request("GET", "/gasPrice/stateUsaPrice?state=WA", headers=headers)
    res = conn.getresponse()

    if res.status != 200:
        raise Exception(f"API call failed with status {res.status} - {res.reason}")

    data = res.read().decode("utf-8")
    json_data = json.loads(data)
    df = pd.DataFrame(json_data['result']['cities'])

    print(f"Data fetched: {df.shape[0]} rows, {df.shape[1]} columns")
    kwargs['ti'].xcom_push(key='raw_data', value=df.to_json())


def clean_data(**kwargs):
    raw_json = kwargs['ti'].xcom_pull(key='raw_data', task_ids='fetch_data')
    df = pd.read_json(raw_json)

    df = df.drop(df.index[-1])
    df.rename(columns={df.columns[-1]: "cities"}, inplace=True)
    kwargs['ti'].xcom_push(key='cleaned_data', value=df.to_json())

def load_to_postgres(**kwargs):
    cleaned_json = kwargs['ti'].xcom_pull(key='cleaned_data', task_ids='clean_data')
    df = pd.read_json(cleaned_json)
    
    conn_str = f"postgresql://{DB_USER}:{DB_PASS}@{DB_HOST}:{DB_PORT}/{DB_NAME}"
    engine = create_engine(conn_str)
    df.to_sql("usa_state_prices_new", engine, if_exists="replace", index=False)


default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="usa_price_etl_dag",
    default_args=default_args,
    description="Fetch, clean, and load USA price data hourly",
    schedule="@hourly",
    start_date=datetime(2025, 10, 7),
    catchup=False,
) as dag:

    task_fetch = PythonOperator(
        task_id="fetch_data",
        python_callable=fetch_data
    )

    task_clean = PythonOperator(
        task_id="clean_data",
        python_callable=clean_data 
    )

    task_load = PythonOperator(
        task_id="load_to_postgres",
        python_callable=load_to_postgres
    )


    task_fetch >> task_clean >> task_load
