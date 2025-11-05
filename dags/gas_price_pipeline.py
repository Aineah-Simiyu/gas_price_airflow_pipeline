from datetime import timedelta
from pathlib import Path
import pandas as pd
import os
from dotenv import load_dotenv
import requests
from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from sqlalchemy import create_engine
import logging

dotenv_path = Path('.env')
load_dotenv(dotenv_path=dotenv_path)

STATE = "WA"
base_url = f'https://api.collectapi.com/gasPrice/stateUsaPrice?state={STATE}'


def get_gas_price(**kwargs):
	headers = {
		'content-type': "application/json",
		'authorization': "apikey " + str(os.getenv('GAS_API_KEY'))
	}
	response = requests.get(base_url, headers=headers)
	response.raise_for_status()
	data = response.json()
	
	if not data.get('success'):
		raise Exception(f"API Error: {data.get('message', 'Unknown error')}")
	
	kwargs['ti'].xcom_push(key='gas_price_data', value=data['result'])


def cleaning_data(**kwargs):
	ti = kwargs['ti']
	raw_data = ti.xcom_pull(task_ids='get_gas_price', key='gas_price_data')
	
	if not raw_data or 'cities' not in raw_data:
		raise ValueError("No cities data received from XCom")
	
	cities = raw_data['cities']
	df = pd.DataFrame(cities)
	df.drop('lowername', axis=1, inplace=True)
	df.rename(columns={'name': 'city'}, inplace=True)
	df['state'] = STATE
	
	for col in ['gasoline', 'midGrade', 'premium', 'diesel']:
		df[col] = pd.to_numeric(df[col], errors='coerce')
	
	# // Pushh Xcom
	return df

def store_in_postgres(**kwargs):
	ti = kwargs['ti']
	df = ti.xcom_pull(task_ids='cleaning_data')
	
	if df is None or df.empty:
		raise ValueError("No data to store in PostgreSQL")
	
	db_host = os.getenv('POSTGRES_HOST', 'localhost')
	db_port = os.getenv('POSTGRES_PORT', '5432')
	db_name = os.getenv('POSTGRES_DB')
	db_user = os.getenv('POSTGRES_USER')
	db_password = os.getenv('POSTGRES_PASSWORD')
	
	if not all([db_name, db_user, db_password]):
		raise ValueError("Missing PostgreSQL environment variables")
	
	database_url = f"postgres://{db_user}:{db_password}@{db_host}:{db_port}/{db_name}"
	engine = create_engine(database_url)
	
	try:
		df.to_sql(
			name='gas_prices',
			con=engine,
			if_exists='append',
			index=False,
			method='multi'
		)
		logging.info(f"Successfully inserted {len(df)} rows into gas_prices table.")
	except Exception as e:
		logging.error(f"Failed to insert data into PostgreSQL: {e}")
		raise
	finally:
		engine.dispose()

default_args = {
	'owner': 'airflow',
	'depends_on_past': False,
	'email_on_failure': False,
	'retries': 1,
	'retry_delay': timedelta(minutes=5),
}

dag = DAG(
	dag_id='gas_price_pipeline',
	default_args=default_args,
	description='Pipeline to collect, clean, and store gas prices hourly',
	schedule='@hourly',
	catchup=False,
)


task_get = PythonOperator(
	task_id='get_gas_price',
	python_callable=get_gas_price,
	dag=dag,
)

task_clean = PythonOperator(
	task_id='cleaning_data',
	python_callable=cleaning_data,
	dag=dag,
)

task_store = PythonOperator(
	task_id='store_in_postgres',
	python_callable=store_in_postgres,
	dag=dag,
)

task_get >> task_clean >> task_store