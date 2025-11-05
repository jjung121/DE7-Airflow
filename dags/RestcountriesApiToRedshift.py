from airflow import DAG
from airflow.decorators import task
from airflow.providers.postgres.hooks.postgres import PostgresHook

from datetime import datetime, timedelta
import requests
import backoff
import logging

def get_Redshift_connection(autocommit=True):
    hook = PostgresHook(postgres_conn_id='redshift_dev_db')
    conn = hook.get_conn()
    conn.autocommit = autocommit
    return conn.cursor()

# 호출될 때 마다 최대 5회
@backoff.on_exception(
    backoff.expo,
    (requests.exceptions.Timeout, requests.exceptions.ConnectionError),
    max_tries=5
)
def call_api(url):
    return requests.get(url, timeout=30)

# 실패 시, 추가로 최대 3회 재시도 -> 즉, 최대 4회 실행
@task(retries=3, retry_delay=timedelta(seconds=10))
def extract(url):
    logging.info(datetime.utcnow())
    logging.info('*****[ EXTRACT ] *****')
    response = call_api(url)
    return response

@task
def get_essential_info(res):
    logging.info('*****[ get_essential_info ] *****')
    records = []
    for row in res:
        records.append([row['name']['official'], row['area'], row['population']])
    return records.json()

@task
def load(schema, table, records):
    logging.info('*****[ LOAD ] *****')
    cur = get_Redshift_connection()
    t_name = f'{schema}.{table}'
    try:
        cur.excute('BEGIN;')
        # full refresh
        cur.excute(f'DELETE FROM {t_name};')
        cur.excute(f'''CREATE TABLE {t_name} (
                    name varchar(50),
                    area float,
                    polulation numeric
                    )''')
        # insert
        for r in records:
            sql = f'INSERT INTO t_name VALUES ("{r[0]}", {r[1]}, {r[2]});'
            logging.debug(sql)
            cur.execute(sql)
        cur.excute('COMMIT;')
    except Exception as e:
        logging.error(e)
        cur.execute('ROLLBACK;')
        raise
    logging.info('load done')


URL = 'https://restcountries.com/v3.1/all?fields=name,area,population'
with DAG(
    dag_id = 'RestcountriesApi',
    start_date = datetime(2025,11,5),
    catchup = False,
    tags=['API'],
    schedule= '30 6 * * 6' 
) as dag:
    
    res = extract(URL)
    proceseed_info = get_essential_info(res)
    load("jungeun121", "rest_countries_info", proceseed_info)