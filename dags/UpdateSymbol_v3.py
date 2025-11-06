from psycopg2.extras import execute_values
from airflow import DAG
from airflow.decorators import task
from airflow.providers.postgres.hooks.postgres import PostgresHook
from datetime import datetime, timedelta
from pandas import Timestamp

import yfinance as yf
import pandas as pd
import logging


def get_Redshift_connection(autocommit=True):
    hook = PostgresHook(postgres_conn_id='redshift_dev_db')
    conn = hook.get_conn()
    conn.autocommit = autocommit
    return conn.cursor()


@task
def get_historical_prices(symbol):
    ticket = yf.Ticker(symbol)
    data = ticket.history()
    records = []

    for index, row in data.iterrows():
        date = index.strftime('%Y-%m-%d %H:%M:%S')
        records.append([date, row["Open"], row["High"], row["Low"], row["Close"], row["Volume"]])

    return records


@task
def load(schema, table, records):
    logging.info("load started")
    cur = get_Redshift_connection()
    try:
        # 원본 테이블이 없으면 생성 - 테이블이 처음 한번 만들어질 때 필요한 코드
        create_table_sql = f"""CREATE TABLE IF NOT EXISTS {schema}.{table} (
                                date date,
                                "open" float,
                                high float,
                                low float,
                                close float,
                                volume bigint,
                                created_date timestamp default GETDATE()
                            );"""
        logging.info(create_table_sql)
        cur.execute(create_table_sql) 
        # 임시 테이블로 원본 테이블을 복사
        cur.execute(f"CREATE TEMP TABLE t AS SELECT * FROM {schema}.{table};")
        cur.execute("COMMIT;")
    except Exception as e:
        cur.execute("ROLLBACK;")
        raise


    # 데이터 입력
    insert_sql = f"""
        INSERT INTO t (date, "open", high, low, close, volume)
        VALUES %s
    """
    logging.info(insert_sql)
    try:
        execute_values(cur, insert_sql, records)
        cur.execute("COMMIT;")
    except Exception as e:
        cur.execute("ROLLBACK;")
        raise

    # 원본 테이블 생성
    alter_sql = f"""DELETE FROM {schema}.{table};
                    INSERT INTO {schema}.{table}
                    SELECT date, "open", high, low, close, volume FROM (
                    SELECT *, ROW_NUMBER() OVER (PARTITION BY date ORDER BY created_date DESC) seq
                    FROM t
                    )
                    WHERE seq = 1;"""
    logging.info(alter_sql)
    try:
        cur.execute(alter_sql)
        cur.execute("COMMIT;")
    except Exception as e:
        cur.execute("ROLLBACK;")
        raise


with DAG(
    dag_id = 'UpdateSymbol_v3',
    start_date = datetime(2025,11,1),
    # catchup=False,
    tags=['API'],
    schedule = '0 10 * * *',
    default_args = {
        'retries': 1,
        'retry_delay': timedelta(minutes=3),
    }
) as dag:

    results = get_historical_prices("AAPL")
    load("jungeun121", "stock_info_v3", results)
