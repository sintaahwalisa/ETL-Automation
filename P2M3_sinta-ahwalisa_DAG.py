'''
=================================================
Milestone 3

Nama  : Sinta Ahwalisa Putri
Batch : CODA-013-RMT

Program ini dibuat untuk melakukan automatisasi extract, transform dan load ke database MongoDB menggunakan airflow. 
Dataset berasal dari Kaggle mengenai penjualan produk pertanian pada rentang tahun 2022-2023.
=================================================
'''

# Setup Libraries
import datetime as dt
from datetime import timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

'''
Airflow DAG Documentation
=========================

DAG Name:
---------
P2M3_sinta_ahwalisa_DAG

Description:
------------
This DAG orchestrates an ETL (Extract, Transform, Load) pipeline using
Apache Spark and Apache Airflow. Each stage of the ETL process is executed
via BashOperator using spark-submit commands.

Purpose:
--------
- Automate ETL processing for Milestone 3
- Ensure data is extracted, transformed, and loaded sequentially
- Run on a scheduled basis with controlled retries and execution limits

Schedule:
---------
The DAG runs every Saturday at:
- 09:00
- 09:10
- 09:20
- 09:30

Cron Expression:
----------------
0,10,20,30 9 * * 6

Task Flow:
----------
extract  ->  transform  ->  load

Task Details:
-------------
1. extract
   - Executes extract.py using spark-submit
   - Responsible for retrieving raw data from the source

2. transform
   - Executes transform.py using spark-submit
   - Handles data cleaning, transformation, and schema standardization

3. load
   - Executes load.py using spark-submit
   - Loads processed data into the target storage or data warehouse

Configuration Notes:
--------------------
- catchup is disabled to prevent backfilling
- max_active_runs is set to 1 to avoid overlapping executions
- retry_delay is set to 600 minutes to prevent aggressive retries

Author:
-------
Sinta Ahwalisa Putri

Start Date:
-----------
November 1, 2024
'''

default_args = {
    "owner": "airflow",
    "start_date": dt.datetime(2024, 11, 1),   
    "retries": 1,
    "retry_delay": dt.timedelta(minutes=600)  
}

with DAG(
    dag_id="P2M3_sinta_ahwalisa_DAG",
    default_args=default_args,
    schedule_interval="0,10,20,30 9 * * 6",  # every 10 min at 9–9:30 AM Saturday
    catchup=False,
    max_active_runs=1,
    description="ETL DAG Milestone 3"
) as dag:

    extract = BashOperator(
        task_id="extract",
        bash_command="spark-submit /opt/airflow/scripts/extract.py"
    )

    transform = BashOperator(
        task_id="transform",
        bash_command="spark-submit /opt/airflow/scripts/transform.py"
    )

    load = BashOperator(
        task_id="load",
        bash_command="spark-submit /opt/airflow/scripts/load.py"
    )

    extract >> transform >> load