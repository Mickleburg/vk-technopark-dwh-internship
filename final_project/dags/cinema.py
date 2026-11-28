import json
import logging
import subprocess
import sys
from datetime import timedelta

import pendulum
from airflow import DAG
from airflow.operators.python import PythonOperator, get_current_context


def calculate(stage):
    ctx = get_current_context()
    conf = ctx['dag_run'].conf or {}
    start = conf.get('start', ctx['data_interval_start'].isoformat())
    end = conf.get('end', ctx['data_interval_end'].isoformat())
    parameters = dict(dag_id=ctx['dag'].dag_id, run_id=ctx['run_id'],
                      task_id=ctx['task'].task_id, start=start, end=end)
    command = [sys.executable, '/opt/airflow/jobs/run.py', '--stage', stage,
               '--context', json.dumps(parameters)]
    with subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                          text=True, bufsize=1) as process:
        for line in process.stdout:
            logging.info('%s', line.rstrip())
        if process.wait() != 0:
            raise subprocess.CalledProcessError(process.returncode, command)


with DAG('cinema_dwh', start_date=pendulum.datetime(2026, 1, 1, tz='UTC'),
         end_date=pendulum.datetime(2026, 1, 3, tz='UTC'),
         schedule='0 0 * * *', catchup=True, max_active_runs=1, max_active_tasks=1,
         is_paused_upon_creation=True,
         default_args={'retries': 1, 'retry_delay': timedelta(seconds=10)},
         tags=['final', 'cinema']) as dag:
    tasks = [PythonOperator(task_id=stage, python_callable=calculate, op_kwargs={'stage': stage})
             for stage in ['freeze', 'prepare', 'history', 'marts', 'validate', 'publish']]
    for previous, following in zip(tasks, tasks[1:]):
        previous >> following
