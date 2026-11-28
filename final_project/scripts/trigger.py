import argparse
import time

from verify import DAG, api, finished, manual_run, wait


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description='Пересчёт исторического периода через Airflow')
    parser.add_argument('--start', required=True, help='Включительно, UTC')
    parser.add_argument('--end', required=True, help='Исключая границу, UTC')
    args = parser.parse_args()
    run_id = 'recalculate__' + str(time.time_ns())
    api('PATCH', f'/dags/{DAG}', json={'is_paused': False})
    manual_run(run_id, vars(args))
    result = wait(lambda: finished(run_id), 'Истёк срок ожидания DAG')
    print(result['run']['dag_run_id'], result['run']['state'])
