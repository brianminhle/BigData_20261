"""Batch layer: run Spark, then build, test and publish the dbt marts.

1. spark_recent  - Spark analyses of the last 24 hours of Silver (driver and 2 executors).
2. spark_history - recount the same period from the raw snapshots (Lambda batch layer).
                   Runs after spark_recent so that only one Spark batch job uses the
                   cluster at a time, and also when spark_recent failed, because it does
                   not read its output.
3. resolve_runs  - pick the newest recent/history runs that have `_SUCCESS`.
4. dbt_build     - seeds, models and tests; marts are written under
                   s3://airtraffic-marts/runs/<stamp>/ and nothing else is touched.
5. publish       - only after every test passed: copy the run to latest/ and record
                   _RUN.json, then keep the newest runs in the marts bucket.

dbt runs only when both Spark jobs succeeded; otherwise latest/ keeps the previous marts.
Collector, streaming and publisher are managed by Kubernetes, not by this DAG.
"""

import json
import os
import subprocess
import tempfile
from datetime import datetime, timedelta, timezone

from airflow.sdk import dag, get_current_context, task
from airflow.sdk.exceptions import AirflowSkipException
from marts_store import MARTS_BUCKET, read_json, s3 as marts_s3
from spark_jobs import SPARK_POOL, run_spark_job

DBT_PROJECT_DIR = os.getenv('DBT_PROJECT_DIR', '/opt/airflow/dbt')
DBT_BIN = os.getenv('DBT_BIN', '/opt/dbt/bin/dbt')
MAX_RUN_AGE_SECONDS = 2 * 3600
KEEP_MART_RUNS = 24
# Dài hơn activeDeadlineSeconds (900 s) của Job, nên Kubernetes dừng Job kẹt trước.
SPARK_TIMEOUT = timedelta(minutes=17)

@dag(
    dag_id='airtraffic_batch',
    description='Tầng batch: Spark recent, Spark history, dbt build và test, công bố marts',
    schedule='*/15 * * * *',
    start_date=datetime(2026, 12, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    default_args={'retries': 1, 'retry_delay': timedelta(minutes=1)},
    dagrun_timeout=timedelta(minutes=60),
    tags=['airtraffic', 'spark', 'dbt'],
    doc_md=__doc__,
)
def airtraffic_batch():

    def start_spark(cronjob):
        context = get_current_context()
        # Tên theo lượt chạy và lần thử, nên mỗi lần thử lại là một Job riêng, tra được từ kubectl.
        stamp = context['dag_run'].run_after.strftime('%Y%m%d%H%M%S')
        return run_spark_job(cronjob, f'{cronjob}-{stamp}-{context["ti"].try_number}', context['run_id'])

    @task(execution_timeout=SPARK_TIMEOUT, pool=SPARK_POOL, priority_weight=10)
    def spark_recent():
        return start_spark('airtraffic-recent-analytics')

    @task(execution_timeout=SPARK_TIMEOUT, pool=SPARK_POOL, priority_weight=10, trigger_rule='all_done')
    def spark_history():
        return start_spark('airtraffic-history')

    @task
    def resolve_runs():
        from latest_runs import latest_runs

        s3 = marts_s3()
        runs, ages = latest_runs(s3, MAX_RUN_AGE_SECONDS)
        previous = read_json(s3, 'latest/_RUN.json')
        context = get_current_context()
        manual = context['dag_run'].run_type == 'manual'
        if previous and previous.get('runs') == runs and not manual:
            raise AirflowSkipException(f'Marts already built from {runs}')
        stamp = datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')
        print(f'runs={runs} age_seconds={ages} stamp={stamp}')
        return {'runs': runs, 'ages': ages, 'stamp': stamp}

    @task(execution_timeout=timedelta(minutes=8))
    def dbt_build(plan):
        root = f's3://{MARTS_BUCKET}/runs/{plan["stamp"]}'
        with tempfile.TemporaryDirectory(prefix='dbt-') as work:
            env = dict(os.environ, DBT_EXTERNAL_ROOT=root, DBT_DUCKDB_PATH=os.path.join(work, 'build.duckdb'))
            command = [DBT_BIN, 'build', '--project-dir', DBT_PROJECT_DIR, '--profiles-dir', DBT_PROJECT_DIR,
                       '--target-path', os.path.join(work, 'target'), '--log-path', os.path.join(work, 'logs'),
                       '--vars', json.dumps(plan['runs'])]
            completed = subprocess.run(command, env=env, cwd=work, text=True,
                                       stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
            print(completed.stdout)
            results_path = os.path.join(work, 'target', 'run_results.json')
            summary = {}
            if os.path.exists(results_path):
                with open(results_path, encoding='utf-8') as handle:
                    results = json.load(handle)
                for result in results['results']:
                    summary[result['status']] = summary.get(result['status'], 0) + 1
                # Bằng chứng cho từng lần build, kể cả khi test thất bại.
                marts_s3().upload_file(results_path, MARTS_BUCKET, f'runs/{plan["stamp"]}/run_results.json')
            if completed.returncode != 0:
                raise RuntimeError(f'dbt build failed ({summary}); latest/ keeps the previous marts')
        return {'root': root, 'summary': summary}

    @task
    def publish(plan, build):
        s3 = marts_s3()
        prefix = f'runs/{plan["stamp"]}/'
        objects = [entry['Key'] for page in s3.get_paginator('list_objects_v2').paginate(
            Bucket=MARTS_BUCKET, Prefix=prefix) for entry in page.get('Contents', [])]
        marts = [key for key in objects if key.endswith('.parquet')]
        if not marts:
            raise RuntimeError(f'No mart files under s3://{MARTS_BUCKET}/{prefix}')
        for key in marts:
            s3.copy_object(Bucket=MARTS_BUCKET, Key='latest/' + key[len(prefix):],
                           CopySource={'Bucket': MARTS_BUCKET, 'Key': key})
        record = {'runs': plan['runs'], 'source_age_seconds': plan['ages'], 'stamp': plan['stamp'],
                  'marts': sorted(key[len(prefix):] for key in marts), 'dbt': build['summary'],
                  'published_at': datetime.now(timezone.utc).isoformat()}
        s3.put_object(Bucket=MARTS_BUCKET, Key='latest/_RUN.json', Body=json.dumps(record, indent=2).encode(),
                      ContentType='application/json')
        # Chỉ dọn trong bucket marts của chính DAG này.
        stamps = sorted({key.split('/')[1] for page in s3.get_paginator('list_objects_v2').paginate(
            Bucket=MARTS_BUCKET, Prefix='runs/') for key in (e['Key'] for e in page.get('Contents', []))})
        for old in stamps[:-KEEP_MART_RUNS]:
            for page in s3.get_paginator('list_objects_v2').paginate(Bucket=MARTS_BUCKET, Prefix=f'runs/{old}/'):
                keys = [{'Key': entry['Key']} for entry in page.get('Contents', [])]
                if keys:
                    s3.delete_objects(Bucket=MARTS_BUCKET, Delete={'Objects': keys})
        print(json.dumps(record, indent=2))
        return record

    recent, history, plan = spark_recent(), spark_history(), resolve_runs()
    recent >> history
    [recent, history] >> plan
    publish(plan, dbt_build(plan))


airtraffic_batch()
