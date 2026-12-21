"""Build the dbt marts from the newest completed Spark runs (write, audit, publish).

1. resolve_runs  - pick the newest recent/history runs that have `_SUCCESS`; skip when
                   the marts were already built from exactly these runs.
2. dbt_build     - seeds, models and tests; marts are written under
                   s3://airtraffic-marts/runs/<stamp>/ and nothing else is touched.
3. publish       - only after every test passed: copy the run to latest/ and record
                   _RUN.json, then keep the newest runs in the marts bucket.

The Spark CronJobs keep their own schedules; this DAG only reads their output
with the read-only `airtraffic-dbt` MinIO account.
"""

import json
import os
import subprocess
import sys
import tempfile
from datetime import datetime, timedelta, timezone

from airflow.sdk import dag, get_current_context, task
from airflow.sdk.exceptions import AirflowSkipException

DBT_PROJECT_DIR = os.getenv('DBT_PROJECT_DIR', '/opt/airflow/dbt')
DBT_BIN = os.getenv('DBT_BIN', '/opt/dbt/bin/dbt')
MARTS_BUCKET = 'airtraffic-marts'
MAX_RUN_AGE_SECONDS = 2 * 3600
KEEP_MART_RUNS = 24

sys.path.insert(0, os.path.join(DBT_PROJECT_DIR, 'scripts'))


def _s3():
    from latest_runs import s3_client
    return s3_client()


def _read_json(s3, key):
    try:
        return json.loads(s3.get_object(Bucket=MARTS_BUCKET, Key=key)['Body'].read())
    except s3.exceptions.NoSuchKey:
        return None


@dag(
    dag_id='airtraffic_dbt_marts',
    description='dbt marts từ run Spark mới nhất trên MinIO (chỉ đọc dữ liệu gốc)',
    schedule='10,25,40,55 * * * *',
    start_date=datetime(2026, 12, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    default_args={'retries': 1, 'retry_delay': timedelta(minutes=2)},
    dagrun_timeout=timedelta(minutes=12),
    tags=['airtraffic', 'dbt'],
    doc_md=__doc__,
)
def airtraffic_dbt_marts():

    @task
    def resolve_runs():
        from latest_runs import latest_runs

        s3 = _s3()
        runs, ages = latest_runs(s3, MAX_RUN_AGE_SECONDS)
        previous = _read_json(s3, 'latest/_RUN.json')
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
                _s3().upload_file(results_path, MARTS_BUCKET, f'runs/{plan["stamp"]}/run_results.json')
            if completed.returncode != 0:
                raise RuntimeError(f'dbt build failed ({summary}); latest/ keeps the previous marts')
        return {'root': root, 'summary': summary}

    @task
    def publish(plan, build):
        s3 = _s3()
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

    plan = resolve_runs()
    publish(plan, dbt_build(plan))


airtraffic_dbt_marts()
