"""Read-only health view of the OpenSky pipeline.

Each task checks one part, so the grid shows which part is late:
- cronjobs:  every CronJob in namespace `airtraffic` succeeded recently and is enabled,
             except the two Spark ones: they are templates started by `airtraffic_batch`.
- freshness: the API's /freshnessz reports a recent snapshot.
- marts:     the dbt marts were published recently.
- daily:     the daily analysis covers one of the last two complete days.

Nothing here starts, stops or changes a pipeline component.
"""

import json
import os
from datetime import date, datetime, timedelta, timezone
from urllib.error import HTTPError
from urllib.request import urlopen
from zoneinfo import ZoneInfo

from airflow.sdk import dag, task
from marts_store import read_json, s3 as marts_s3

NAMESPACE = 'airtraffic'
API_URL = os.getenv('AIRTRAFFIC_API_URL', 'http://airtraffic-api.airtraffic.svc.cluster.local:18080')
# Lần thành công gần nhất không được cũ hơn khoảng ba chu kỳ lịch.
MAX_SUCCESS_AGE = {
    'collect-opensky-states': timedelta(minutes=10),
    'airtraffic-recent-analytics': timedelta(minutes=150),
    'airtraffic-history': timedelta(minutes=150),
    'airtraffic-freshness': timedelta(minutes=20),
}
# Airflow chạy hai job Spark từ khuôn CronJob, nên lịch của chúng được tắt có chủ đích.
STARTED_BY_AIRFLOW = {'airtraffic-recent-analytics', 'airtraffic-history'}
MAX_MARTS_AGE = timedelta(minutes=150)


@dag(
    dag_id='airtraffic_pipeline_health',
    description='Theo dõi CronJob, độ mới dữ liệu và marts (chỉ đọc)',
    schedule='*/5 * * * *',
    start_date=datetime(2026, 12, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=4),
    tags=['airtraffic', 'monitoring'],
    doc_md=__doc__,
)
def airtraffic_pipeline_health():

    @task(execution_timeout=timedelta(minutes=2))
    def cronjobs():
        from kubernetes import client, config

        config.load_incluster_config()
        now = datetime.now(timezone.utc)
        problems, report = [], {}
        found = {item.metadata.name: item for item in
                 client.BatchV1Api().list_namespaced_cron_job(NAMESPACE, _request_timeout=30).items}
        for name, limit in MAX_SUCCESS_AGE.items():
            job = found.get(name)
            if job is None:
                problems.append(f'{name}: missing')
                continue
            last = job.status.last_successful_time
            age = (now - last) if last else None
            report[name] = {'suspended': bool(job.spec.suspend), 'schedule': job.spec.schedule,
                            'last_success_age_s': int(age.total_seconds()) if age else None}
            if job.spec.suspend and name not in STARTED_BY_AIRFLOW:
                problems.append(f'{name}: suspended')
            elif age is None or age > limit:
                problems.append(f'{name}: last success {report[name]["last_success_age_s"]} s ago (limit {int(limit.total_seconds())} s)')
        print(json.dumps(report, indent=2))
        if problems:
            raise RuntimeError('; '.join(problems))
        return report

    @task(execution_timeout=timedelta(minutes=1))
    def freshness():
        try:
            with urlopen(API_URL + '/freshnessz', timeout=15) as response:
                body = response.read().decode()
        except HTTPError as error:
            raise RuntimeError(f'freshnessz {error.code}: {error.read().decode()[:500]}') from None
        print(body)
        return json.loads(body)

    @task(execution_timeout=timedelta(minutes=1))
    def marts():
        record = read_json(marts_s3(), 'latest/_RUN.json')
        if record is None:
            raise RuntimeError('No marts published yet (latest/_RUN.json missing)')
        age = datetime.now(timezone.utc) - datetime.fromisoformat(record['published_at'])
        print(json.dumps({'stamp': record['stamp'], 'age_s': int(age.total_seconds()), 'dbt': record['dbt']}))
        if age > MAX_MARTS_AGE:
            raise RuntimeError(f'Marts last published {int(age.total_seconds())} s ago')
        return record['stamp']

    @task(execution_timeout=timedelta(minutes=1))
    def daily():
        record = read_json(marts_s3(), 'daily/latest.json')
        if record is None:
            raise RuntimeError('No daily analysis published yet (daily/latest.json missing)')
        behind = (datetime.now(ZoneInfo('Asia/Ho_Chi_Minh')).date() - date.fromisoformat(record['day'])).days
        print(json.dumps(record, indent=2))
        # 1 = hôm qua; 2 = hôm kia, bình thường trước khi lượt 01:20 chạy xong.
        if behind > 2:
            raise RuntimeError(f'Newest daily analysis is for {record["day"]}, {behind} days ago')
        return record['day']

    cronjobs()
    freshness()
    marts()
    daily()


airtraffic_pipeline_health()
