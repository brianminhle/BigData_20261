"""Daily analysis of one complete local day (Asia/Ho_Chi_Minh).

1. pick_day        - the day before the scheduled run, or the `day` parameter.
2. spark_milestone - cell graph with PageRank, bucketed joins and the density forecast for
                     that day, written to s3://airtraffic-states/milestone/daily/<day>/<job>/.
3. verify          - check the interval, the graph and the forecast in the Spark report.
4. publish         - write the summary to s3://airtraffic-marts/daily/<day>.json and, for the
                     newest day, daily/latest.json.

Each run belongs to one day and writes to its own directory, so a day can be repeated:

    airflow dags trigger airtraffic_daily --conf '{"day": "2026-12-21"}'
    airflow backfill create --dag-id airtraffic_daily --from-date 2026-12-21 --to-date 2026-12-22
"""

import json
import math
from datetime import date, datetime, time, timedelta
from zoneinfo import ZoneInfo

from airflow.sdk import Param, dag, get_current_context, task
from marts_store import MARTS_BUCKET, read_json, s3 as marts_s3
from spark_jobs import SPARK_POOL, run_spark_job

LOCAL = ZoneInfo('Asia/Ho_Chi_Minh')
STATES_BUCKET = 'airtraffic-states'
JOB_DEADLINE_SECONDS = 1800


@dag(
    dag_id='airtraffic_daily',
    description='Phân tích theo ngày: đồ thị chuyển ô, PageRank, dự báo mật độ',
    schedule='20 1 * * *',
    start_date=datetime(2026, 12, 20, tzinfo=LOCAL),
    catchup=False,
    max_active_runs=1,
    params={'day': Param(None, type=['null', 'string'], format='date',
                         description='Ngày cần phân tích (YYYY-MM-DD, giờ Việt Nam). Để trống: hôm trước')},
    default_args={'retries': 1, 'retry_delay': timedelta(minutes=5)},
    dagrun_timeout=timedelta(hours=3),
    tags=['airtraffic', 'spark'],
    doc_md=__doc__,
)
def airtraffic_daily():

    @task
    def pick_day():
        context = get_current_context()
        run = context['dag_run']
        if context['params']['day']:
            day = date.fromisoformat(context['params']['day'])
        else:
            day = (run.logical_date or run.run_after).astimezone(LOCAL).date() - timedelta(days=1)
        start = datetime.combine(day, time(), LOCAL)
        end = start + timedelta(days=1)
        if end > datetime.now(LOCAL):
            raise ValueError(f'{day} is not over yet')
        return {'day': day.isoformat(), 'start': int(start.timestamp()), 'end': int(end.timestamp())}

    @task(execution_timeout=timedelta(seconds=JOB_DEADLINE_SECONDS + 120), pool=SPARK_POOL)
    def spark_milestone(plan):
        context = get_current_context()
        stamp = context['dag_run'].run_after.strftime('%Y%m%d%H%M%S')
        name = f'airtraffic-daily-{plan["day"]}-{stamp}-{context["ti"].try_number}'
        result = run_spark_job(
            'airtraffic-recent-analytics', name, context['run_id'],
            program_args=['--milestone', '--root', '$(SERVING_ROOT)',
                          '--output', f's3a://{STATES_BUCKET}/milestone/daily/{plan["day"]}/{name}',
                          '--start', str(plan['start']), '--end', str(plan['end']), '--insecure'],
            labels={'airtraffic.io/day': plan['day']}, deadline_seconds=JOB_DEADLINE_SECONDS)
        # Job được nhận lại sau khi Airflow khởi động lại có tên của lần thử trước.
        return {**result, 'output': f'milestone/daily/{plan["day"]}/{result["job"]}'}

    @task
    def verify(plan, spark):
        s3 = marts_s3()
        s3.head_object(Bucket=STATES_BUCKET, Key=spark['output'] + '/_SUCCESS')
        report = json.loads(s3.get_object(Bucket=STATES_BUCKET, Key=spark['output'] + '/report.json')['Body'].read())
        forecast = report['forecast']
        problems = []
        if (report['start'], report['end']) != (plan['start'], plan['end']):
            problems.append('report covers another interval')
        if report['graph'] != 'evaluated':
            problems.append(f'graph: {report["graph"]}')
        if forecast['status'] != 'evaluated':
            problems.append(f'forecast: {forecast["status"]}')
        elif not all(math.isfinite(forecast[key]) for key in ('rmse', 'baseline_rmse')):
            problems.append('forecast error is not finite')
        if problems:
            raise RuntimeError('; '.join(problems))
        # Mô hình kém baseline là kết quả phân tích, không phải lỗi pipeline.
        gain = 100 * (1 - forecast['rmse'] / forecast['baseline_rmse']) if forecast['baseline_rmse'] else None
        summary = {'day': plan['day'], 'positions': report['positions'], 'cells': report['cells'],
                   'edges': report['edges'], 'rmse': forecast['rmse'], 'baseline_rmse': forecast['baseline_rmse'],
                   'gain_pct': gain, 'test_rows': forecast['test_rows'],
                   'hash_shuffles': {name: join['hash_shuffles'] for name, join in report['joins'].items()},
                   'spark_seconds': spark['seconds'], 'output': f's3://{STATES_BUCKET}/{spark["output"]}'}
        print(json.dumps(summary, indent=2))
        return summary

    @task
    def publish(summary):
        s3 = marts_s3()
        body = json.dumps(summary, indent=2).encode()
        latest = read_json(s3, 'daily/latest.json')
        s3.put_object(Bucket=MARTS_BUCKET, Key=f'daily/{summary["day"]}.json', Body=body, ContentType='application/json')
        # Chạy lại một ngày cũ không được thay ngày mới nhất.
        newest = latest is None or summary['day'] >= latest['day']
        if newest:
            s3.put_object(Bucket=MARTS_BUCKET, Key='daily/latest.json', Body=body, ContentType='application/json')
        return {'day': summary['day'], 'latest': newest}

    plan = pick_day()
    publish(verify(plan, spark_milestone(plan)))


airtraffic_daily()
