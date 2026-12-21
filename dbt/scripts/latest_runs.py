"""Find the newest completed Spark runs on MinIO and print them as dbt --vars JSON.

A run is complete when its `_SUCCESS` marker exists; Spark writes it last
(see src/airtraffic/jobs/batch.py and history.py). Only lists and reads objects.

    python scripts/latest_runs.py > runs.json
    dbt build --vars "$(cat runs.json)"
"""

import argparse
import json
import os
import sys
import time

BUCKET = 'airtraffic-states'
RUN_PREFIXES = {'recent_run': 'analytics/recent-', 'history_run': 'history/history-'}


def s3_client(endpoint=None):
    import boto3
    from botocore.config import Config

    endpoint = endpoint or os.getenv('DBT_S3_ENDPOINT', '127.0.0.1:19000')
    return boto3.client(
        's3', endpoint_url='http://' + endpoint, region_name='us-east-1',
        aws_access_key_id=os.environ['DBT_S3_ACCESS_KEY_ID'],
        aws_secret_access_key=os.environ['DBT_S3_SECRET_ACCESS_KEY'],
        config=Config(s3={'addressing_style': 'path'}, retries={'max_attempts': 3}))


def newest_completed(s3, prefix):
    """Return (completed_at_epoch, 's3://bucket/<run>') of the newest run with _SUCCESS, or None."""
    best = None
    paginator = s3.get_paginator('list_objects_v2')
    for page in paginator.paginate(Bucket=BUCKET, Prefix=prefix, Delimiter='/'):
        for entry in page.get('CommonPrefixes', []):
            run = entry['Prefix']
            try:
                marker = s3.head_object(Bucket=BUCKET, Key=run + '_SUCCESS')
            except s3.exceptions.ClientError:
                continue  # Run still being written or abandoned.
            completed = marker['LastModified'].timestamp()
            if best is None or completed > best[0]:
                best = (completed, f's3://{BUCKET}/{run.rstrip("/")}')
    return best


def latest_runs(s3, max_age_seconds=None, now=None):
    now = time.time() if now is None else now
    runs, ages = {}, {}
    for name, prefix in RUN_PREFIXES.items():
        found = newest_completed(s3, prefix)
        if found is None:
            raise LookupError(f'No completed run under s3://{BUCKET}/{prefix}*')
        completed, path = found
        ages[name] = int(now - completed)
        if max_age_seconds is not None and ages[name] > max_age_seconds:
            raise LookupError(f'{name} {path} is {ages[name]} s old (limit {max_age_seconds} s)')
        runs[name] = path
    return runs, ages


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument('--max-age-seconds', type=int, help='Fail when the newest run is older than this')
    args = parser.parse_args()
    try:
        runs, ages = latest_runs(s3_client(), args.max_age_seconds)
    except LookupError as error:
        print(error, file=sys.stderr)
        return 1
    print(json.dumps(runs))
    print('age_seconds ' + json.dumps(ages), file=sys.stderr)
    return 0


if __name__ == '__main__':
    sys.exit(main())
