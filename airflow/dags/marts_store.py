"""Access to the marts bucket with the `airtraffic-dbt` MinIO account."""

import json
import os
import sys

MARTS_BUCKET = 'airtraffic-marts'

sys.path.insert(0, os.path.join(os.getenv('DBT_PROJECT_DIR', '/opt/airflow/dbt'), 'scripts'))


def s3():
    from latest_runs import s3_client
    return s3_client()


def read_json(client, key):
    try:
        return json.loads(client.get_object(Bucket=MARTS_BUCKET, Key=key)['Body'].read())
    except client.exceptions.NoSuchKey:
        return None
