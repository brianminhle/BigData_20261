"""Exit 1 when the published marts are older than --max-age-seconds. Only reads latest/_RUN.json.

Run by the CronJob airtraffic-marts-freshness; its failed Job raises the alert MartsStale.
"""

import argparse
import json
import sys
from datetime import datetime, timezone

from latest_runs import s3_client


def marts_age(record, now):
    return int((now - datetime.fromisoformat(record['published_at'])).total_seconds())


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument('--max-age-seconds', type=int, required=True)
    limit = parser.parse_args().max_age_seconds
    s3 = s3_client()
    try:
        record = json.loads(s3.get_object(Bucket='airtraffic-marts', Key='latest/_RUN.json')['Body'].read())
    except s3.exceptions.NoSuchKey:
        print('No marts published yet', file=sys.stderr)
        return 1
    age = marts_age(record, datetime.now(timezone.utc))
    print(json.dumps({'stamp': record['stamp'], 'age_seconds': age, 'limit_seconds': limit}))
    return 1 if age > limit else 0


if __name__ == '__main__':
    sys.exit(main())
