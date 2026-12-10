"""Run the supplementary analyses on committed Silver and Gold Parquet."""

import json

from airtraffic.analytics.config import parse_args
from airtraffic.pipelines.milestone import run_milestone
from airtraffic.storage.spark_session import lake_session


def main():
    args = parse_args()
    spark = lake_session('airtraffic-milestone', args.insecure, args.shuffle_partitions)
    try:
        print(json.dumps(run_milestone(spark, args), indent=2), flush=True)
    finally:
        spark.stop()


if __name__ == '__main__':
    main()
