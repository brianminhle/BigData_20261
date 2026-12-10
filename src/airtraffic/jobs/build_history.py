"""Build the Lambda batch view directly from archived OpenSky snapshots."""

import argparse
import logging
from uuid import uuid4

from airtraffic.pipelines.history_batch import run_history
from airtraffic.storage.spark_files import prune_runs
from airtraffic.storage.spark_session import lake_session


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--source', required=True, help='Archive directory containing OpenSky snapshot JSON')
    parser.add_argument('--output-prefix', required=True)
    parser.add_argument('--hours', type=int, choices=range(1, 169), default=24)
    parser.add_argument('--keep-runs', type=int, default=4, help='Completed history runs to keep')
    parser.add_argument('--insecure', action='store_true')
    args = parser.parse_args()
    if args.keep_runs < 1:
        parser.error('--keep-runs must be at least 1')
    output = args.output_prefix.rstrip('/') + '/history-' + uuid4().hex
    spark = lake_session('airtraffic-history', args.insecure)
    try:
        if run_history(spark, args.source, output, args.hours):
            logging.warning('History published: %s', output)
            try:
                removed = prune_runs(spark, args.output_prefix, 'history-', args.keep_runs)
                logging.warning('Pruned %d old history runs', len(removed))
            except Exception as error:
                logging.error('Pruning history runs failed (%s)', type(error).__name__)
        else:
            logging.warning('Waiting for archived snapshots to close the first window')
    finally:
        spark.stop()


if __name__ == '__main__':
    main()
