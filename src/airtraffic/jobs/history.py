"""Rebuild closed density windows from verified snapshots."""

import argparse
from datetime import datetime, timezone
import logging
import time
from uuid import uuid4

from pyspark import StorageLevel
from pyspark.sql import functions as F

from airtraffic.analytics.density import historical_cells, regional_windows, window_start
from airtraffic.config import WINDOW_SECONDS
from airtraffic.processing.states import SNAPSHOT_SCHEMA, decode_snapshot
from airtraffic.storage.spark import lake_session, prune_old_runs, write_text


# Only what the counts need: a day of the whole world is about 4.8 million observations.
COUNTED_SCHEMA = ("observation_id string, icao24 string, latitude double, longitude double,"
                  " has_position boolean, inside_scope boolean, quality_flags array<string>")
# Extra hours of files to open, so the first requested window is complete.
ARCHIVE_SLACK_HOURS = 1


def read_snapshots(spark, source, since=None):
    """Decode archived snapshots, skipping files written before `since` (Unix seconds).

    A snapshot is written after its own time, so a skipped file is older than `since`.
    """
    decode = F.udf(decode_snapshot, SNAPSHOT_SCHEMA)
    reader = spark.read.format('binaryFile').option('pathGlobFilter', '*.json')
    if since is not None:
        oldest = datetime.fromtimestamp(max(0, since), timezone.utc)
        reader = reader.option('timeZone', 'UTC').option('modifiedAfter', oldest.strftime('%Y-%m-%dT%H:%M:%S'))
    return (reader.load(source)
            .select(decode('path', 'content').alias('snapshot')).select('snapshot.*'))


def closed_intervals(snapshots, hours):
    bounds = snapshots.groupBy('scope_id').agg(F.min('snapshot_time').alias('first'),
                                               F.max('snapshot_time').alias('last'))
    return (bounds.select('scope_id', window_start(F.col('first') + WINDOW_SECONDS - 1).alias('first_window'),
                          window_start(F.col('last')).alias('end'))
            .select('scope_id', F.greatest('first_window', F.col('end') - hours * 3600).alias('start'), 'end')
            .where(F.col('start') < F.col('end')))


def run_history(spark, source, output, hours):
    output = output.rstrip('/')
    path = spark._jvm.org.apache.hadoop.fs.Path(output)
    configuration = spark._jsc.hadoopConfiguration()
    if path.getFileSystem(configuration).exists(path):
        raise ValueError('Choose a new history run directory')
    archive = spark._jvm.org.apache.hadoop.fs.Path(source)
    if not archive.getFileSystem(configuration).exists(archive):
        return False
    since = time.time() - (hours + ARCHIVE_SLACK_HOURS) * 3600
    # explode_outer keeps a row for an empty snapshot, which still counts as coverage.
    rows = (read_snapshots(spark, source, since)
            .select('scope_id', 'snapshot_time', F.explode_outer('observations').alias('row'))
            .select('scope_id', 'snapshot_time', F.from_json('row', COUNTED_SCHEMA).alias('observation'))
            .select('scope_id', 'snapshot_time', 'observation.*').persist(StorageLevel.MEMORY_AND_DISK))
    observations = None
    try:
        coverage = closed_intervals(rows, hours)
        if coverage.isEmpty():
            return False
        observations = (rows.where(F.col('observation_id').isNotNull()).join(F.broadcast(coverage), 'scope_id')
                        .where((F.col('snapshot_time') >= F.col('start')) & (F.col('snapshot_time') < F.col('end')))
                        .drop('start', 'end').dropDuplicates(['observation_id'])
                        .persist(StorageLevel.MEMORY_AND_DISK))
        coverage.write.parquet(output + '/coverage')
        regional_windows(observations).write.parquet(output + '/windows')
        historical_cells(observations).write.parquet(output + '/cells')
        write_text(spark, output + '/_SUCCESS', 'complete\n')
        return True
    finally:
        if observations is not None:
            observations.unpersist()
        rows.unpersist()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--source', required=True, help='Archive directory containing OpenSky snapshot JSON')
    parser.add_argument('--output-prefix', required=True)
    parser.add_argument('--hours', type=int, choices=range(1, 169), default=24)
    parser.add_argument('--keep-runs', type=int, default=4, help='Completed history runs to keep')
    parser.add_argument('--shuffle-partitions', type=int, default=16)
    parser.add_argument('--insecure', action='store_true')
    args = parser.parse_args()
    if args.keep_runs < 1:
        parser.error('--keep-runs must be at least 1')
    output = args.output_prefix.rstrip('/') + '/history-' + uuid4().hex
    with lake_session('airtraffic-history', args.insecure, args.shuffle_partitions) as spark:
        if run_history(spark, args.source, output, args.hours):
            logging.warning('History published: %s', output)
            prune_old_runs(spark, args.output_prefix, "history", args.keep_runs)
        else:
            logging.warning('Waiting for archived snapshots to close the first window')


if __name__ == '__main__':
    main()
