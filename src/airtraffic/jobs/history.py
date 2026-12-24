"""Rebuild closed density windows from verified snapshots."""

import argparse
from datetime import datetime, timezone
import logging
import time
from uuid import uuid4

import pyarrow as pa
from pyspark import StorageLevel
from pyspark.sql import functions as F

from airtraffic.analytics.density import historical_cells, regional_windows, window_start
from airtraffic.config import WINDOW_SECONDS
from airtraffic.processing.states import decode_snapshot
from airtraffic.storage.spark import lake_session, prune_old_runs, write_text


# Only what the counts need: a day of the whole world is about 4.8 million observations.
COUNTED_SCHEMA = ("scope_id string, snapshot_time long, observation_id string, icao24 string,"
                  " latitude double, longitude double, has_position boolean, inside_scope boolean,"
                  " quality_flags array<string>")
COUNTED_ARROW_SCHEMA = pa.schema([
    ('scope_id', pa.string()), ('snapshot_time', pa.int64()), ('observation_id', pa.string()),
    ('icao24', pa.string()), ('latitude', pa.float64()), ('longitude', pa.float64()),
    ('has_position', pa.bool_()), ('inside_scope', pa.bool_()), ('quality_flags', pa.list_(pa.string()))])
# Extra hours of files to open, so the first requested window is complete.
ARCHIVE_SLACK_HOURS = 1
# Files handed to Python at a time; the Spark default would send a whole partition.
FILES_PER_BATCH = 8


def decode_files(batches):
    """Yield one small Arrow batch per snapshot.

    Spark receives the snapshots one at a time, so its memory does not grow with the number of
    files in a partition. A plain UDF returned up to 100 whole snapshots in a single block.
    """
    for batch in batches:
        for path, content in zip(batch.column('path'), batch.column('content')):
            scope, snapshot_time, rows = decode_snapshot(path.as_py(), content.as_py())
            # An empty snapshot still counts as coverage, so it keeps one row without an observation.
            yield pa.RecordBatch.from_pylist(rows or [{'scope_id': scope, 'snapshot_time': snapshot_time}],
                                             schema=COUNTED_ARROW_SCHEMA)


def read_observations(spark, source, since=None):
    """Decode archived snapshots, skipping files written before `since` (Unix seconds).

    A snapshot is written after its own time, so a skipped file is older than `since`.
    """
    spark.conf.set('spark.sql.execution.arrow.maxRecordsPerBatch', FILES_PER_BATCH)
    reader = spark.read.format('binaryFile').option('pathGlobFilter', '*.json')
    if since is not None:
        oldest = datetime.fromtimestamp(max(0, since), timezone.utc)
        reader = reader.option('timeZone', 'UTC').option('modifiedAfter', oldest.strftime('%Y-%m-%dT%H:%M:%S'))
    return reader.load(source).select('path', 'content').mapInArrow(decode_files, COUNTED_SCHEMA)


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
    # Keep the day on disk: cached in memory it fills the driver heap as the archive grows.
    rows = read_observations(spark, source, since).persist(StorageLevel.DISK_ONLY)
    observations = None
    try:
        coverage = closed_intervals(rows, hours)
        if coverage.isEmpty():
            return False
        observations = (rows.where(F.col('observation_id').isNotNull()).join(F.broadcast(coverage), 'scope_id')
                        .where((F.col('snapshot_time') >= F.col('start')) & (F.col('snapshot_time') < F.col('end')))
                        .drop('start', 'end').dropDuplicates(['observation_id']).drop('observation_id')
                        .persist(StorageLevel.DISK_ONLY))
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
