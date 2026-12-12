"""Read file-sink outputs and only batch runs with a root completion marker."""

import re

from pyspark.sql import functions as F
from airtraffic.analytics.aircraft_density import GOLD_SCHEMA
from airtraffic.pipelines.state_stream import OBSERVATION_SCHEMA

from airtraffic.serving.aggregate import build_view, bounded_rows
from airtraffic.serving.history import read_history


def latest_completed_run(spark, prefix):
    path = spark._jvm.org.apache.hadoop.fs.Path(prefix)
    filesystem = path.getFileSystem(spark._jsc.hadoopConfiguration())
    if not filesystem.exists(path):
        return None
    candidates = []
    for item in filesystem.listStatus(path):
        if not item.isDirectory():
            continue
        marker = spark._jvm.org.apache.hadoop.fs.Path(item.getPath(), '_SUCCESS')
        if filesystem.exists(marker):
            candidates.append((filesystem.getFileStatus(marker).getModificationTime(), item.getPath().toString()))
    return max(candidates)[1] if candidates else None


class UncommittedStreamError(OSError):
    """The stream has not committed its first file-sink batch."""


def committed_table(spark, path, schema):
    metadata = spark._jvm.org.apache.hadoop.fs.Path(path.rstrip('/') + '/_spark_metadata')
    filesystem = metadata.getFileSystem(spark._jsc.hadoopConfiguration())
    if not filesystem.exists(metadata) or not any(
            re.fullmatch(r'\d+(\.compact)?', item.getPath().getName())
            for item in filesystem.listStatus(metadata)):
        raise UncommittedStreamError('Streaming output has not committed a batch yet')
    return spark.read.schema(schema).parquet(path)


def streaming_view(spark, path, schema, has_history):
    try:
        return committed_table(spark, path, schema)
    except UncommittedStreamError:
        if not has_history:
            raise
        return spark.createDataFrame([], schema)


def recent_movement(spark, run, cutoff):
    # The event_date predicate lets Spark skip whole date partitions before reading files.
    first_day = F.to_date(F.timestamp_seconds(F.lit(cutoff)))
    return (spark.read.parquet(run + '/movement')
            .where((F.col('event_date') >= first_day) & (F.col('snapshot_time') >= cutoff))
            .drop('event_date'))


def serving_view(spark, root, analytics_prefix, hours, history_prefix=None):
    history_run = latest_completed_run(spark, history_prefix) if history_prefix else None
    history = read_history(spark, history_run) if history_run else None
    root = root.rstrip('/')
    silver = streaming_view(spark, root + '/silver', OBSERVATION_SCHEMA + ', event_timestamp timestamp', bool(history_run))
    gold = streaming_view(spark, root + '/gold', GOLD_SCHEMA, bool(history_run))
    view = build_view(silver, gold, hours, history=history)
    view['history_run'] = history_run
    run = latest_completed_run(spark, analytics_prefix)
    view['analytics_run'] = run
    view['movement'] = []
    if run:
        view['movement'] = bounded_rows(recent_movement(spark, run, (view['latest_snapshot'] or 0) - hours * 3600)
                                       .orderBy('scope_id', 'icao24', 'time_position'))
    return view
