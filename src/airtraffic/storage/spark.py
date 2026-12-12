"""Spark sessions and run files on Hadoop-compatible storage."""

import logging
import os
import time
from datetime import datetime, timezone

# Allowed difference between the data source clock and the storage clock.
CLOCK_SKEW_SECONDS = 300
RECENT_FILES_SECONDS = 3600


def lake_session(name, insecure=False, shuffle_partitions=4, *, use_minio=None):
    from pyspark.sql import SparkSession

    builder = (SparkSession.builder.appName(name).config('spark.sql.session.timeZone', 'UTC')
               .config('spark.sql.shuffle.partitions', str(shuffle_partitions)))
    if use_minio is None:
        use_minio = bool(os.getenv('AIRTRAFFIC_MINIO_ENDPOINT'))
    if use_minio:
        settings = {'endpoint': os.environ['AIRTRAFFIC_MINIO_ENDPOINT'],
                    'access.key': os.environ['AIRTRAFFIC_MINIO_ACCESS_KEY'],
                    'secret.key': os.environ['AIRTRAFFIC_MINIO_SECRET_KEY'],
                    'path.style.access': 'true', 'connection.ssl.enabled': str(not insecure).lower(),
                    'aws.credentials.provider': 'org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider'}
        for key, value in settings.items():
            builder = builder.config('spark.hadoop.fs.s3a.' + key, value)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel('WARN')
    return spark


def read_since(spark, path, schema, since=None):
    """Read Parquet, skipping files written before `since` (Unix seconds).

    A file cannot hold data newer than its own write time, so skipped files only hold rows
    older than `since`. Callers still filter rows. File-sink outputs take the write time from
    `_spark_metadata`, so no data file is opened to decide.
    """
    reader = spark.read.schema(schema)
    if since is not None:
        oldest = datetime.fromtimestamp(max(0, since - CLOCK_SKEW_SECONDS), timezone.utc)
        reader = reader.option('timeZone', 'UTC').option('modifiedAfter', oldest.strftime('%Y-%m-%dT%H:%M:%S'))
    return reader.parquet(path)


def latest_snapshot(read):
    """Return the newest `snapshot_time`; `read(since)` loads the table as `read_since` does."""
    recent = int(time.time()) - RECENT_FILES_SECONDS
    latest = read(recent).agg({'snapshot_time': 'max'}).first()[0]
    if latest is not None and latest >= recent:
        return latest
    # No fresh data: the newest snapshot may be in an older file.
    return read(None).agg({'snapshot_time': 'max'}).first()[0]


def write_text(spark, uri, content):
    path = spark._jvm.org.apache.hadoop.fs.Path(uri)
    filesystem = path.getFileSystem(spark._jsc.hadoopConfiguration())
    stream = filesystem.create(path, False)
    try:
        stream.write(bytearray(content.encode('utf-8')))
    finally:
        stream.close()


def _latest_file_time(filesystem, path):
    files = filesystem.listFiles(path, True)
    latest = 0
    while files.hasNext():
        latest = max(latest, files.next().getModificationTime())
    return latest


def prune_runs(spark, prefix, name_prefix, keep, incomplete_grace_seconds=3600):
    """Delete all but the newest `keep` completed runs named `name_prefix*` under `prefix`.

    Runs without `_SUCCESS` are removed only after `incomplete_grace_seconds` without writes,
    so a run still being written by another job is left alone.
    """
    if keep < 1:
        raise ValueError('keep must be at least 1')
    hadoop = spark._jvm.org.apache.hadoop.fs
    root = hadoop.Path(prefix.rstrip('/'))
    filesystem = root.getFileSystem(spark._jsc.hadoopConfiguration())
    if not filesystem.exists(root):
        return []
    completed, stale = [], []
    cutoff = int(time.time() * 1000) - incomplete_grace_seconds * 1000
    for item in filesystem.listStatus(root):
        path = item.getPath()
        if not item.isDirectory() or not path.getName().startswith(name_prefix):
            continue
        marker = hadoop.Path(path, '_SUCCESS')
        if filesystem.exists(marker):
            completed.append((filesystem.getFileStatus(marker).getModificationTime(), path))
        elif _latest_file_time(filesystem, path) < cutoff:
            stale.append(path)
    completed.sort(key=lambda entry: entry[0], reverse=True)
    removed = [path for _, path in completed[keep:]] + stale
    for path in removed:
        filesystem.delete(path, True)
    return [path.toString() for path in removed]


def prune_old_runs(spark, prefix, name, keep):
    # Kết quả đã ghi vẫn hợp lệ nếu dọn dữ liệu cũ thất bại.
    try:
        removed = prune_runs(spark, prefix, name + "-", keep)
        logging.warning("Pruned %d old %s runs", len(removed), name)
    except Exception as error:
        logging.error("Pruning %s runs failed (%s)", name, type(error).__name__)
