"""Small Hadoop filesystem operations for Spark job artifacts."""

import time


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
