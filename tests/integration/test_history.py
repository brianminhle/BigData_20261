"""History batch covers only closed windows and replaces stream rows it covers."""
from dataclasses import asdict
import hashlib
import os
from pathlib import Path
import tempfile

import pyarrow as pa
from pyspark.sql import SparkSession
from airtraffic.ingestion.opensky import BoundingBox
from airtraffic.jobs.history import decode_files, run_history
from airtraffic.serving.dashboard import merge_density, read_history
from airtraffic.storage.spark import prune_runs
from airtraffic.storage.minio import encode

INSIDE = ["abc123", "ABC123", "Vietnam", 100, 110, 105.1, 20.1,
          11000.0, False, 180.0, 90.0, 0.0, None, None, None, False, 0]
OUTSIDE = ["def456", "DEF456", "Laos", 100, 110, 97.0, 20.1,
           11000.0, False, 180.0, 90.0, 0.0, None, None, None, False, 0]


def write_snapshot(directory, snapshot_time, states=(INSIDE, OUTSIDE)):
    source = {"bounding_box": asdict(BoundingBox(8, 24, 98, 118)), "response": {"time": snapshot_time, "states": list(states)}}
    digest = hashlib.sha256(encode(source)).hexdigest()
    document = {"schema_version": 1, "source_sha256": digest, "collected_at": snapshot_time + 1.0, **source}
    (directory / f"{digest}.json").write_bytes(encode(document))


spark = SparkSession.builder.master('local[1]').appName('history-batch-test').getOrCreate()
spark.sparkContext.setLogLevel('ERROR')
try:
    with tempfile.TemporaryDirectory() as workspace:
        archive = Path(workspace) / 'snapshots'
        archive.mkdir()
        output = str(Path(workspace) / 'history-run')
        assert not run_history(spark, str(Path(workspace) / 'missing'), output, 24)
        # 250 sits in a window that started before the archive; 905 is in a window still open.
        for snapshot_time in (250, 310, 420, 610, 720, 905):
            write_snapshot(archive, snapshot_time)
        assert run_history(spark, str(archive), output, 24)
        assert Path(output, '_SUCCESS').read_text() == 'complete\n'
        try:
            run_history(spark, str(archive), output, 24)
            raise AssertionError('reusing a history run directory must fail')
        except ValueError:
            pass

        # Each snapshot leaves Python as its own batch; an empty one keeps a row for coverage.
        empty = Path(workspace) / 'snapshots-empty' / 'snapshots'
        empty.mkdir(parents=True)
        write_snapshot(empty, 1000, states=())
        files = [*archive.iterdir(), *empty.iterdir()]
        decoded = list(decode_files(iter([pa.RecordBatch.from_pydict(
            {'path': [path.as_posix() for path in files], 'content': [path.read_bytes() for path in files]})])))
        assert [batch.num_rows for batch in decoded] == [2] * 6 + [1], decoded
        assert decoded[-1].column('snapshot_time').to_pylist() == [1000]
        assert decoded[-1].column('observation_id').to_pylist() == [None]

        history = read_history(spark, output)
        coverage = [row.asDict() for row in history.coverage.collect()]
        assert [(row['start'], row['end']) for row in coverage] == [(300, 900)], coverage
        windows = {row.window_start: row for row in history.windows.collect()}
        assert sorted(windows) == [300, 600], windows
        assert windows[300].observations == 4 and windows[300].distinct_aircraft == 2, windows[300]
        assert windows[300].last_snapshot == 420, windows[300]
        cells = [(row.window_start, row.cell_lat_min, row.cell_lon_min, row.distinct_aircraft)
                 for row in history.cells.orderBy('window_start').collect()]
        assert cells == [(300, 20, 105, 1), (600, 20, 105, 1)], cells

        # Snapshots written long before the requested period are not opened.
        for path in archive.iterdir():
            os.utime(path, (1000, 1000))
        assert not run_history(spark, str(archive), str(Path(workspace) / 'too-old'), 24)

        scope = coverage[0]['scope_id']
        stream = spark.createDataFrame([(scope, 300, 99), (scope, 900, 7)],
                                       'scope_id string, window_start long, distinct_aircraft long')
        merged = merge_density(stream, history.windows.select('scope_id', 'window_start', 'distinct_aircraft'),
                               history.coverage)
        rows = sorted((row.window_start, row.distinct_aircraft, row.density_source) for row in merged.collect())
        assert rows == [(300, 2, 'batch'), (600, 2, 'batch'), (900, 7, 'stream')], rows

    with tempfile.TemporaryDirectory() as workspace:
        root = Path(workspace)
        for index in range(4):
            run = root / f'history-{index}'
            run.mkdir()
            (run / '_SUCCESS').write_text('complete\n')
            os.utime(run / '_SUCCESS', (1000 + index, 1000 + index))
        (root / 'history-writing').mkdir()
        (root / 'history-writing' / 'part.parquet').write_text('x')
        (root / 'history-abandoned').mkdir()
        (root / 'history-abandoned' / 'part.parquet').write_text('x')
        os.utime(root / 'history-abandoned' / 'part.parquet', (1000, 1000))
        (root / 'manual-run').mkdir()
        removed = prune_runs(spark, str(root), 'history-', keep=2)
        assert sorted(Path(path).name for path in removed) == ['history-0', 'history-1', 'history-abandoned'], removed
        assert sorted(path.name for path in root.iterdir()) == [
            'history-2', 'history-3', 'history-writing', 'manual-run']
    print('HISTORY_BATCH_PASS')
finally:
    spark.stop()
