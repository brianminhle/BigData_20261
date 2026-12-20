from pathlib import Path
from tempfile import TemporaryDirectory
import os
import re
import time
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from airtraffic.serving.dashboard import latest_completed_run, bounded_rows, committed_table, newest_rows, recent_movement
from airtraffic.storage.spark import latest_snapshot

spark=SparkSession.builder.master('local[1]').appName('serving-marker-test').config('spark.sql.session.timeZone','UTC').getOrCreate()
spark.sparkContext.setLogLevel('ERROR')
try:
    with TemporaryDirectory() as directory:
        for name in ('old','new','incomplete'):
            (Path(directory)/name).mkdir()
        for name,mtime in (('old',100),('new',200)):
            path=Path(directory)/name/'_SUCCESS'
            path.write_text('complete')
            os.utime(path,(mtime,mtime))
        assert latest_completed_run(spark,directory).endswith('/new')
        assert latest_completed_run(spark,directory+'/absent') is None
    with TemporaryDirectory() as directory:
        incoming = Path(directory)/'input'
        incoming.mkdir()
        (incoming/'one.json').write_text('{"value":1}\n')
        frame = spark.readStream.schema('value int').json(str(incoming)).where('value < 0')
        output = directory+'/empty-committed'
        frame.writeStream.format('parquet').option('path',output).option('checkpointLocation',directory+'/checkpoint').trigger(availableNow=True).start().awaitTermination()
        assert committed_table(spark,output,'value int').count() == 0
        spark.createDataFrame([(1,)],'value int').write.parquet(directory+'/uncommitted')
        try:
            committed_table(spark,directory+'/uncommitted','value int')
            raise AssertionError('Uncommitted directory was accepted')
        except OSError:
            pass
    with TemporaryDirectory() as directory:
        # Two days of movement: the reader must prune the older date partition.
        rows=[(1796860800+i*3600,'a',float(i)) for i in range(48)]
        frame=spark.createDataFrame(rows,'snapshot_time long, icao24 string, time_position double')
        frame.withColumn('event_date',F.to_date(F.timestamp_seconds('snapshot_time'))).write.partitionBy('event_date').parquet(directory+'/movement')
        cutoff=1796860800+30*3600
        recent=recent_movement(spark,directory,cutoff)
        plan=recent._jdf.queryExecution().executedPlan().toString()
        assert re.search(r'PartitionFilters: \[isnotnull\(event_date#\d+\), \(event_date#\d+ >= 2026-12-11\)\]', plan), plan
        assert recent.count()==18 and 'event_date' not in recent.columns
        # Too many rows: movement keeps the newest ones, density still refuses to publish a partial view.
        movement=recent.withColumn('scope_id',F.lit('s'))
        assert [row['time_position'] for row in newest_rows(movement,5)]==[43.0,44.0,45.0,46.0,47.0]
        assert len(newest_rows(movement,18))==18
        try:
            bounded_rows(movement,5)
            raise AssertionError('A truncated density view was accepted')
        except ValueError:
            pass
    with TemporaryDirectory() as directory:
        # Files written before the requested interval must be skipped without being opened.
        now=int(time.time())
        old=now-3*86400
        incoming,output=Path(directory)/'input',directory+'/silver'
        incoming.mkdir()
        def append(name,snapshot):
            (incoming/name).write_text('{"snapshot_time":%d}\n' % snapshot)
            (spark.readStream.schema('snapshot_time long').json(str(incoming)).writeStream.format('parquet')
             .option('path',output).option('checkpointLocation',directory+'/checkpoint')
             .trigger(availableNow=True).start().awaitTermination())
        read=lambda since: committed_table(spark,output,'snapshot_time long',since)
        append('old.json',old)
        log=Path(output)/'_spark_metadata'/'0'
        log.write_text(re.sub(r'"modificationTime":\d+','"modificationTime":%d' % (old*1000),log.read_text()))
        (log.parent/'.0.crc').unlink()
        assert read(now-3600).count()==0
        assert latest_snapshot(read)==old  # falls back to older files
        append('new.json',now)
        assert len(read(None).inputFiles())==2 and len(read(now-3600).inputFiles())==1
        assert [row[0] for row in read(now-3600).collect()]==[now]
        assert read(old).count()==2  # a file written at the boundary is kept
        assert latest_snapshot(read)==now
    print('SERVING_LAKE_MARKER_PASS')
finally:
    spark.stop()
