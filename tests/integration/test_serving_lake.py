from pathlib import Path
from tempfile import TemporaryDirectory
import os
import re
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from airtraffic.serving.lake_reader import latest_completed_run, committed_table, recent_movement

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
    print('SERVING_LAKE_MARKER_PASS')
finally:
    spark.stop()
