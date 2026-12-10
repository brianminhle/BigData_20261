"""Supplementary analyses run end to end with GraphFrames, bucketing and Spark ML."""

from argparse import Namespace
import json
from pathlib import Path
from tempfile import TemporaryDirectory

from pyspark.sql import SparkSession
from airtraffic.pipelines.milestone import run_milestone

spark = (SparkSession.builder.master('local[2]').appName('milestone-test')
         .config('spark.sql.shuffle.partitions', '2').getOrCreate())
spark.sparkContext.setLogLevel('ERROR')
try:
    with TemporaryDirectory() as directory:
        schema = ('scope_id string, icao24 string, observation_id string, snapshot_time long, time_position double, '
                  'latitude double, longitude double, baro_altitude double, has_position boolean, '
                  'quality_flags array<string>')
        rows = []
        # Two aircraft fly north across four 1-degree cells at about 185 m/s.
        for aircraft, longitude in (('abc123', 105.5), ('def456', 106.5)):
            for step in range(16):
                time = 120 * (step + 1)
                rows.append(('a', aircraft, f'{aircraft}-{step}', time, float(time), 20.1 + 0.2 * step,
                             longitude, 10000., True, []))
        silver = spark.createDataFrame(rows, schema)
        gold = spark.createDataFrame(
            [('a', 300 * index, 300 * index + 300, 20, 105, 2 + index % 3) for index in range(30)],
            'scope_id string, window_start long, window_end long, cell_lat_min long, cell_lon_min long, '
            'distinct_aircraft int')
        root = directory + '/lake'
        silver.write.parquet(root + '/silver')
        gold.write.parquet(root + '/gold')
        args = Namespace(root=root, output=directory + '/run', start=0, end=9000, gap_seconds=600,
                         max_speed_mps=400., baseline_seconds=3600, shuffle_partitions=2, insecure=True)
        report = run_milestone(spark, args)

        assert report['positions'] == 32 and report['cells'] == 8, report
        assert report['edges'] == 6 and report['graph'] == 'evaluated', report
        joins = report['joins']
        assert joins['bucketed']['summary'] == joins['unbucketed']['summary'], joins
        assert joins['bucketed']['bucketed_scans'] > 0, joins
        assert report['forecast']['status'] == 'evaluated', report['forecast']
        assert report['forecast']['rmse'] >= 0 and report['forecast']['baseline_rmse'] >= 0
        graph = {row.id: row for row in spark.read.parquet(args.output + '/cell_graph').collect()}
        assert len(graph) == 8 and all(row.pagerank > 0 for row in graph.values()), graph
        assert json.loads(Path(args.output, 'report.json').read_text())['edges'] == 6
        assert Path(args.output, '_SUCCESS').exists()
        try:
            run_milestone(spark, args)
            raise AssertionError('Existing milestone run was overwritten')
        except ValueError:
            pass
    print('MILESTONE_PASS')
finally:
    spark.stop()
