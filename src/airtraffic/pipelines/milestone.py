"""Produce Spark milestone analyses from a fixed interval of Silver and Gold."""

import json

from pyspark.sql import functions as F

from airtraffic.analytics.density_forecast import forecast_examples, train_forecast
from airtraffic.analytics.movement import movement_segments
from airtraffic.analytics.traffic_cells import (
    cell_activity, cell_transitions, located_segments, reliable_speeds, write_graph_metrics,
)
from airtraffic.storage.bucketed_traffic import compare_bucketed_joins
from airtraffic.storage.spark_files import write_text


def run_milestone(spark, args):
    root, output = args.root.rstrip('/'), args.output.rstrip('/')
    path = spark._jvm.org.apache.hadoop.fs.Path(output)
    filesystem = path.getFileSystem(spark._jsc.hadoopConfiguration())
    if filesystem.exists(path):
        raise ValueError('Output already exists; choose a new run directory')
    filesystem.mkdirs(path)

    silver = spark.read.parquet(root + '/silver').where(
        (F.col('snapshot_time') >= args.start) & (F.col('snapshot_time') < args.end)
    )
    gold = spark.read.parquet(root + '/gold').where(
        (F.col('window_start') >= args.start) & (F.col('window_start') < args.end)
    )
    located = located_segments(movement_segments(silver, args.gap_seconds, args.max_speed_mps)).persist()
    edges = cell_transitions(located).persist()
    activity = cell_activity(located).persist()
    try:
        cells = activity.count()
        if not cells:
            raise ValueError('No valid tracked positions in the selected interval')
        reliable_speeds(located).write.parquet(output + '/cell_speeds')
        joins = compare_bucketed_joins(spark, edges, activity, output, args.shuffle_partitions)
        edge_count = joins['bucketed']['summary']['edges']
        report = {'start': args.start, 'end': args.end, 'buckets': args.shuffle_partitions,
                  'positions': located.count(), 'cells': cells, 'edges': edge_count, 'joins': joins,
                  'graph': 'insufficient_transitions'}
        if edge_count:
            write_graph_metrics(activity, edges, output + '/cell_graph')
            report['graph'] = 'evaluated'
        report['forecast'] = train_forecast(forecast_examples(gold), output)
        write_text(spark, output + '/report.json', json.dumps(report, indent=2))
        write_text(spark, output + '/_SUCCESS', 'complete\n')
        return report
    finally:
        for frame in (activity, edges, located):
            frame.unpersist()
