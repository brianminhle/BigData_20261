"""Analyze a fixed interval or run periodically on recent Silver data."""

import argparse
import json
import logging
import signal
import sys
import uuid
from threading import Event

from airtraffic.config import ANALYTICS_ROOT, STREAM_ROOT, AnalyticsRun, recent_run
from airtraffic.storage.spark import lake_session, latest_snapshot, prune_old_runs, read_since, write_text


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, epilog="Use recent --help for scheduled runs.")
    parser.add_argument('--root', default=STREAM_ROOT)
    parser.add_argument('--output', required=True, help='New immutable run directory')
    parser.add_argument('--start', type=int, required=True, help='Inclusive snapshot time, Unix seconds')
    parser.add_argument('--end', type=int, required=True, help='Exclusive snapshot time, Unix seconds')
    parser.add_argument('--gap-seconds', type=int, default=AnalyticsRun.gap_seconds)
    parser.add_argument('--max-speed-mps', type=float, default=AnalyticsRun.max_speed_mps)
    parser.add_argument('--baseline-seconds', type=int, default=AnalyticsRun.baseline_seconds)
    parser.add_argument('--shuffle-partitions', type=int, default=AnalyticsRun.shuffle_partitions)
    parser.add_argument('--insecure', action='store_true')
    parser.add_argument('--milestone', action='store_true', help='Run graph, bucketing and forecast analyses')
    options = vars(parser.parse_args(argv))
    milestone = options.pop('milestone')
    try:
        return AnalyticsRun(**options), milestone
    except ValueError as error:
        parser.error(str(error))


ANALYZED_COLUMNS = ('scope_id', 'icao24', 'observation_id', 'snapshot_time', 'time_position', 'latitude',
                    'longitude', 'baro_altitude', 'has_position', 'quality_flags')


def run_analytics(spark, args):
    from pyspark import StorageLevel
    from pyspark.sql import functions as F

    from airtraffic.analytics.density import GOLD_SCHEMA, density_statistics
    from airtraffic.analytics.movement import movement_segments
    from airtraffic.analytics.quality import quality_views
    from airtraffic.processing.states import SILVER_SCHEMA

    root, output = args.root.rstrip('/'), args.output.rstrip('/')
    path = spark._jvm.org.apache.hadoop.fs.Path(output)
    filesystem = path.getFileSystem(spark._jsc.hadoopConfiguration())
    if filesystem.exists(path):
        raise ValueError('Output already exists; choose a new run directory')
    filesystem.mkdirs(path)
    write_text(spark, output + '/run-config.json', json.dumps(vars(args), sort_keys=True))
    silver = (read_since(spark, root + '/silver', SILVER_SCHEMA, args.start)
              .where((F.col('snapshot_time') >= args.start) & (F.col('snapshot_time') < args.end))
              .select(*ANALYZED_COLUMNS)  # The cache holds a day of the world; leave out unused fields.
              .persist(StorageLevel.MEMORY_AND_DISK))
    segments = None
    try:
        source_count = silver.count()
        if not source_count:
            raise ValueError('No Silver observations in the selected interval')
        segments = movement_segments(silver, args.gap_seconds, args.max_speed_mps).persist(StorageLevel.MEMORY_AND_DISK)
        gold_start = args.start - args.baseline_seconds
        gold = (read_since(spark, root + '/gold', GOLD_SCHEMA, gold_start)
                .where((F.col('window_start') >= gold_start)
                       & (F.col('window_start') < args.end)))
        density = density_statistics(gold, args.baseline_seconds).where(F.col('window_start') >= args.start)
        enriched, wide, long = quality_views(silver)
        outputs = {'movement': (segments, 'snapshot_time'),
                   'gaps': (segments.where('observation_gap'), 'snapshot_time'),
                   'density': (density, 'window_start'),
                   'quality': (enriched, 'window_start'),
                   'quality_wide': (wide, 'window_start'),
                   'quality_long': (long, 'window_start')}
        counts = {}
        for name, (frame, timestamp) in outputs.items():
            partitioned = frame.withColumn('event_date', F.to_date(F.timestamp_seconds(timestamp)))
            partitioned.write.mode('errorifexists').partitionBy('event_date').parquet(output + '/' + name)
            counts[name] = frame.count()
            write_text(spark, output + '/' + name + '-plan.txt',
                       frame._jdf.queryExecution().executedPlan().toString())
        report = {'source_observations': source_count, 'counts': counts,
                  'time_basis': 'snapshot interval; movement uses time_position',
                  'limitations': ['positions at run boundaries have no outside-interval context',
                                  'missing density windows are not zero-filled',
                                  'observed segments are not complete flights']}
        write_text(spark, output + '/report.json', json.dumps(report, indent=2))
        write_text(spark, output + '/_SUCCESS', 'complete\n')
        return report
    finally:
        silver.unpersist()
        if segments is not None:
            segments.unpersist()


def parse_recent_args(argv=None):
    parser = argparse.ArgumentParser(prog="batch.py recent", description="Analyze the latest Silver observations.")
    parser.add_argument('--root', default=STREAM_ROOT)
    parser.add_argument('--output-prefix', default=ANALYTICS_ROOT)
    parser.add_argument('--hours', type=int, choices=range(1, 169), default=24)
    parser.add_argument('--interval-seconds', type=int, default=0, help='0 runs once')
    parser.add_argument('--keep-runs', type=int, default=4, help='Completed recent runs to keep')
    parser.add_argument('--shuffle-partitions', type=int, default=16)
    parser.add_argument('--insecure', action='store_true')
    options = parser.parse_args(argv)
    if options.keep_runs < 1:
        parser.error('--keep-runs must be at least 1')
    if options.interval_seconds and options.interval_seconds < 300:
        parser.error('Use 0 or an interval of at least 300 seconds')
    return options


def run_if_changed(spark, options, previous):
    from pyspark.sql import functions as F

    from airtraffic.processing.states import SILVER_SCHEMA

    def silver(since):
        return read_since(spark, options.root.rstrip("/") + "/silver", SILVER_SCHEMA, since)

    latest = latest_snapshot(silver)
    if latest is None:
        return previous
    output = options.output_prefix.rstrip("/") + "/recent-" + uuid.uuid4().hex
    run = recent_run(options, latest, output)
    count = silver(run.start).where(F.col("snapshot_time") >= run.start).count()
    signature = (latest, count)
    if signature == previous:
        return previous

    run_analytics(spark, run)
    logging.warning("Recent analytics complete latest_snapshot=%s observations=%s", latest, count)
    prune_old_runs(spark, options.output_prefix, "recent", options.keep_runs)
    return signature


def run_recent(options):
    stop = Event()
    for signum in (signal.SIGINT, signal.SIGTERM):
        signal.signal(signum, lambda *_: stop.set())
    with lake_session('airtraffic-recent-analytics', options.insecure, options.shuffle_partitions) as spark:
        previous = None
        while not stop.is_set():
            try:
                previous = run_if_changed(spark, options, previous)
            except Exception as error:
                logging.error('Recent analytics failed (%s)', type(error).__name__)
                if not options.interval_seconds:
                    raise SystemExit(1) from None
            if not options.interval_seconds:
                break
            stop.wait(options.interval_seconds)


def main(argv=None):
    argv = sys.argv[1:] if argv is None else argv
    if argv[:1] == ["recent"]:
        return run_recent(parse_recent_args(argv[1:]))

    args, milestone = parse_args(argv)
    if milestone:
        from airtraffic.jobs.milestone import run_milestone
        run = run_milestone
        name = "airtraffic-milestone"
    else:
        run = run_analytics
        name = "airtraffic-analytics"

    with lake_session(name, args.insecure, args.shuffle_partitions) as spark:
        print(json.dumps(run(spark, args), indent=2 if milestone else None), flush=True)


if __name__ == "__main__":
    main()
