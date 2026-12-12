"""Validate checkpoints and run the Bronze, Silver and Gold queries."""

import json
from dataclasses import asdict

from pyspark.sql import functions as F

from airtraffic.config import WINDOW_SECONDS
from airtraffic.processing.states import BRONZE_SCHEMA, OBSERVATION_SCHEMA, SILVER_SCHEMA, parse_envelope


def verify_contract(spark, args):
    settings = {'version': 1, 'topic': args.topic, 'bootstrap_servers': args.bootstrap_servers,
                'bbox': asdict(args.box), 'watermark': args.watermark,
                'window_seconds': WINDOW_SECONDS, 'cell_degrees': 1}
    if getattr(args, 'bronze_source', None):
        settings['bronze_source'] = args.bronze_source
    contract = json.dumps(settings, sort_keys=True)
    path = spark._jvm.org.apache.hadoop.fs.Path(args.output.rstrip('/') + '/_contract')
    filesystem = path.getFileSystem(spark._jsc.hadoopConfiguration())
    if filesystem.exists(path):
        stream = filesystem.open(path)
        try:
            if stream.readUTF() != contract:
                raise ValueError('Stream configuration changed: use a new output root and checkpoints')
        finally:
            stream.close()
        return
    filesystem.mkdirs(path.getParent())
    stream = filesystem.create(path, False)
    try:
        stream.writeUTF(contract)
    finally:
        stream.close()


def update_sink(spark, root):
    def write_batch(frame, batch_id):
        destination = f'{root}/density-updates/batch_id={batch_id}'
        marker = spark._jvm.org.apache.hadoop.fs.Path(destination + '/_SUCCESS')
        filesystem = marker.getFileSystem(spark._jsc.hadoopConfiguration())
        if filesystem.exists(marker):
            frame.count()  # A stateful query must consume the batch on retry.
            return
        frame.write.mode('overwrite').parquet(destination)

    return write_batch


def archive_frame(kafka, box):
    parser = F.udf(lambda payload: parse_envelope(payload, box),
                   'observation string, error string')
    return kafka.select('topic', 'partition', 'offset', 'timestamp',
                        F.col('value').cast('string').alias('payload')).withColumn('parsed', parser('payload'))


def normalized_frame(bronze, watermark):
    observations = (bronze.where('parsed.error IS NULL')
                    .select(F.from_json('parsed.observation', OBSERVATION_SCHEMA).alias('observation'))
                    .select('observation.*')
                    .withColumn('event_timestamp', F.timestamp_seconds('event_time')))
    return observations.withWatermark('event_timestamp', watermark).dropDuplicatesWithinWatermark(['observation_id'])


def aircraft_windows(silver, box, watermark):
    valid = silver.where(
        F.col('has_position') & ~F.array_contains('quality_flags', 'invalid_icao24')
        & F.col('latitude').between(box.lamin, box.lamax)
        & F.col('longitude').between(box.lomin, box.lomax))
    return (valid.withWatermark('event_timestamp', watermark)
            .groupBy(F.window('event_timestamp', f'{WINDOW_SECONDS} seconds'), 'scope_id',
                     F.floor('latitude').alias('cell_lat_min'),
                     F.floor('longitude').alias('cell_lon_min'))
            .agg(F.size(F.collect_set('icao24')).alias('distinct_aircraft'))
            .select('scope_id', F.col('window.start').cast('long').alias('window_start'),
                    F.col('window.end').cast('long').alias('window_end'),
                    'cell_lat_min', 'cell_lon_min', 'distinct_aircraft'))


def start_stage(spark, args):
    verify_contract(spark, args)
    root = args.output.rstrip('/')
    for name in ('bronze', 'silver', 'gold'):
        path = spark._jvm.org.apache.hadoop.fs.Path(f'{root}/{name}')
        path.getFileSystem(spark._jsc.hadoopConfiguration()).mkdirs(path)
    if args.stage == 'archive':
        kafka = (spark.readStream.format('kafka')
                 .option('kafka.bootstrap.servers', args.bootstrap_servers)
                 .option('subscribe', args.topic).option('startingOffsets', 'earliest')
                 .option('failOnDataLoss', 'true').load())
        frame, destination = archive_frame(kafka, args.box), 'bronze'
    elif args.stage == 'dedup':
        source = getattr(args, 'bronze_source', None) or f'{root}/bronze'
        bronze = spark.readStream.schema(BRONZE_SCHEMA).parquet(source)
        frame, destination = normalized_frame(bronze, args.watermark), 'silver'
    else:
        silver = spark.readStream.schema(SILVER_SCHEMA).parquet(f'{root}/silver')
        frame, destination = aircraft_windows(silver, args.box, args.watermark), 'gold'
    writer = frame.writeStream.option('checkpointLocation', f'{root}/checkpoints/{args.stage}')
    if args.stage == 'updates':
        writer = writer.outputMode('update').foreachBatch(update_sink(spark, root))
    else:
        writer = writer.format('parquet').outputMode('append').option('path', f'{root}/{destination}')
    writer = writer.trigger(availableNow=True) if args.available_now else writer.trigger(processingTime='30 seconds')
    return writer.start()
