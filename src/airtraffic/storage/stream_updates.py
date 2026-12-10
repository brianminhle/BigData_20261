"""Write density updates once for each checkpoint batch ID."""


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
