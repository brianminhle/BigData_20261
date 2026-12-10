"""Small Hadoop filesystem operations for Spark job artifacts."""


def write_text(spark, uri, content):
    path = spark._jvm.org.apache.hadoop.fs.Path(uri)
    filesystem = path.getFileSystem(spark._jsc.hadoopConfiguration())
    stream = filesystem.create(path, False)
    try:
        stream.write(bytearray(content.encode('utf-8')))
    finally:
        stream.close()
