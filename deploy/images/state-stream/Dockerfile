FROM spark:3.5.7-scala2.12-java17-python3-ubuntu@sha256:9ec659a98c6a11096c4ea18742af2f2e3963186ba3e958d132e59a78b6f584d0
USER root
COPY deploy/images/state-stream/ivysettings.xml /opt/spark/ivysettings.xml
RUN printf 'print("Connectors resolved")\n' > /tmp/resolve.py \
    && /opt/spark/bin/spark-submit --conf spark.jars.ivy=/opt/spark/ivy \
       --conf spark.jars.ivySettings=/opt/spark/ivysettings.xml \
       --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.7,org.apache.hadoop:hadoop-aws:3.3.4 /tmp/resolve.py \
    && cp /opt/spark/ivy/jars/*.jar /opt/spark/jars/ && rm /tmp/resolve.py
# Supplementary analyses: pandas UDFs, Spark ML and GraphFrames PageRank.
RUN printf 'print("GraphFrames resolved")\n' > /tmp/resolve.py \
    && /opt/spark/bin/spark-submit --conf spark.jars.ivy=/tmp/graphframes-ivy \
       --conf spark.jars.ivySettings=/opt/spark/ivysettings.xml \
       --packages io.graphframes:graphframes-spark3_2.12:0.12.3 /tmp/resolve.py \
    && ls /tmp/graphframes-ivy/jars \
    && cp /tmp/graphframes-ivy/jars/io.graphframes_*.jar /opt/spark/jars/ \
    && rm -rf /tmp/resolve.py /tmp/graphframes-ivy \
    && pip3 install --no-cache-dir pandas==2.2.3 pyarrow==17.0.0 graphframes-py==0.12.3
WORKDIR /app
COPY pyproject.toml /app/
COPY src /app/src
COPY scripts /app/scripts
# Ubuntu 22.04 ships setuptools 59, which ignores [project] and installs an empty package.
RUN pip3 install --no-cache-dir setuptools==75.6.0 wheel==0.45.1 \
    && pip3 install --no-cache-dir --no-build-isolation . \
    && cd /tmp && python3 -c "import airtraffic, kafka, minio, pymongo"
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
USER 185
ENTRYPOINT ["/opt/spark/bin/spark-submit", "--master", "local[2]", "/app/src/airtraffic/jobs/stream.py"]
