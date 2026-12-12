# Reuse the pinned base already used by the repository; this job does not start Spark.
FROM spark:3.5.7-scala2.12-java17-python3-ubuntu@sha256:9ec659a98c6a11096c4ea18742af2f2e3963186ba3e958d132e59a78b6f584d0
USER root
WORKDIR /app
COPY pyproject.toml /app/
COPY src /app/src
COPY scripts /app/scripts
# Keep the existing Kubernetes Job command valid across image upgrades.
COPY scripts/init_states.py /app/src/airtraffic/jobs/init_states_local.py
# Ubuntu 22.04 ships setuptools 59, which ignores [project] and installs an empty package.
RUN pip3 install --no-cache-dir setuptools==75.6.0 wheel==0.45.1 \
    && pip3 install --no-cache-dir --no-build-isolation . \
    && cd /tmp && python3 -c "import airtraffic, kafka, minio, pymongo"
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
USER 185
ENTRYPOINT ["airtraffic-collect-states"]
