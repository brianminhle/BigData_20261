# Airflow điều phối dbt cho tầng marts. dbt nằm trong venv riêng để không xung đột thư viện với Airflow.
# Build từ gốc repo: docker build -f deploy/images/airflow/Dockerfile -t airtraffic-airflow:local .
FROM apache/airflow:3.4.1-python3.12@sha256:b988b8debfe3aa993395fb5d276547e50c0e4dd38f53ecac457cb38586b8e3e7

USER root
COPY dbt/requirements.txt /tmp/dbt-requirements.txt
RUN python -m venv /opt/dbt \
    && /opt/dbt/bin/pip install --no-cache-dir -r /tmp/dbt-requirements.txt \
    && /opt/dbt/bin/python -c "import duckdb; con = duckdb.connect(config={'extension_directory': '/opt/dbt/duckdb_extensions'}); con.install_extension('httpfs')" \
    && chown -R airflow:0 /opt/dbt && chmod -R g=u /opt/dbt && rm /tmp/dbt-requirements.txt

USER airflow
COPY --chown=airflow:0 dbt/ /opt/airflow/dbt/
COPY --chown=airflow:0 airflow/dags/ /opt/airflow/dags/

# dbt và DuckDB chỉ ghi vào /tmp; dữ liệu đầu ra nằm trên MinIO.
ENV DBT_PROJECT_DIR=/opt/airflow/dbt \
    DBT_PROFILES_DIR=/opt/airflow/dbt \
    DBT_BIN=/opt/dbt/bin/dbt \
    DBT_DUCKDB_EXTENSIONS=/opt/dbt/duckdb_extensions \
    DBT_SEND_ANONYMOUS_USAGE_STATS=false \
    PYTHONUTF8=1
