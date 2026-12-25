.PHONY: collector-build collector-test runtime-build test test-unit test-lab dashboard-serve dashboard-static

IMAGE := airtraffic-state-stream:world-v2
COLLECTOR_IMAGE := airtraffic-states:world-v1
TEST_RUN := docker run --rm -v "$(CURDIR)/tests:/app/tests:ro" -w /tmp

runtime-build: collector-build
	docker tag $(COLLECTOR_IMAGE) airtraffic-states:local
	docker build -f deploy/images/state-stream/Dockerfile -t $(IMAGE) .
	docker build -f deploy/images/serving/Dockerfile -t airtraffic-serving:world-v1 .

collector-build:
	docker build -f deploy/images/states/Dockerfile -t $(COLLECTOR_IMAGE) .

collector-test: collector-build
	$(TEST_RUN) --network none --read-only --tmpfs /tmp:rw,size=32m \
		--entrypoint python3 $(COLLECTOR_IMAGE) -m unittest discover -s /app/tests/unit

test: runtime-build
	$(MAKE) test-lab

test-unit:
	$(TEST_RUN) --entrypoint python3 $(IMAGE) -m unittest discover -s /app/tests/unit -v

test-lab: test-unit
	for test in history milestone dashboard_aggregate serving_lake analytics; do \
		$(TEST_RUN) --entrypoint /opt/spark/bin/spark-submit $(IMAGE) \
			--master 'local[2]' --driver-memory 1g /app/tests/integration/test_$$test.py || exit 1; \
	done

dashboard-serve:
	PYTHONPATH=src python3 -m airtraffic.serving.server

dashboard-static:
	cp src/airtraffic/serving/static/index.html src/airtraffic/serving/static/app.js \
		src/airtraffic/serving/static/style.css deploy/k8s/pipeline/dashboard-static/

# Airflow và dbt cho tầng marts, triển khai riêng (xem deploy/k8s/README.md#airflow-và-dbt).
.PHONY: airflow-build airflow-test dbt-build-local

AIRFLOW_IMAGE := airtraffic-airflow:world-v2

airflow-build:
	DOCKER_BUILDKIT=1 docker build -f deploy/images/airflow/Dockerfile -t $(AIRFLOW_IMAGE) .

# Nạp DAG trong image; thất bại nếu có lỗi import hoặc thiếu DAG.
airflow-test: airflow-build
	docker run --rm -e PYTHONPATH=/opt/airflow/dags -e AIRFLOW__CORE__LOAD_EXAMPLES=False $(AIRFLOW_IMAGE) bash -c \
		'airflow db migrate >/dev/null && python -c "from airflow.dag_processing.dagbag import DagBag; b = DagBag(\"/opt/airflow/dags\"); print(sorted(b.dags), b.import_errors); raise SystemExit(1 if b.import_errors or len(b.dags) != 3 else 0)"'

# Cần port-forward MinIO ở cổng 19000 và deploy/k8s/local/dbt-credentials.env.
dbt-build-local:
	cd dbt && set -a && . ../deploy/k8s/local/dbt-credentials.env && set +a && \
		.venv/bin/python scripts/latest_runs.py --max-age-seconds 7200 > runs.json && \
		.venv/bin/dbt build --profiles-dir . --vars "$$(cat runs.json)"
