.PHONY: collector-build collector-test runtime-build test test-unit test-lab dashboard-serve dashboard-static

IMAGE := airtraffic-state-stream:local
COLLECTOR_IMAGE := airtraffic-states:outbox-v2
TEST_RUN := docker run --rm -v "$(CURDIR)/tests:/app/tests:ro" -w /tmp

runtime-build: collector-build
	docker tag $(COLLECTOR_IMAGE) airtraffic-states:local
	docker build -f deploy/images/state-stream/Dockerfile -t $(IMAGE) .
	docker build -f deploy/images/serving/Dockerfile -t airtraffic-serving:local .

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
