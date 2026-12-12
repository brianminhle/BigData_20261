.PHONY: runtime-build test test-unit test-lab dashboard-serve

IMAGE := airtraffic-state-stream:local
TEST_RUN := docker run --rm -v "$(CURDIR)/tests:/app/tests:ro" -w /tmp

runtime-build:
	docker build -f deploy/images/states/Dockerfile -t airtraffic-states:local .
	docker build -f deploy/images/state-stream/Dockerfile -t $(IMAGE) .
	docker build -f deploy/images/serving/Dockerfile -t airtraffic-serving:local .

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
