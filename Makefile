# Everything runs inside the Docker containers; you only need Docker and make.
COMPOSE = docker compose
AIRFLOW = $(COMPOSE) exec -T airflow
PY = /opt/pipeline-venv/bin/python

.PHONY: up run-day backfill test stats down logs

.env:
	cp .env.example .env
	@if [ "$$(uname)" = "Linux" ]; then sed -i.bak "s/^AIRFLOW_UID=.*/AIRFLOW_UID=$$(id -u)/" .env && rm -f .env.bak; fi

up: .env
	$(COMPOSE) up -d --build
	@echo "Waiting for Airflow to be healthy..."
	@until curl -sf http://localhost:8080/api/v2/monitor/health > /dev/null; do sleep 5; done
	@echo "Airflow:   http://localhost:8080"
	@echo "Dashboard: http://localhost:8501"

# make run-day DATE=2026-11-30   -> runs the whole DAG for that day
run-day:
	@test -n "$(DATE)" || (echo "usage: make run-day DATE=YYYY-MM-DD" && exit 1)
	$(AIRFLOW) airflow dags test retail_daily $(DATE)

# make backfill START=2026-11-23 END=2026-11-29   -> one DAG run per day, in order
backfill:
	@test -n "$(START)" -a -n "$(END)" || (echo "usage: make backfill START=YYYY-MM-DD END=YYYY-MM-DD" && exit 1)
	@for day in $$($(AIRFLOW) $(PY) -m pipeline.cli dates --start $(START) --end $(END)); do \
		echo "=== $$day ==="; \
		$(MAKE) --no-print-directory run-day DATE=$$day || exit 1; \
	done

test:
	$(AIRFLOW) /opt/pipeline-venv/bin/pytest -q

stats:
	$(AIRFLOW) $(PY) -m pipeline.cli stats

logs:
	$(COMPOSE) logs --tail=100 airflow

down:
	$(COMPOSE) down
