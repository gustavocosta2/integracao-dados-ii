PYTHON := .venv/bin/python
PYTEST := .venv/bin/pytest
RUFF := .venv/bin/ruff
STREAMLIT := .venv/bin/streamlit

.PHONY: help up down ps demo demo-sem-falha dashboard api quality lint test test-int

help:
	@echo "Comandos disponiveis:"
	@echo "  make up            - Sobe todos os containers Docker e aguarda healthchecks"
	@echo "  make down          - Derruba os containers Docker"
	@echo "  make ps            - Lista o status dos containers"
	@echo "  make demo          - Executa demonstracao ao vivo completa (com injecao DLQ)"
	@echo "  make demo-sem-falha - Executa demonstracao ao vivo sem injetar payload invalido"
	@echo "  make dashboard     - Abre o dashboard Streamlit em http://localhost:8501"
	@echo "  make api           - Sobe a API REST FastAPI em http://localhost:8000/docs"
	@echo "  make quality       - Executa checks de Data Quality (Bronze, Silver e Gold)"
	@echo "  make lint          - Executa Ruff check em src, tests e dags"
	@echo "  make test          - Executa testes unitarios, regressao e UI"
	@echo "  make test-int      - Executa toda a suite incluindo testes de integracao Docker"

up:
	docker compose up -d --wait

down:
	docker compose down

ps:
	docker compose ps

demo:
	$(PYTHON) -m iot_platform.demo_live

demo-sem-falha:
	$(PYTHON) -m iot_platform.demo_live --no-inject-fault

dashboard:
	$(STREAMLIT) run src/iot_platform/dashboard/app.py

api:
	$(PYTHON) -m iot_platform.api.app

quality:
	$(PYTHON) -m iot_platform.quality.checks

lint:
	$(RUFF) check src tests dags

test:
	$(PYTEST) -v

test-int:
	RUN_INTEGRATION_TESTS=1 $(PYTEST) -v
