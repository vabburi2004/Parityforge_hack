PYTHON := .venv/Scripts/python.exe

.PHONY: help setup demo test smoke report parse verify demo-flaw

help:
	@echo "ParityForge targets:"
	@echo "  make setup      - Create Python 3.11 .venv and install dependencies"
	@echo "  make demo       - Launch ParityForge Streamlit UI in offline Demo mode"
	@echo "  make smoke      - Fast (<3m) release check: preflight, unit tests, B replay, live-cache, report, UI health"
	@echo "  make test       - Run full pytest suite (including 100k/seeded-flaw E2E tests)"
	@echo "  make report     - Export self-contained HTML Parity Reports for curated runs/demo_set"
	@echo "  make parse      - Parse all 3 legacy pipelines and print LineageGraph JSON"
	@echo "  make verify     - Run end-to-end verification in replay mode for all 3 pipelines"
	@echo "  make demo-flaw  - Run seeded-flaw auto-repair CLI demo on Pipeline B"

setup:
	python -m venv .venv
	$(PYTHON) -m pip install -r requirements.txt

demo:
	$(PYTHON) -m streamlit run app/streamlit_app.py

smoke:
	$(PYTHON) preflight.py
	$(PYTHON) -m pytest tests/test_app_and_html.py tests/test_builder.py tests/test_datagen.py tests/test_differ.py tests/test_llm.py tests/test_parser.py tests/test_report.py tests/test_schema_and_events.py -q
	$(PYTHON) orchestrator.py --pipeline b --mode replay --run-id smoke_b --scale-rows 500
	$(PYTHON) orchestrator.py --pipeline c --mode live --run-id smoke_live_c --scale-rows 500
	$(PYTHON) -m verify.report --run-id smoke_b
	$(PYTHON) -c "import subprocess, sys, time, urllib.request; p = subprocess.Popen([sys.executable, '-m', 'streamlit', 'run', 'app/streamlit_app.py', '--server.port', '8519', '--server.headless', 'true']); time.sleep(5); r = urllib.request.urlopen('http://localhost:8519/_stcore/health', timeout=10); print('UI_HEALTH:', r.status, r.read().decode()); p.terminate(); p.wait(5)"

test:
	$(PYTHON) -m pytest -v

report:
	$(PYTHON) -m verify.report --all-demos

parse:
	$(PYTHON) -m core.parser --all

verify:
	$(PYTHON) orchestrator.py --pipeline pipeline_a_fraud_enrichment --mode replay
	$(PYTHON) orchestrator.py --pipeline pipeline_b_account_risk_scd2 --mode replay
	$(PYTHON) orchestrator.py --pipeline pipeline_c_merchant_tier_agg --mode replay

demo-flaw:
	$(PYTHON) orchestrator.py --pipeline pipeline_b_account_risk_scd2 --mode replay --seeded-flaw
