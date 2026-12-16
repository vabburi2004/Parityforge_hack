#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")"

if [ -x ".venv/bin/python" ]; then
  PY=".venv/bin/python"
  # shellcheck disable=SC1091
  source ".venv/bin/activate"
elif [ -x ".venv/Scripts/python.exe" ]; then
  PY=".venv/Scripts/python.exe"
else
  echo "[FAIL] .venv not found. Run: make setup"
  exit 1
fi

echo "Running ParityForge Demo preflight..."
"$PY" preflight.py --demo-only

PORT="$("$PY" -c "from preflight import find_available_port; print(find_available_port(8501, 10) or '')")"
if [ -z "$PORT" ]; then
  echo "[FAIL] No free port found in 8501-8510."
  exit 1
fi
if [ "$PORT" != "8501" ]; then
  echo "[WARN] Port 8501 is already in use. Launching on next free port $PORT."
fi

"$PY" -m streamlit run app/streamlit_app.py --server.port "$PORT" --server.headless true > streamlit_demo.log 2>&1 &
SPID=$!

for _ in $(seq 1 25); do
  if "$PY" -c "import urllib.request; r=urllib.request.urlopen('http://localhost:${PORT}/_stcore/health', timeout=2); exit(0 if r.status==200 else 1)" 2>/dev/null; then
    if command -v xdg-open >/dev/null 2>&1; then
      xdg-open "http://localhost:${PORT}" >/dev/null 2>&1 || true
    elif command -v open >/dev/null 2>&1; then
      open "http://localhost:${PORT}" >/dev/null 2>&1 || true
    fi
    echo "READY: ParityForge Demo UI is live at http://localhost:${PORT} (PID=$SPID)"
    exit 0
  fi
  sleep 0.5
done

echo "[FAIL] Streamlit did not respond on port $PORT. Check streamlit_demo.log."
kill "$SPID" 2>/dev/null || true
exit 1
