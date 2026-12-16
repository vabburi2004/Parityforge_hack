@echo off
setlocal enabledelayedexpansion

cd /d "%~dp0"
if not exist ".venv\Scripts\python.exe" (
    echo [FAIL] .venv\Scripts\python.exe not found. Run: python -m venv .venv ^&^& .venv\Scripts\python.exe -m pip install -r requirements.txt
    exit /b 1
)

call ".venv\Scripts\activate.bat"
echo Running ParityForge Demo preflight...
python preflight.py --demo-only
if errorlevel 1 (
    echo [FAIL] Preflight failed. Fix the issues above and retry.
    exit /b 1
)

for /f "usebackq delims=" %%P in (`python -c "from preflight import find_available_port; print(find_available_port(8501, 10) or '')"`) do set PORT=%%P
if "%PORT%"=="" (
    echo [FAIL] No free port found in range 8501-8510.
    exit /b 1
)
if not "%PORT%"=="8501" (
    echo [WARN] Port 8501 is already in use. Launching on next free port %PORT%.
)

echo Starting ParityForge Streamlit UI on http://localhost:%PORT% ...
start "" /b python -m streamlit run app/streamlit_app.py --server.port %PORT% --server.headless true > streamlit_demo.log 2>&1

python -c "import time, urllib.request, sys; url='http://localhost:%PORT%/_stcore/health'; ok=False
for _ in range(25):
    try:
        r=urllib.request.urlopen(url, timeout=2)
        if r.status==200: ok=True; break
    except Exception: time.sleep(0.5)
sys.exit(0 if ok else 1)"

if errorlevel 1 (
    echo [FAIL] Streamlit failed to become healthy on port %PORT%. Check streamlit_demo.log.
    exit /b 1
)

start "" "http://localhost:%PORT%"
echo READY: ParityForge Demo UI is live at http://localhost:%PORT%
