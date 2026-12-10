if exist "%~dp0.venv\Scripts\python.exe" (
    "%~dp0.venv\Scripts\python.exe" -m pip install -r requirements.txt
) else (
    pip install -r requirements.txt
)
pause