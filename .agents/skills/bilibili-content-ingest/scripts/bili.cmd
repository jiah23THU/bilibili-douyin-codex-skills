@echo off
setlocal
chcp 65001 >nul
set "PYTHONUTF8=1"
set "PYTHONIOENCODING=utf-8"
set "PROJECT_ROOT=%~dp0..\..\..\.."
"%PROJECT_ROOT%\tools\bilibili-cli\.venv\Scripts\bili.exe" %*
exit /b %ERRORLEVEL%
