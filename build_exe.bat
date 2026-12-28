@echo off
cd /d "%~dp0"
python -m PyInstaller --noconfirm --clean tg2tg.spec
if not "%errorLevel%"=="0" exit /b %errorLevel%
echo Build finished: dist\TG-Desktop\TG-Desktop.exe
