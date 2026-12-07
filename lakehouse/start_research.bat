@echo off
REM Bật môi trường nghiên cứu học máy (Jupyter) rồi mở notebook. Lần đầu build image mất vài phút.
cd /d "%~dp0"
echo === Bat container research (Jupyter, cong 8888) ...
docker start research >nul 2>&1
if not errorlevel 1 goto ready
docker compose --profile research up -d --build research
if errorlevel 1 (
  echo LOI: khong bat duoc container. Hay mo Docker Desktop roi chay lai.
  pause
  exit /b 1
)
:ready
timeout /t 6 >nul
echo.
echo === San sang.
echo   Cach 1 (don gian): trinh duyet se mo notebook - bam  Cell ^> Run All
echo   Cach 2 (Google Colab): mo colab.research.google.com, File ^> Upload notebook
echo           chon ml\colab\TLCN_ML_Research.ipynb, roi Connect ^> Connect to a local runtime
echo           dan:  http://localhost:8888/?token=tlcn
echo.
start "" "http://localhost:8888/notebooks/ml/colab/TLCN_ML_Research.ipynb?token=tlcn"
echo Chay xong, tat bang: stop_research.bat
pause
