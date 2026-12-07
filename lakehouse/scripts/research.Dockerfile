# Môi trường nghiên cứu học máy (ml/research) — Jupyter chạy trên máy, Google Colab kết nối qua "local runtime".
# Thư viện ghim phiên bản giống image Airflow (scikit-learn 1.5.2, pandas 2.1, numpy 1.26) → kết quả khớp pipeline.
FROM python:3.11-slim

ENV PIP_NO_CACHE_DIR=1 PYTHONDONTWRITEBYTECODE=1 MPLBACKEND=Agg
RUN apt-get update && apt-get install -y --no-install-recommends fonts-dejavu-core libgomp1 \
    && rm -rf /var/lib/apt/lists/*
RUN pip install \
      "notebook==6.5.7" "jupyter_http_over_ws==0.0.8" "ipykernel==6.29.5" \
      "numpy==1.26.4" "pandas==2.1.4" "pyarrow==16.1.0" "scikit-learn==1.5.2" "scipy==1.13.1" \
      "optuna==4.1.0" "shap==0.46.0" "matplotlib==3.9.2" "openpyxl==3.1.5" "requests==2.32.3" \
    && jupyter serverextension enable --py jupyter_http_over_ws

WORKDIR /work
EXPOSE 8888
# allow_origin: cho phép trang colab.research.google.com nói chuyện với Jupyter trên máy (chỉ nghe 127.0.0.1, xem compose)
CMD ["jupyter", "notebook", "--ip=0.0.0.0", "--port=8888", "--no-browser", "--allow-root", \
     "--NotebookApp.token=tlcn", "--NotebookApp.allow_origin=https://colab.research.google.com", \
     "--NotebookApp.port_retries=0", "--NotebookApp.disable_check_xsrf=False", "--notebook-dir=/work"]
