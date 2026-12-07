# Image Airflow cho TLCN: Airflow chính thức + công cụ để DAG điều phối được cả pipeline.
#   - docker (Python SDK) : gọi `spark-submit` bên trong container spark-master qua Docker socket
#   - dbt-core + dbt-trino: chạy `dbt build` ngay trong Airflow (cài trong venv riêng để không đụng thư viện của Airflow)
#   - python-dotenv       : pipelines/ingest/replay_landing.py cần
#   - scikit-learn        : scripts/ml_forecast.py (dự báo nhu cầu bằng Gradient Boosting)
#   - pyarrow             : scripts/export_powerbi.py (xuất Gold ra Parquet cho Power BI)
#     numpy / pyarrow được GHIM đúng bản đang có trong image Airflow để pip không nâng cấp làm lệch thư viện của Airflow
ARG AIRFLOW_BASE_IMAGE=apache/airflow:2.10.3-python3.11
FROM ${AIRFLOW_BASE_IMAGE}

ARG DBT_CORE_VERSION=1.9.8
ARG DBT_TRINO_VERSION=1.9.3
ARG SKLEARN_VERSION=1.5.2

USER airflow
RUN pip install --no-cache-dir "docker==7.1.0" "python-dotenv==1.0.1"
RUN NUMPY_PIN="$(python -c 'import numpy; print("numpy==" + numpy.__version__)' 2>/dev/null || echo numpy)" \
 && ARROW_PIN="$(python -c 'import pyarrow; print("pyarrow==" + pyarrow.__version__)' 2>/dev/null || echo pyarrow==16.1.0)" \
 && echo "Giữ nguyên $NUMPY_PIN, $ARROW_PIN" \
 && pip install --no-cache-dir "scikit-learn==${SKLEARN_VERSION}" "$NUMPY_PIN" "$ARROW_PIN"
RUN python -m venv /home/airflow/dbt-venv \
 && /home/airflow/dbt-venv/bin/pip install --no-cache-dir "dbt-core==${DBT_CORE_VERSION}" "dbt-trino==${DBT_TRINO_VERSION}"
