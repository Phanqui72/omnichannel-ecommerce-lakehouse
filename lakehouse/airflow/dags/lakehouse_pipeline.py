"""
DAG lakehouse_pipeline — chạy toàn bộ pipeline TLCN: Landing → Bronze → Silver → dbt (seed, test, int_*, Gold)
→ dự báo nhu cầu (baseline + học máy) → mart dự báo → xuất Parquet cho Power BI → ghi số đo vận hành → dashboard.

Tham số khi bấm "Trigger DAG w/ config":
  mode            incremental (mặc định) | full
                  - incremental: Bronze chỉ nạp lại `bronze_days` ngày cuối; Silver chạy cửa sổ mặc định
                    (đơn 14 ngày, tồn kho 7 ngày, bảng nhỏ ghi lại toàn bộ)
                  - full       : Bronze nạp lại mọi ngày; Silver chạy --full
  reload_landing  true/false (mặc định false) — có đẩy lại dataset lên bucket landing trước không
  bronze_days     số ngày cuối nạp lại ở chế độ incremental (mặc định 3)
  end_date        ngày dữ liệu cuối cùng (YYYY-MM-DD). Bỏ trống = ngày cuối của dataset (summary.json)

Luồng:
  check_infra ─► landing (bỏ qua nếu reload_landing = false) ─► bronze[21 entity, lần lượt]
     ─► silver_catalog ─► silver_orders ─► silver_inventory ─► silver_shopee
     ─► dbt_build (seed + test Silver + int_* + Gold, TRỪ tag forecast; DỪNG nếu có test mức error)
     ─► ml_forecast (scripts/ml_forecast.py: tb10 / tv10 / Holt-Winters / Ridge / Random Forest / Gradient Boosting
                     + backtest → lakehouse.ml.*)
     ─► dbt_forecast (dbt build --select tag:forecast source:ml: dự phóng tồn kho, độ chính xác, đề xuất SP)
     ─► ml_models (scripts/ml_models.py: 8 bài toán M1–M5, M7–M9 → lakehouse.ml.m*_*, model_metrics)
     ─► export_powerbi (scripts/export_powerbi.py → exports/gold/*.parquet cho Power BI)
     ─► record_run_stats (luôn chạy, kể cả khi bước trước lỗi) ─► build_dashboard

Spark chạy trong container spark-master: Airflow gọi `spark-submit` qua Docker socket (lakehouse_common.run_in_container).
Các job Spark chạy LẦN LƯỢT vì cụm chỉ có 1 worker (2 core, 3 GB).
Số đo mỗi lần chạy ghi vào lakehouse.ops.pipeline_task_runs / dbt_node_results / storage_stats → dùng cho đánh giá hiệu năng.
Tài liệu: docs/AIRFLOW_PIPELINE.md
"""
from __future__ import annotations

import json
import os
from datetime import date, timedelta
from pathlib import Path

import pendulum
from airflow.decorators import dag, task
from airflow.exceptions import AirflowSkipException
from airflow.models.param import Param
from airflow.operators.bash import BashOperator

from lakehouse_common import run_in_container, run_trino, sql_str

SPARK_CONTAINER = os.getenv("SPARK_CONTAINER", "spark-master")
SPARK_SUBMIT = "/opt/spark/bin/spark-submit"
DATASET_DIR = Path(os.getenv("DATASET_DIR", "/opt/airflow/dataset"))
DBT_DIR = Path(os.getenv("DBT_PROJECT_DIR", "/opt/airflow/dbt"))
DBT_BIN = os.getenv("DBT_BIN", "/home/airflow/dbt-venv/bin/dbt")
# dbt chạy từ Airflow ghi target/ và log vào thư mục riêng của Airflow: thư mục dbt/target, dbt/logs có thể do container
# dbt (chạy tay, user root) tạo ra → user airflow (uid 50000) không ghi được → "Permission denied: dbt/logs/dbt.log"
DBT_RUN_DIR = Path(os.getenv("DBT_RUN_DIR", "/opt/airflow/logs/dbt"))
LAKEHOUSE_BUCKET = os.getenv("LAKEHOUSE_BUCKET", "lakehouse")
# Kết quả dbt của từng lần gọi (dbt ghi đè run_results.json nên mỗi task dùng 1 thư mục target riêng)
DBT_TARGETS = {"dbt_build": DBT_RUN_DIR / "target", "dbt_forecast": DBT_RUN_DIR / "target_forecast"}
DBT_ENV = {"DBT_PROFILES_DIR": str(DBT_DIR),
           "DBT_LOG_PATH": str(DBT_RUN_DIR),
           "DBT_TRINO_HOST": os.getenv("DBT_TRINO_HOST", "trino"),
           "DBT_TRINO_PORT": os.getenv("DBT_TRINO_PORT", "8080")}
LANDING_BUCKET = os.getenv("LANDING_BUCKET", "landing")

# Danh sách entity dự phòng khi không đọc được summary.json
DEFAULT_ENTITIES = [
    "manual/category", "manual/gift_list", "manual/lead_time", "manual/product_category", "manual/purchase_orders",
    "manual/shop", "manual/shopee_listing_map", "nhanh/brands", "nhanh/categories", "nhanh/combos", "nhanh/depots",
    "nhanh/inventory", "nhanh/inventory_bills", "nhanh/inventory_bills_deleted", "nhanh/orders", "nhanh/orders_deleted",
    "nhanh/products", "shopee/ads_campaign_daily", "shopee/ads_daily_summary", "shopee/product_performance",
    "shopee/reviews",
]


def _summary() -> dict:
    path = DATASET_DIR / "_reference" / "summary.json"
    return json.loads(path.read_text(encoding="utf-8")) if path.exists() else {}


def _spark_job(script: str, *args: str) -> None:
    run_in_container(SPARK_CONTAINER, [SPARK_SUBMIT, f"/opt/spark/jobs/{script}", *args])


@dag(
    dag_id="lakehouse_pipeline",
    description="Landing → Bronze → Silver → dbt (Gold) → số đo vận hành → dashboard",
    start_date=pendulum.datetime(2026, 12, 1, tz="Asia/Ho_Chi_Minh"),
    schedule="0 6 * * *",          # 6 giờ sáng mỗi ngày (DAG mới tạo ở trạng thái tạm dừng)
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=1)},
    params={
        "mode": Param("incremental", enum=["incremental", "full"], description="incremental | full"),
        "reload_landing": Param(False, type="boolean", description="Đẩy lại dataset lên landing trước"),
        "bronze_days": Param(3, type="integer", minimum=1, description="Số ngày cuối nạp lại Bronze (incremental)"),
        # type ["null", "string"]: cho phép để trống trên form Trigger (type="string" + "" bị form coi là ô bắt buộc)
        "end_date": Param(None, type=["null", "string"], description="Ngày dữ liệu cuối YYYY-MM-DD, trống = theo dataset"),
    },
    tags=["tlcn", "pipeline"],
    doc_md=__doc__,
)
def lakehouse_pipeline():

    # ------------------------------------------------------------------ 0. hạ tầng
    @task
    def check_infra() -> dict:
        """Spark có worker, Trino sẵn sàng, Docker socket gọi được container spark-master."""
        import docker
        import requests

        info = requests.get(os.getenv("SPARK_MASTER_UI", "http://spark-master:8080") + "/json/", timeout=30).json()
        if info.get("aliveworkers", 0) < 1:
            raise RuntimeError("Spark master không có worker nào sống")
        run_trino("SELECT 1")
        state = docker.from_env().containers.get(SPARK_CONTAINER).status
        if state != "running":
            raise RuntimeError(f"Container {SPARK_CONTAINER} đang ở trạng thái {state}")
        return {"spark_workers": info["aliveworkers"], "spark_container": state}

    @task
    def resolve_window(params=None) -> dict:
        """Xác định khoảng ngày cho Bronze từ tham số + summary.json của dataset."""
        summary = _summary()
        end = params["end_date"] or (summary.get("range") or [None, None])[1]
        if params["mode"] == "full" or not end:
            window = {"mode": params["mode"], "start": None, "end": None}
        else:
            end_d = date.fromisoformat(end)
            window = {"mode": "incremental",
                      "start": (end_d - timedelta(days=params["bronze_days"] - 1)).isoformat(),
                      "end": end_d.isoformat()}
        print(f"Cửa sổ chạy: {window}")
        return window

    # ------------------------------------------------------------------ 1. landing
    landing = BashOperator(
        task_id="landing_replay",
        bash_command=(
            "{% if not params.reload_landing %}echo 'reload_landing = false → bỏ qua'; exit 99{% endif %}\n"
            "python /opt/airflow/pipelines/ingest/replay_landing.py --dataset /opt/airflow/dataset "
            "--endpoint http://minio:9000 --workers 8"
        ),
        env={"MINIO_ROOT_USER": os.getenv("AWS_ACCESS_KEY_ID", ""),
             "MINIO_ROOT_PASSWORD": os.getenv("AWS_SECRET_ACCESS_KEY", ""),
             "LANDING_BUCKET": LANDING_BUCKET},
        append_env=True,
        skip_on_exit_code=99,       # mã 99 = bỏ qua (không phải lỗi)
    )

    # ------------------------------------------------------------------ 2. bronze
    @task(trigger_rule="none_failed")      # landing bị bỏ qua (skipped) vẫn chạy tiếp
    def list_entities() -> list[str]:
        tables = sorted((_summary().get("tables") or {}).keys())
        return tables or DEFAULT_ENTITIES

    @task(max_active_tis_per_dagrun=1, trigger_rule="none_failed")
    def bronze(entity: str, window: dict) -> str:
        """Nạp 1 entity Landing → Bronze (job bronze_ingest.py, ghi đè theo partition ngày)."""
        source, name = entity.split("/", 1)
        args = ["--source", source, "--entity", name]
        if window["start"]:
            args += ["--start", window["start"], "--end", window["end"]]
        _spark_job("bronze_ingest.py", *args)
        return entity

    # ------------------------------------------------------------------ 3. silver
    @task
    def silver_catalog() -> None:
        _spark_job("silver_catalog.py")

    @task
    def silver_orders(window: dict) -> None:
        _spark_job("silver_orders.py", *(["--full"] if window["mode"] == "full" else []))

    @task
    def silver_inventory(window: dict) -> None:
        _spark_job("silver_inventory.py", *(["--full"] if window["mode"] == "full" else []))

    @task
    def silver_shopee() -> None:
        _spark_job("silver_shopee.py")

    # ------------------------------------------------------------------ 4. dbt
    dbt_build = BashOperator(
        task_id="dbt_build",
        # tag:forecast + source:ml chạy sau khi có kết quả dự báo (task dbt_forecast)
        bash_command=f"cd {DBT_DIR} && {DBT_BIN} build --exclude source:airflow_smoke source:ml tag:forecast",
        env={**DBT_ENV, "DBT_TARGET_PATH": str(DBT_TARGETS["dbt_build"])},
        append_env=True,
        retries=0,                  # test lỗi là lỗi dữ liệu, chạy lại không giúp gì
    )

    # ------------------------------------------------------------------ 4b. dự báo nhu cầu + mart dự báo
    ml_forecast = BashOperator(
        task_id="ml_forecast",
        bash_command="python /opt/airflow/scripts/ml_forecast.py --trino http://trino:8080",
        env={"GOLD_SCHEMA": os.getenv("GOLD_SCHEMA", "dbt_dev_gold")},
        append_env=True,
        retries=0,
    )

    dbt_forecast = BashOperator(
        task_id="dbt_forecast",
        bash_command=f"cd {DBT_DIR} && {DBT_BIN} build --select tag:forecast source:ml",
        env={**DBT_ENV, "DBT_TARGET_PATH": str(DBT_TARGETS["dbt_forecast"])},
        append_env=True,
        retries=0,
    )

    # ------------------------------------------------------------------ 4b'. 8 bài toán học máy khác (M1–M5, M7–M9)
    ml_models = BashOperator(
        task_id="ml_models",
        bash_command="python /opt/airflow/scripts/ml_models.py --trino http://trino:8080 --tasks all",
        env={"GOLD_SCHEMA": os.getenv("GOLD_SCHEMA", "dbt_dev_gold")},
        append_env=True,
        execution_timeout=timedelta(minutes=40),
    )

    # ------------------------------------------------------------------ 4c. xuất Parquet cho Power BI
    export_powerbi = BashOperator(
        task_id="export_powerbi",
        bash_command="python /opt/airflow/scripts/export_powerbi.py --trino http://trino:8080 "
                     "--out /opt/airflow/exports/gold",
        env={"GOLD_SCHEMA": os.getenv("GOLD_SCHEMA", "dbt_dev_gold")},
        append_env=True,
    )

    # ------------------------------------------------------------------ 5. số đo vận hành
    @task(trigger_rule="all_done")
    def record_run_stats(params=None, **context) -> dict:
        """Ghi thời gian từng task, kết quả từng nút dbt và dung lượng từng tầng vào lakehouse.ops.*"""
        import boto3
        from botocore.config import Config

        dag_run = context["dag_run"]
        run_id = dag_run.run_id
        mode = params["mode"]
        run_trino("CREATE SCHEMA IF NOT EXISTS lakehouse.ops")
        run_trino("""CREATE TABLE IF NOT EXISTS lakehouse.ops.pipeline_task_runs (
            run_id VARCHAR, mode VARCHAR, run_start TIMESTAMP(6) WITH TIME ZONE, task_id VARCHAR, map_index INTEGER,
            state VARCHAR, started_at TIMESTAMP(6) WITH TIME ZONE, ended_at TIMESTAMP(6) WITH TIME ZONE,
            duration_s DOUBLE)""")
        run_trino("""CREATE TABLE IF NOT EXISTS lakehouse.ops.dbt_node_results (
            run_id VARCHAR, unique_id VARCHAR, resource_type VARCHAR, status VARCHAR, execution_time_s DOUBLE,
            failures INTEGER, rows_affected BIGINT, recorded_at TIMESTAMP(6) WITH TIME ZONE)""")
        run_trino("""CREATE TABLE IF NOT EXISTS lakehouse.ops.storage_stats (
            run_id VARCHAR, bucket VARCHAR, layer VARCHAR, objects BIGINT, total_bytes BIGINT, data_bytes BIGINT,
            recorded_at TIMESTAMP(6) WITH TIME ZONE)""")

        def ts(v):
            return "NULL" if v is None else f"from_iso8601_timestamp({sql_str(v.isoformat())})"

        # (a) thời gian từng task của lần chạy này — đọc lại từ metadata DB để có start/end mới nhất
        from airflow.models import TaskInstance
        from airflow.utils.session import create_session

        with create_session() as session:
            tis = session.query(TaskInstance).filter(TaskInstance.dag_id == dag_run.dag_id,
                                                     TaskInstance.run_id == run_id).all()
            session.expunge_all()
        rows = []
        for ti in tis:
            if ti.task_id == "record_run_stats" or ti.task_id.startswith("build_dashboard"):
                continue
            dur = ti.duration
            if dur is None and ti.start_date and ti.end_date:
                dur = (ti.end_date - ti.start_date).total_seconds()
            rows.append(f"({sql_str(run_id)}, {sql_str(mode)}, {ts(dag_run.start_date)}, {sql_str(ti.task_id)}, "
                        f"{ti.map_index}, {sql_str(ti.state)}, {ts(ti.start_date)}, {ts(ti.end_date)}, "
                        f"{'NULL' if dur is None else float(dur)})")
        if rows:
            run_trino(f"DELETE FROM lakehouse.ops.pipeline_task_runs WHERE run_id = {sql_str(run_id)}")
            run_trino("INSERT INTO lakehouse.ops.pipeline_task_runs VALUES " + ", ".join(rows))

        # (b) kết quả từng nút dbt (model / test / seed) từ run_results.json của 2 lần gọi dbt
        dbt_summary = {}
        vals = []
        for dbt_task, target in DBT_TARGETS.items():
            rr = target / "run_results.json"
            ti_dbt = dag_run.get_task_instance(dbt_task)
            if not rr.exists() or ti_dbt is None or ti_dbt.state not in ("success", "failed"):
                continue
            for r in json.loads(rr.read_text(encoding="utf-8"))["results"]:
                uid = r["unique_id"]
                rtype = uid.split(".", 1)[0]
                aff = (r.get("adapter_response") or {}).get("rows_affected")
                vals.append(f"({sql_str(run_id)}, {sql_str(uid)}, {sql_str(rtype)}, {sql_str(r['status'])}, "
                            f"{float(r.get('execution_time') or 0)}, {int(r.get('failures') or 0)}, "
                            f"{'NULL' if aff is None else int(aff)}, current_timestamp)")
                dbt_summary[r["status"]] = dbt_summary.get(r["status"], 0) + 1
        if vals:
            run_trino(f"DELETE FROM lakehouse.ops.dbt_node_results WHERE run_id = {sql_str(run_id)}")
            for i in range(0, len(vals), 200):
                run_trino("INSERT INTO lakehouse.ops.dbt_node_results VALUES " + ", ".join(vals[i:i + 200]))

        # (c) dung lượng lưu trữ theo tầng (thư mục cấp 1 của bucket = namespace Iceberg)
        s3 = boto3.client("s3", endpoint_url=os.getenv("MINIO_ENDPOINT", "http://minio:9000"),
                          config=Config(s3={"addressing_style": "path"}))
        stats: dict[tuple, list] = {}
        for bucket in (LANDING_BUCKET, LAKEHOUSE_BUCKET):
            for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket):
                for obj in page.get("Contents", []):
                    layer = "landing" if bucket == LANDING_BUCKET else obj["Key"].split("/", 1)[0]
                    s = stats.setdefault((bucket, layer), [0, 0, 0])
                    s[0] += 1
                    s[1] += obj["Size"]
                    if obj["Key"].endswith(".parquet") or bucket == LANDING_BUCKET:
                        s[2] += obj["Size"]
        vals = [f"({sql_str(run_id)}, {sql_str(b)}, {sql_str(l)}, {n}, {t}, {d}, current_timestamp)"
                for (b, l), (n, t, d) in sorted(stats.items())]
        run_trino(f"DELETE FROM lakehouse.ops.storage_stats WHERE run_id = {sql_str(run_id)}")
        run_trino("INSERT INTO lakehouse.ops.storage_stats VALUES " + ", ".join(vals))

        out = {"tasks": len(rows), "dbt": dbt_summary,
               "storage_mb": {l: round(t / 1024 / 1024, 1) for (_, l), (_, t, _) in stats.items()}}
        print(json.dumps(out, ensure_ascii=False, indent=2))
        return out

    # ------------------------------------------------------------------ 6. dashboard
    build_dashboard = BashOperator(
        task_id="build_dashboard",
        bash_command="python /opt/airflow/scripts/build_dashboard.py --trino http://trino:8080 "
                     "--out /opt/airflow/dashboard/index.html",
        retries=0,
    )

    # ------------------------------------------------------------------ thứ tự
    infra = check_infra()
    window = resolve_window()
    entities = list_entities()
    infra >> window >> landing >> entities
    bronze_done = bronze.partial(window=window).expand(entity=entities)

    cat = silver_catalog()
    orders = silver_orders(window)
    inv = silver_inventory(window)
    shp = silver_shopee()
    bronze_done >> cat >> orders >> inv >> shp >> dbt_build

    dbt_build >> ml_forecast >> dbt_forecast >> ml_models >> export_powerbi

    stats = record_run_stats()
    export_powerbi >> stats
    stats >> build_dashboard


lakehouse_pipeline()
