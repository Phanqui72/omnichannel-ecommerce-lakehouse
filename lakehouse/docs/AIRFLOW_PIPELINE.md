# Airflow — DAG `lakehouse_pipeline` (giai đoạn 6) và dashboard (giai đoạn 7)

Cập nhật: 07/12/2026 (thêm dự báo nhu cầu và xuất Parquet cho Power BI — giai đoạn 8).

## 1. Mục tiêu

Chạy **toàn bộ** pipeline bằng một DAG duy nhất, theo đúng thứ tự, dừng khi dữ liệu sai, và ghi lại số đo của mỗi lần chạy:

```
check_infra ─► resolve_window ─► landing_replay* ─► list_entities ─► bronze ×21 (lần lượt)
   ─► silver_catalog ─► silver_orders ─► silver_inventory ─► silver_shopee
   ─► dbt_build (seed + test Silver/seed + int_* + Gold, TRỪ tag forecast)
   ─► ml_forecast (scripts/ml_forecast.py: tb10 / tv10 / Gradient Boosting + backtest → lakehouse.ml.*)
   ─► dbt_forecast (dbt build --select tag:forecast source:ml: dự phóng tồn, độ chính xác, đề xuất SP)
   ─► export_powerbi (scripts/export_powerbi.py → exports/gold/*.parquet)
   ─► record_run_stats (luôn chạy) ─► build_dashboard
* chỉ chạy khi reload_landing = true, nếu không thì được đánh dấu skipped
```

## 2. Các file

| File | Ý nghĩa |
|---|---|
| `docker/airflow/Dockerfile` | Image `tlcn/airflow:2.10.3-dbt`: Airflow 2.10.3 + `docker` (Python SDK) + dbt-core / dbt-trino trong venv riêng `/home/airflow/dbt-venv` (không đụng thư viện của Airflow) |
| `docker-compose.yml` (khối `x-airflow-common`, `x-airflow-env`) | Dùng image tự build; mount thêm `dbt/`, `pipelines/`, `scripts/`, `dashboard/`, `../dataset` và Docker socket; thêm biến `DBT_TRINO_HOST`, `DBT_TRINO_PORT`, `DBT_PROFILES_DIR`, `SPARK_CONTAINER` |
| `airflow/dags/lakehouse_pipeline.py` | DAG chính |
| `airflow/dags/lakehouse_common.py` | `run_in_container()` (chạy `spark-submit` trong `spark-master`, lọc log INFO/WARN, báo lỗi theo mã thoát), `run_trino()`, `sql_str()` |
| `scripts/build_dashboard.py` | Sinh `dashboard/index.html` từ các mart Gold (mục 6) |
| `scripts/ml_forecast.py` | Dự báo nhu cầu 3 phương pháp + backtest → `lakehouse.ml.*` (docs/DU_BAO_NHU_CAU.md) |
| `scripts/export_powerbi.py` | Xuất Gold → `exports/gold/*.parquet` cho Power BI (docs/POWERBI.md) |
| `dashboard/` | Nơi chứa dashboard sinh ra (file `.html` không commit, xem `.gitignore`) |

## 3. Thiết kế

| Quyết định | Lý do |
|---|---|
| Airflow gọi Spark bằng `docker exec spark-master spark-submit …` qua Docker socket | Spark standalone không hỗ trợ chế độ cluster cho job Python. Nếu cài cùng phiên bản Spark/Java vào Airflow thì image rất nặng và dễ lệch phiên bản. Dùng `spark-master` có sẵn (đã có jar Iceberg, cấu hình catalog) thì job chạy y hệt khi chạy tay |
| dbt cài **trong** image Airflow (venv riêng) | `dbt build` cần đọc / ghi thư mục `dbt/` (target, logs) và trả mã thoát cho Airflow, nên chạy trực tiếp trong Airflow là đơn giản nhất |
| Các job Spark chạy **lần lượt** (`max_active_tis_per_dagrun=1` cho Bronze) | Cụm chỉ có 1 worker (2 core, 3 GB); chạy song song sẽ hết RAM như đã gặp ở giai đoạn Bronze |
| Hai chế độ `incremental` / `full` | Hằng ngày chỉ cần nạp lại vài ngày cuối; `full` dùng khi đổi logic hoặc nạp lại dữ liệu |
| `dbt_build` không thử lại (`retries=0`) | Test lỗi là lỗi dữ liệu, chạy lại cũng không khác |
| dbt chạy 2 lần: `dbt_build` (trừ `tag:forecast`, `source:ml`) và `dbt_forecast` | Các mart dự báo đọc bảng `lakehouse.ml.*` do `ml_forecast` ghi, nên phải chạy SAU bước dự báo. Mỗi lần dùng thư mục target riêng (`target`, `target_forecast`) để `record_run_stats` đọc đủ `run_results.json` của cả hai |
| Dự báo chạy bằng Python (scikit-learn) trong Airflow, không dùng Spark MLlib | Dữ liệu SKU × ngày chỉ ~180 nghìn dòng; pandas + scikit-learn học ~1 triệu dòng đặc trưng trong < 1 phút, đơn giản hơn và không phải cài numpy vào image Spark |
| `record_run_stats` có `trigger_rule="all_done"` | Lần chạy **lỗi** vẫn được ghi số đo, để biết lỗi ở bước nào và sau bao lâu |
| Docker socket được mount vào Airflow | ⚠ Airflow có quyền điều khiển Docker trên máy. Chấp nhận được cho môi trường học tập chạy cục bộ; môi trường thật nên dùng `SparkSubmitOperator` tới cụm Spark riêng hoặc Kubernetes |

## 4. Tham số khi chạy

Trên Airflow UI (http://localhost:8088) → DAG `lakehouse_pipeline` → **Trigger DAG w/ config**:

| Tham số | Mặc định | Ý nghĩa |
|---|---|---|
| `mode` | `incremental` | `incremental`: Bronze nạp lại `bronze_days` ngày cuối, Silver chạy cửa sổ mặc định (đơn 14 ngày, tồn kho 7 ngày). `full`: Bronze nạp lại mọi ngày, Silver `--full` |
| `reload_landing` | `false` | `true` = đẩy lại toàn bộ dataset lên bucket `landing` trước (ghi đè, không tạo trùng) |
| `bronze_days` | `3` | Số ngày cuối nạp lại Bronze ở chế độ incremental |
| `end_date` | trống | Ngày dữ liệu cuối; trống = ngày cuối của dataset (`_reference/summary.json`) |

Lịch: `0 6 * * *` (6 giờ sáng mỗi ngày). DAG mới tạo ở trạng thái **tạm dừng**; bật công tắc trên UI nếu muốn chạy theo lịch.

## 4b. Task học máy (giai đoạn 8–10)

`dbt_build → ml_forecast → dbt_forecast → ml_models → export_powerbi → record_run_stats → build_dashboard`

- **`ml_forecast`** (`scripts/ml_forecast.py`): M6, dự báo nhu cầu 6 phương pháp + backtest, khoảng 4–5 phút.
- **`ml_models`** (`scripts/ml_models.py --tasks all`): 8 bài toán M1–M5, M7–M9, khoảng 2 phút. Một bài toán lỗi không làm dừng các bài toán khác, nhưng task báo lỗi ở cuối.
- **Chạy riêng phần học máy** (không cần chạy lại Bronze / Silver), trong tab Exec của container `airflow-scheduler`, thư mục `/opt/airflow/scripts`:
  - `bash runmlbg`: chạy nền toàn bộ;
  - `bash runmlnext`: chạy các bài toán ghi trong `exports/mllogs/tasks.txt`.
  - Tên script không có dấu chấm / gạch dưới vì tab Exec của Docker Desktop gõ ký tự đặc biệt qua clipboard, dễ lỗi.

Chi tiết: `docs/ML_MO_HINH.md`.

## 5. Số đo vận hành (`lakehouse.ops.*`)

| Bảng | 1 dòng = | Dùng cho |
|---|---|---|
| `ops.pipeline_task_runs` | task (mỗi entity Bronze là 1 dòng) × lần chạy | Thời gian từng bước, bước nào lỗi |
| `ops.dbt_node_results` | nút dbt (seed / model / test) × lần chạy | Model nào chậm, test nào WARN / lỗi, số dòng ghi |
| `ops.storage_stats` | tầng (thư mục cấp 1 của bucket) × lần chạy | Dung lượng landing / bronze / silver / dbt_dev_* (gồm cả snapshot cũ của Iceberg) |

```sql
-- thời gian từng tầng của các lần chạy
SELECT run_id, mode,
       sum(CASE WHEN task_id = 'bronze' THEN duration_s END) / 60       AS bronze_phut,
       sum(CASE WHEN task_id LIKE 'silver_%' THEN duration_s END) / 60  AS silver_phut,
       sum(CASE WHEN task_id = 'dbt_build' THEN duration_s END) / 60    AS dbt_phut
FROM lakehouse.ops.pipeline_task_runs GROUP BY 1, 2 ORDER BY 1 DESC;

-- 10 model dbt chậm nhất lần chạy gần nhất
SELECT unique_id, execution_time_s, rows_affected FROM lakehouse.ops.dbt_node_results
WHERE resource_type = 'model' ORDER BY recorded_at DESC, execution_time_s DESC LIMIT 10;
```

## 6. Dashboard (giai đoạn 7)

`scripts/build_dashboard.py` truy vấn các mart Gold qua Trino và sinh **một file HTML tự chứa**: không cần internet, không cần cài gì, mở bằng trình duyệt là xem được. Script chỉ dùng thư viện chuẩn Python. Task `build_dashboard` chạy script này cuối mỗi lần chạy DAG, nên dashboard luôn khớp với dữ liệu mới nhất.

| Khối | Nguồn |
|---|---|
| 4 chỉ số tháng đã chốt gần nhất: doanh thu (so với tháng trước), lợi nhuận đóng góp, đơn / khách mới, SKU cần xả | `mart_revenue_profit_monthly`, `mart_inventory_health` |
| Doanh thu chốt theo tháng × kênh; biên lợi nhuận đóng góp 6 tháng | `mart_revenue_profit_monthly` |
| Thác lợi nhuận tháng chốt gần nhất (có đánh dấu chi phí giả định) | `mart_revenue_profit_monthly` |
| Doanh số 60 ngày gần nhất, đánh dấu ngày đôi | `mart_sales_daily` |
| Hành động tồn kho, top SKU cần xả / cần nhập | `mart_inventory_health` |
| ROAS theo shop × tháng (vạch hoà vốn = 1), theo loại quảng cáo | `mart_shopee_ads_monthly` |
| Thời gian các lần chạy pipeline, kết quả dbt, dung lượng từng tầng | `lakehouse.ops.*` (hiện khi đã chạy DAG ít nhất 1 lần) |

Chạy tay trên máy (không cần Airflow):

```bash
cd /d/TLCN/lakehouse
python scripts/build_dashboard.py --trino http://localhost:8090 --out dashboard/index.html
# rồi mở dashboard/index.html bằng trình duyệt
```

Grafana (http://localhost:3000) vẫn giữ vai trò giám sát hạ tầng (Prometheus: Spark, MinIO, Airflow).

## 7. Cài đặt và chạy lần đầu

```bash
cd /d/TLCN/lakehouse
docker compose build airflow-init airflow-webserver airflow-scheduler   # build image tlcn/airflow:2.10.3-dbt (~3–5 phút lần đầu)
docker compose up -d                                                    # tạo lại 3 container Airflow với image mới
docker compose exec airflow-scheduler /home/airflow/dbt-venv/bin/dbt --version        # kiểm tra dbt trong Airflow
docker compose exec airflow-scheduler python -c "import docker; print(docker.from_env().containers.get('spark-master').status)"
```

Lệnh cuối phải in `running`. Nếu báo `Permission denied` trên `/var/run/docker.sock`: user Airflow (uid 50000, nhóm 0) chưa có quyền với socket → xem mục 8.

Sau đó trên Airflow UI: bật (unpause) DAG `lakehouse_pipeline` → **Trigger DAG w/ config**.
- Lần đầu nên chạy `{"mode": "full"}` để có số đo đầy đủ của cả pipeline cho phần đánh giá hiệu năng.
- Sau đó chạy thêm `{"mode": "incremental"}` để so sánh.

## 8. Sự cố thường gặp

| Hiện tượng | Cách xử lý |
|---|---|
| `PermissionError ... docker.sock` ở task `check_infra` | Thêm `group_add: ["0"]` hoặc tạm thời `user: "0:0"` cho 3 service Airflow. Docker Desktop trên Windows thường không gặp lỗi này |
| `dbt_build` lỗi `Permission denied: '/opt/airflow/dbt/logs/dbt.log'` (đã gặp ở lần chạy đầu) | Thư mục `dbt/logs`, `dbt/target` do container dbt (user root) tạo khi chạy tay, nên user `airflow` không ghi được. Đã sửa: khi chạy từ Airflow, dbt ghi vào `airflow/logs/dbt/` (biến `DBT_TARGET_PATH`, `DBT_LOG_PATH`) |
| `ml_forecast` lỗi `ModuleNotFoundError: sklearn` / `export_powerbi` lỗi `No module named pyarrow` | Image Airflow cũ → `docker compose build airflow-scheduler airflow-webserver airflow-init` rồi `docker compose up -d` (docs/POWERBI.md mục 6) |
| `dbt_forecast` lỗi `Table 'lakehouse.ml.demand_forecast' does not exist` | `ml_forecast` chưa chạy thành công lần nào — xem log task `ml_forecast` |
| `dbt: command not found` / `No such file .../dbt-venv` | Container còn dùng image cũ → `docker compose build airflow-scheduler` rồi `docker compose up -d` |
| Task Bronze / Silver lỗi `OutOfMemoryError` | Xem log task; chạy lại task đó (nút Clear). Cụm Spark chỉ có 3 GB |
| `landing_replay` lỗi không thấy dataset | Kiểm tra thư mục `D:\TLCN\dataset` (mount `../dataset` tính từ thư mục `lakehouse`) |
| Dashboard không có khối "Vận hành pipeline" | Chưa có bảng `lakehouse.ops.*` — chạy DAG ít nhất 1 lần |

## 9. Kiểm chứng trước khi bàn giao

DAG đã được kiểm bằng Airflow (DagBag) trên máy phát triển:
- Đọc được, không lỗi import, 12 task đúng thứ tự.
- Chạy `dag.test()` với Spark, Trino, Docker, MinIO giả lập ở cả hai chế độ:
  - `landing_replay` được bỏ qua mà các bước sau vẫn chạy;
  - incremental gọi Bronze với `--start 2026-11-07 --end 2026-11-09`, full không truyền ngày và thêm `--full` cho Silver;
  - `record_run_stats` tạo 3 bảng và ghi đúng 3 loại số đo.
- Câu `INSERT` sinh ra đã được thử trực tiếp trên Trino.
