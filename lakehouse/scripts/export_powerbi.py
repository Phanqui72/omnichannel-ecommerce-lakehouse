"""
export_powerbi.py — Xuất các bảng Gold (và kết quả dự báo) ra file Parquet cho Power BI đọc.

Vì sao xuất file mà không cho Power BI nối thẳng Trino?
  Power BI Desktop chỉ nối được Trino qua driver ODBC bên thứ ba (phải cài, cấu hình DSN trên từng máy).
  File Parquet đọc được ngay bằng connector có sẵn (Parquet.Document), giữ đúng kiểu dữ liệu, nén tốt, và
  "chốt" số liệu theo từng lần chạy DAG: Power BI bấm Refresh là lấy bản mới nhất.

Mỗi bảng → <out>/<tên>.parquet (ghi file tạm rồi đổi tên: Power BI đang mở cũng không đọc phải file dở dang).
Kèm <out>/_manifest.json: thời điểm xuất, ngày dữ liệu cuối, số dòng từng bảng.

Kiểu dữ liệu Trino → Parquet:
  varchar → string · integer/bigint → int64 · double/real → float64 · decimal → float64 (Power BI dùng số thập phân)
  boolean → bool · date → date32 · timestamp → timestamp[us] (UTC) · array/map/row → chuỗi JSON

Chạy (task export_powerbi của DAG lakehouse_pipeline):
    python /opt/airflow/scripts/export_powerbi.py --trino http://trino:8080 --out /opt/airflow/exports/gold
Chạy tay trên máy (cần pyarrow, requests):
    python scripts/export_powerbi.py --trino http://localhost:8090 --out exports/gold
Tài liệu: docs/POWERBI.md
"""
from __future__ import annotations

import argparse
import json
import os
import time
from datetime import date, datetime, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import requests

GOLD = os.getenv("GOLD_SCHEMA", "dbt_dev_gold")

# (tên file, câu truy vấn). Bảng nào chưa tồn tại (vd chưa chạy dự báo) thì bỏ qua và ghi vào manifest.
TABLES: list[tuple[str, str]] = [
    # --- dim
    ("dim_date", f"select * from {GOLD}.dim_date"),
    ("dim_channel", f"select * from {GOLD}.dim_channel"),
    ("dim_shop", f"select * from {GOLD}.dim_shop"),
    ("dim_depot", f"select * from {GOLD}.dim_depot"),
    ("dim_product", f"select * from {GOLD}.dim_product_current"),
    ("dim_shopee_item", f"select * from {GOLD}.dim_shopee_item"),
    # --- fact
    ("fct_orders", f"select * from {GOLD}.fct_orders"),
    ("fct_order_lines", f"""select order_line_id, order_id, product_id, created_date, channel_code, shop_code, depot_id,
        status_code, status_group, in_placed_revenue, in_net_revenue, is_deleted, is_wholesale, is_gift, is_from_combo,
        coalesce(combo_product_id, 0) as combo_key, quantity, revenue_amount, cost_amount, gross_profit
        from {GOLD}.fct_order_lines"""),
    ("fct_order_issues", f"select * from {GOLD}.fct_order_issues"),
    ("fct_inventory_movements", f"""select bill_line_id, bill_id, bill_date, bill_type, direction, bill_mode_group,
        bill_mode_name, bill_doc_group, bill_doc_group_name, is_opening_balance, depot_id, depot_group, related_depot_id,
        order_id, supplier_id, product_id, quantity, signed_quantity, unit_cost, movement_value
        from {GOLD}.fct_inventory_movements"""),
    ("fct_purchase_orders", f"select * from {GOLD}.fct_purchase_orders"),
    ("fct_shopee_ads_daily", f"select * from {GOLD}.fct_shopee_ads_daily"),
    ("fct_shopee_listing_daily", f"select * from {GOLD}.fct_shopee_listing_daily"),
    ("fct_reviews", f"select * from {GOLD}.fct_reviews"),
    ("fct_product_issues", f"select * from {GOLD}.fct_product_issues"),
    ("fct_product_changes", f"select * from {GOLD}.fct_product_changes"),
    ("fct_demand_daily", f"select * from {GOLD}.fct_demand_daily"),
    # --- mart
    ("mart_revenue_profit_monthly", f"select * from {GOLD}.mart_revenue_profit_monthly"),
    ("mart_product_lifecycle_monthly", f"select * from {GOLD}.mart_product_lifecycle_monthly"),
    ("mart_inventory_projection", f"select * from {GOLD}.mart_inventory_projection"),
    ("mart_inventory_projection_daily", f"select * from {GOLD}.mart_inventory_projection_daily"),
    ("mart_forecast_accuracy", f"select * from {GOLD}.mart_forecast_accuracy"),
    ("mart_product_scorecard", f"select * from {GOLD}.mart_product_scorecard"),
    # --- kết quả mô hình (schema ml do scripts/ml_forecast.py ghi)
    ("ml_forecast_backtest_daily", "select * from ml.forecast_backtest_daily"),
    ("ml_feature_importance", "select * from ml.feature_importance"),
    ("ml_model_runs", "select * from ml.model_runs"),
    # --- kết quả 8 bài toán học máy (scripts/ml_models.py) + chỉ số so sánh dự báo (M6)
    ("ml_model_metrics", "select * from ml.model_metrics"),
    ("ml_model_curves", "select * from ml.model_curves"),
    ("ml_model_feature_importance", "select * from ml.model_feature_importance"),
    ("ml_m1_risk_deciles", "select * from ml.m1_risk_deciles"),
    ("ml_m1_open_orders", "select * from ml.m1_open_orders"),
    ("ml_m2_cluster_profile", "select * from ml.m2_cluster_profile"),
    ("ml_m2_cluster_vs_rfm", "select * from ml.m2_cluster_vs_rfm"),
    ("ml_m3_score_summary", "select * from ml.m3_score_summary"),
    ("ml_m3_top_customers", "select * from ml.m3_top_customers"),
    ("ml_m4_top_terms", "select * from ml.m4_top_terms"),
    ("ml_m4_flagged_reviews", "select * from ml.m4_flagged_reviews"),
    ("ml_m5_rules", "select * from ml.m5_rules"),
    ("ml_m7_anomalies", "select * from ml.m7_anomalies"),
    ("ml_m8_centroids", "select * from ml.m8_centroids"),
    ("ml_m8_product_clusters", "select * from ml.m8_product_clusters"),
    ("ml_m9_item_reco", "select * from ml.m9_item_reco"),
    ("ml_m9_budget_curve", "select * from ml.m9_budget_curve"),
    # --- khách hàng / lãi lỗ (giai đoạn 9). Không xuất customer_key (mã băm) → chỉ customer_no.
    ("mart_customer_rfm", f"""select customer_no, first_order_date, last_order_date, cohort_month, first_channel_code,
        first_shop_code, channel_count, is_multi_channel, orders, is_repeat, revenue, gross_profit, avg_order_value,
        recency_days, r_score, f_score, m_score, rfm_code, segment from {GOLD}.mart_customer_rfm"""),
    ("mart_customer_cohort_monthly", f"select * from {GOLD}.mart_customer_cohort_monthly"),
    ("mart_pnl_steps", f"select * from {GOLD}.mart_pnl_steps"),
    # --- vận hành pipeline (lakehouse.ops do task record_run_stats ghi). Task record_run_stats chạy SAU export
    #     → trang "Sức khoẻ pipeline" thấy tới lần chạy TRƯỚC (lần đang chạy chưa ghi xong).
    ("ops_task_runs", """select run_id, mode, run_start, cast(run_start as date) as run_date, task_id, map_index, state,
        started_at, ended_at, duration_s,
        case when task_id in ('check_infra', 'resolve_window', 'list_entities', 'landing_replay') then '0. Chuẩn bị'
             when task_id = 'bronze' then '1. Bronze'
             when task_id like 'silver%' then '2. Silver'
             when task_id = 'dbt_build' then '3. Gold (dbt)'
             when task_id in ('ml_forecast', 'dbt_forecast') then '4. Dự báo (ML)'
             when task_id = 'export_powerbi' then '5. Xuất Power BI'
             else '6. Khác' end as stage
        from ops.pipeline_task_runs"""),
    ("ops_dbt_results", """select run_id, unique_id, resource_type, status, execution_time_s, failures, rows_affected,
        recorded_at, cast(recorded_at as date) as run_date,
        element_at(split(unique_id, '.'), 3) as node_name,
        case when resource_type = 'seed' then 'Seed'
             when element_at(split(unique_id, '.'), 3) like 'stg%' or unique_id like '%source_%' then 'Silver (source)'
             when element_at(split(unique_id, '.'), 3) like 'int%' or unique_id like '%_int_%' then 'Intermediate'
             else 'Gold' end as layer
        from ops.dbt_node_results"""),
    ("ops_storage", """select run_id, bucket, layer, objects, total_bytes, data_bytes, recorded_at,
        cast(recorded_at as date) as run_date
        from ops.storage_stats where layer not in ('claude_scratch', 'thunghiem', 'airflow_smoke')"""),
]

# Lược đồ được đếm dòng cho bảng "kiểm kê bảng" (ops_table_inventory) của trang Sức khoẻ pipeline
INVENTORY_SCHEMAS = {"bronze": "1. Bronze", "silver": "2. Silver", f"{GOLD.replace('_gold', '')}_intermediate": "3. Intermediate",
                     GOLD: "4. Gold", "ml": "5. ML"}


def trino_query(base: str, sql: str) -> tuple[list[dict], list[list]]:
    headers = {"X-Trino-User": "export_powerbi", "X-Trino-Catalog": "lakehouse"}
    r = requests.post(f"{base}/v1/statement", data=sql.encode("utf-8"), headers=headers, timeout=120)
    r.raise_for_status()
    payload, cols, rows = r.json(), None, []
    while True:
        if "error" in payload:
            raise RuntimeError(payload["error"].get("message", "Trino lỗi"))
        if payload.get("columns") and cols is None:
            cols = payload["columns"]
        rows.extend(payload.get("data", []))
        nxt = payload.get("nextUri")
        if not nxt:
            return cols or [], rows
        payload = requests.get(nxt, headers=headers, timeout=120).json()


def to_arrow(col: dict, values: list) -> tuple[pa.DataType, pa.Array]:
    t = col["type"].lower()
    if t.startswith("varchar") or t.startswith("char"):
        return pa.string(), pa.array(values, pa.string())
    if t in ("bigint", "integer", "smallint", "tinyint"):
        return pa.int64(), pa.array(values, pa.int64())
    if t in ("double", "real") or t.startswith("decimal"):
        return pa.float64(), pa.array([None if v is None else float(v) for v in values], pa.float64())
    if t == "boolean":
        return pa.bool_(), pa.array(values, pa.bool_())
    if t == "date":
        return pa.date32(), pa.array([None if v is None else date.fromisoformat(v) for v in values], pa.date32())
    if t.startswith("timestamp"):
        def ts(v):
            if v is None:
                return None
            parts = v.split(" ")           # "2026-11-09 08:15:00.000 Asia/Ho_Chi_Minh" → bỏ tên múi giờ
            return datetime.fromisoformat(" ".join(parts[:2]))
        return pa.timestamp("us"), pa.array([ts(v) for v in values], pa.timestamp("us"))
    return pa.string(), pa.array([None if v is None else json.dumps(v, ensure_ascii=False) for v in values], pa.string())


def export(base: str, name: str, sql: str, out: Path) -> int:
    cols, rows = trino_query(base, sql)
    fields, arrays = [], []
    for i, c in enumerate(cols):
        typ, arr = to_arrow(c, [r[i] for r in rows])
        fields.append(pa.field(c["name"], typ))
        arrays.append(arr)
    table = pa.Table.from_arrays(arrays, schema=pa.schema(fields))
    tmp = out / f".{name}.parquet.tmp"
    pq.write_table(table, tmp, compression="zstd")
    os.replace(tmp, out / f"{name}.parquet")
    return len(rows)


def export_table_inventory(base: str, out: Path) -> int:
    """Đếm số dòng từng bảng ở các tầng (count(*) trên Iceberg đọc từ metadata nên nhanh) → ops_table_inventory."""
    recs = []
    for schema, layer in INVENTORY_SCHEMAS.items():
        try:
            _, tbls = trino_query(base, f"select table_name from lakehouse.information_schema.tables "
                                        f"where table_schema = '{schema}' and table_type = 'BASE TABLE'")
        except RuntimeError:
            continue
        for (t,) in tbls:
            try:
                n = trino_query(base, f'select count(*) from lakehouse.{schema}."{t}"')[1][0][0]
            except RuntimeError:
                n = None
            recs.append((layer, schema, t, n))
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    table = pa.table({"layer": [r[0] for r in recs], "schema_name": [r[1] for r in recs],
                      "table_name": [r[2] for r in recs], "row_count": pa.array([r[3] for r in recs], pa.int64()),
                      "counted_at": pa.array([now] * len(recs), pa.timestamp("us"))})
    tmp = out / ".ops_table_inventory.parquet.tmp"
    pq.write_table(table, tmp, compression="zstd")
    os.replace(tmp, out / "ops_table_inventory.parquet")
    return len(recs)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--trino", default=os.getenv("TRINO_URI", "http://trino:8080"))
    ap.add_argument("--out", default="/opt/airflow/exports/gold")
    args = ap.parse_args()
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)

    manifest = {"exported_at": datetime.now(timezone.utc).isoformat(timespec="seconds"), "gold_schema": GOLD,
                "tables": {}, "skipped": {}}
    t_all = time.time()
    for name, sql in TABLES:
        t0 = time.time()
        try:
            n = export(args.trino, name, sql, out)
        except RuntimeError as e:          # bảng chưa có (vd chưa chạy ml_forecast) → bỏ qua, không làm hỏng cả bước
            manifest["skipped"][name] = str(e)[:300]
            print(f"  BỎ QUA {name}: {str(e)[:160]}")
            continue
        size = (out / f"{name}.parquet").stat().st_size
        manifest["tables"][name] = {"rows": n, "bytes": size, "seconds": round(time.time() - t0, 1)}
        print(f"  {name:34s} {n:>9,} dòng  {size / 1024:>8.0f} KB  {time.time() - t0:5.1f} giây")
    t0 = time.time()
    try:
        n = export_table_inventory(args.trino, out)
        manifest["tables"]["ops_table_inventory"] = {"rows": n, "bytes": (out / "ops_table_inventory.parquet").stat().st_size,
                                                     "seconds": round(time.time() - t0, 1)}
        print(f"  {'ops_table_inventory':34s} {n:>9,} bảng      {time.time() - t0:5.1f} giây")
    except Exception as e:  # noqa: BLE001
        manifest["skipped"]["ops_table_inventory"] = str(e)[:300]
    try:
        manifest["data_as_of"] = trino_query(args.trino, f"select cast(max(date_day) as varchar) from {GOLD}.fct_demand_daily")[1][0][0]
    except Exception:  # noqa: BLE001
        manifest["data_as_of"] = None
    (out / "_manifest.json").write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"Xuất {len(manifest['tables'])} bảng ({len(manifest['skipped'])} bỏ qua) vào {out} "
          f"trong {time.time() - t_all:.1f} giây")
    if not manifest["tables"]:
        raise SystemExit("Không xuất được bảng nào")


if __name__ == "__main__":
    main()
