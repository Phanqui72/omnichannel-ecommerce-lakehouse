"""
silver_inventory.py — Làm sạch tồn kho và phiếu kho Nhanh: Bronze → Silver.

Đọc : lakehouse.bronze.nhanh_inventory                (ảnh chụp tồn mỗi ngày, 1 dòng / SP, mảng depots bên trong)
      lakehouse.bronze.nhanh_inventory_bills          (dòng phiếu nhập/xuất/chuyển kho)
      lakehouse.bronze.nhanh_inventory_bills_deleted  (nhật ký xoá dòng phiếu)
Ghi : lakehouse.silver.stg_nhanh__inventory           1 dòng / SKU × kho × ngày
      lakehouse.silver.stg_nhanh__inventory_bills     1 dòng / dòng phiếu (kèm is_deleted)

Các bước làm sạch (chi tiết: docs/PIPELINE_BRONZE_SILVER.md mục 4):
  Tồn kho
    1. Parse JSON, tách mảng depots → mỗi kho một dòng (explode).
    2. Đặt tên theo quy ước: available_qty = "Có thể bán" (cột chính), remain_qty = "Tồn",
       reserved_qty = remain − available (đang giữ cho đơn), cùng holding/shipping/transferring/damaged.
    3. Bỏ trùng theo (ngày, SP, kho) nếu một ngày bị chụp 2 lần; gắn cờ is_negative_stock.
    4. Ghi theo partition ngày: chạy lại một khoảng ngày chỉ thay đúng các ngày đó (overwritePartitions).
  Phiếu kho
    5. Parse, đổi tên, ngày phiếu → DATE, signed_quantity (+ nhập / − xuất) để cộng dồn ra tồn.
    6. Gắn is_deleted từ nhật ký xoá (phiếu tạo nhầm vẫn nằm trong dữ liệu Nhanh).
    7. order_id = 0 → NULL (không liên quan đơn).
    8. Ghi lại toàn bộ bảng mỗi lần (≈ 262 nghìn dòng, nhanh và luôn đúng cờ xoá đến muộn).
  Kiểm tra
    9. Đối soát: tồn cuối của ngày mới nhất = Σ signed_quantity của các dòng phiếu chưa xoá (từng kho × SP).

Chạy:
  docker compose exec -T spark-master /opt/spark/bin/spark-submit /opt/spark/jobs/silver_inventory.py --full
  docker compose exec -T spark-master /opt/spark/bin/spark-submit /opt/spark/jobs/silver_inventory.py           # tồn: 7 ngày gần nhất
"""
import argparse
import time
from datetime import date, timedelta

from pyspark.sql import DataFrame, functions as F

from silver_common import (null_if, MONEY, SILVER, bronze, build_spark, cluster_by, ensure_namespace, js, latest_per_key,
                           replace_table, report, table_exists, with_retry)

T_INV = f"{SILVER}.stg_nhanh__inventory"
T_BILLS = f"{SILVER}.stg_nhanh__inventory_bills"
DEFAULT_LOOKBACK_DAYS = 7

INV_SCHEMA = """
  productId BIGINT,
  prices STRUCT<avgCost: DOUBLE>,
  inventory STRUCT<depots: ARRAY<STRUCT<id: BIGINT, remain: DOUBLE, available: DOUBLE, holding: DOUBLE,
                                         shipping: DOUBLE, transfering: DOUBLE, damaged: DOUBLE>>>
"""
BILL_SCHEMA = """
  id BIGINT, billId BIGINT, type INT, mode INT, date STRING, createdAt BIGINT, description STRING,
  reference STRUCT<orderId: BIGINT, requirementBillId: BIGINT>,
  depot STRUCT<id: BIGINT>, relatedDepot STRUCT<id: BIGINT>, supplier STRUCT<id: BIGINT>,
  product STRUCT<id: BIGINT, code: STRING, name: STRING>,
  quantity DOUBLE, avgCost DOUBLE, productPrice DOUBLE, discount DOUBLE
"""


def parse_args():
    p = argparse.ArgumentParser(description="Bronze tồn kho + phiếu kho → Silver")
    p.add_argument("--full", action="store_true", help="Tính lại toàn bộ tồn kho (lần đầu / đổi logic)")
    p.add_argument("--lookback-days", type=int, default=DEFAULT_LOOKBACK_DAYS)
    return p.parse_args()


# ----------------------------------------------------------------------------- tồn kho
def build_inventory(bronze_inv: DataFrame) -> DataFrame:
    p = bronze_inv.select(F.from_json("data", INV_SCHEMA).alias("p"), F.col("dt").alias("snapshot_date"), "_extracted_at")
    ex = p.select("snapshot_date", "_extracted_at", F.col("p.productId").alias("product_id"),
                  F.col("p.prices.avgCost").alias("avg_cost"), F.explode("p.inventory.depots").alias("d"))
    df = ex.select(
        "snapshot_date",
        "product_id",
        F.col("d.id").alias("depot_id"),
        F.col("d.available").cast("int").alias("available_qty"),       # "Có thể bán" — cột chính
        F.col("d.remain").cast("int").alias("remain_qty"),             # "Tồn"
        (F.col("d.remain") - F.col("d.available")).cast("int").alias("reserved_qty"),
        F.col("d.holding").cast("int").alias("holding_qty"),
        F.col("d.shipping").cast("int").alias("shipping_qty"),
        F.col("d.transfering").cast("int").alias("transferring_qty"),  # sửa chính tả của nguồn
        F.col("d.damaged").cast("int").alias("damaged_qty"),
        F.col("avg_cost").cast(MONEY).alias("avg_cost"),
        "_extracted_at")
    df = latest_per_key(df, ["snapshot_date", "product_id", "depot_id"], ["_extracted_at"])
    return (df.withColumn("is_negative_stock", (F.col("remain_qty") < 0) | (F.col("available_qty") < 0))
              .drop("_extracted_at"))


def write_inventory(spark, args) -> str:
    src = bronze(spark, "nhanh_inventory")
    # Hơn 1.000 partition ngày: ghi lần lượt từng ngày (clustered), nếu mở song song mỗi ngày 1 file → executor hết RAM
    if args.full or not table_exists(spark, T_INV):
        replace_table(build_inventory(src), T_INV, partition_by=[F.col("snapshot_date")], clustered=["snapshot_date"])
        return "toàn bộ"
    end = src.agg(F.max("dt")).first()[0]
    start = end - timedelta(days=args.lookback_days)
    df = cluster_by(build_inventory(src.where(F.col("dt").between(F.lit(start), F.lit(end))))
                    .withColumn("_silver_loaded_at", F.current_timestamp()), ["snapshot_date"])
    with_retry(f"ghi {T_INV}",
               lambda: df.writeTo(T_INV).option("fanout-enabled", "false").overwritePartitions())
    return f"{start} → {end}"


# ----------------------------------------------------------------------------- phiếu kho
def build_bills(bronze_bills: DataFrame, bronze_deleted: DataFrame) -> DataFrame:
    b = bronze_bills.select(F.from_json("data", BILL_SCHEMA).alias("b"), "_extracted_at")
    df = b.select(
        F.col("b.id").alias("bill_line_id"),
        F.col("b.billId").alias("bill_id"),
        F.to_date("b.date").alias("bill_date"),
        F.timestamp_seconds("b.createdAt").alias("created_at"),
        F.col("b.type").alias("bill_type"),            # 1 = nhập, 2 = xuất
        F.col("b.mode").alias("bill_mode"),            # kiểu phiếu; nhóm kiểu phiếu lấy từ seed ở dbt
        F.col("b.depot.id").alias("depot_id"),
        null_if(F.col("b.relatedDepot.id"), 0).alias("related_depot_id"),
        null_if(F.col("b.supplier.id"), 0).alias("supplier_id"),
        null_if(F.col("b.reference.orderId"), 0).alias("order_id"),
        null_if(F.col("b.reference.requirementBillId"), 0).alias("requirement_bill_id"),
        F.col("b.product.id").alias("product_id"),
        F.col("b.product.code").alias("sku_code"),
        F.col("b.quantity").cast("int").alias("quantity"),
        F.when(F.col("b.type") == 1, F.col("b.quantity")).otherwise(-F.col("b.quantity")).cast("int").alias("signed_quantity"),
        F.col("b.avgCost").cast(MONEY).alias("unit_cost"),
        F.col("b.productPrice").cast(MONEY).alias("product_price"),
        F.col("b.discount").cast(MONEY).alias("discount_amount"),
        F.col("b.description").alias("description"),
        "_extracted_at")
    df = latest_per_key(df, ["bill_line_id"], ["_extracted_at"]).drop("_extracted_at")
    deleted = (bronze_deleted
               .select(js("$.id").cast("bigint").alias("bill_line_id"),
                       F.timestamp_seconds(js("$.deletedAt").cast("bigint")).alias("deleted_at"))
               .groupBy("bill_line_id").agg(F.max("deleted_at").alias("deleted_at")))
    return (df.join(F.broadcast(deleted), "bill_line_id", "left")
              .withColumn("is_deleted", F.col("deleted_at").isNotNull()))


# ----------------------------------------------------------------------------- đối soát
def reconcile(spark) -> int:
    """Số ô (kho × SP) mà tồn cuối của ngày mới nhất ≠ Σ phiếu chưa xoá đến hết ngày đó. Kỳ vọng 0."""
    inv = spark.table(T_INV)
    last = inv.agg(F.max("snapshot_date")).first()[0]
    snap = inv.where(F.col("snapshot_date") == F.lit(last)).select("depot_id", "product_id", "remain_qty")
    net = (spark.table(T_BILLS).where((~F.col("is_deleted")) & (F.col("bill_date") <= F.lit(last)))
           .groupBy("depot_id", "product_id").agg(F.sum("signed_quantity").alias("net_qty")))
    j = snap.join(net, ["depot_id", "product_id"], "full").na.fill(0, ["remain_qty", "net_qty"])
    return j.where(F.col("remain_qty") != F.col("net_qty")).count()


def main():
    args = parse_args()
    spark = build_spark("silver_nhanh_inventory")
    t0 = time.perf_counter()
    ensure_namespace(spark)

    scope = write_inventory(spark, args)
    n_bills = replace_table(build_bills(bronze(spark, "nhanh_inventory_bills"),
                                        bronze(spark, "nhanh_inventory_bills_deleted")),
                            T_BILLS, partition_by=[F.months("bill_date")])

    inv = spark.table(T_INV)
    bills = spark.table(T_BILLS)
    report(f"silver nhanh inventory — tồn kho: {scope}",
           {T_INV: inv.count(), T_BILLS: n_bills}, t0)
    print(f"  Ô tồn âm (mọi ngày)      : {inv.where('is_negative_stock').count():,}")
    print(f"  Dòng phiếu đã xoá        : {bills.where('is_deleted').count():,}")
    print(f"  Đối soát tồn = Σ phiếu   : {reconcile(spark):,} ô lệch (kỳ vọng 0)")
    spark.stop()


if __name__ == "__main__":
    main()
