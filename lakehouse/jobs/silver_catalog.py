"""
silver_catalog.py — Làm sạch danh mục (Nhanh) và file nhập tay: Bronze → Silver.

Tất cả là bảng nhỏ dạng ảnh chụp (snapshot) → mỗi lần chạy tính lại toàn bộ và ghi đè (CREATE OR REPLACE).

Ghi (lakehouse.silver.*):
  Nhanh
    stg_nhanh__products               1 dòng / SP, bản mới nhất
    stg_nhanh__products_history       1 dòng / SP × ngày chụp (nền cho SCD2 ở dbt)
    stg_nhanh__combo_items            1 dòng / combo × SKU con, thành phần hiện tại
    stg_nhanh__combo_items_history    1 dòng / combo × SKU con × ngày chụp
    stg_nhanh__depots, stg_nhanh__brands, stg_nhanh__categories
  Nhập tay (Excel)
    stg_manual__category, stg_manual__product_category, stg_manual__shop, stg_manual__gift_list,
    stg_manual__lead_time, stg_manual__purchase_orders, stg_manual__shopee_listing_map

Các bước làm sạch (chi tiết: docs/PIPELINE_BRONZE_SILVER.md mục 5):
  1. Bảng hiện tại: chỉ lấy lần chụp mới nhất (dt lớn nhất); lịch sử: giữ mọi lần chụp, 1 dòng / khoá / ngày.
  2. Đổi tên snake_case; giá → DECIMAL(18,2); Unix time → TIMESTAMP; ngày dạng chuỗi → DATE.
  3. Sản phẩm: gắn is_combo (type 9), is_internal (không có mã SKU), is_active (status 1).
     Giá nhập / giá vốn chỉ để tham khảo (quy ước đã chốt).
  4. Combo: child_price = giá lẻ của SKU con, KHÔNG phải giá phân bổ.
  5. Kho: bỏ số điện thoại (đã che ở nguồn); gắn nhóm kho depot_group (ban_le / si / san_fbs / nguyen_lieu).
  6. File nhập tay: chuẩn hoá chuỗi (trim), product_id thiếu thì tra theo sku_code từ stg_nhanh__products,
     lead_time_days để trống giữ NULL (Gold sẽ dùng mặc định 14 ngày), ngày → DATE.

Chạy:
  docker compose exec -T spark-master /opt/spark/bin/spark-submit /opt/spark/jobs/silver_catalog.py
"""
import time

from pyspark.sql import DataFrame, functions as F

from silver_common import (null_if, MONEY, SILVER, bronze, build_spark, ensure_namespace, js, latest_per_key, latest_snapshot,
                           replace_table, report)

# Nhóm kho (dùng cho 4 nhóm kho ở Gold: Tổng = HCM + HN + Vận hành, HCM = HCM + Vận hành, ...)
DEPOT_GROUP = {109169: "ban_le_hcm", 181215: "ban_le_hn", 300001: "si_van_hanh", 236619: "san_fbs", 168523: "nguyen_lieu"}

PRODUCT_SCHEMA = """
  id BIGINT, parentId BIGINT, code STRING, barcode STRING, name STRING, status INT, type INT,
  categoryId BIGINT, brandId BIGINT,
  prices STRUCT<retail: DOUBLE, import: DOUBLE, wholesale: DOUBLE, avgCost: DOUBLE>,
  shipping STRUCT<weight: DOUBLE>, createdAt BIGINT, updatedAt BIGINT
"""
COMBO_SCHEMA = """
  id BIGINT, comboCode STRING, comboName STRING,
  comboItems ARRAY<STRUCT<id: BIGINT, code: STRING, name: STRING, price: DOUBLE, qty: DOUBLE>>
"""


# ----------------------------------------------------------------------------- Nhanh
def products_all(b: DataFrame) -> DataFrame:
    p = b.select(F.from_json("data", PRODUCT_SCHEMA).alias("p"), F.col("dt").alias("snapshot_date"), "_extracted_at")
    df = p.select(
        "snapshot_date",
        F.col("p.id").alias("product_id"),
        null_if(F.col("p.parentId"), -1).alias("parent_id"),
        null_if(F.trim("p.code"), "").alias("sku_code"),
        F.col("p.barcode").alias("barcode"),
        F.trim("p.name").alias("product_name"),
        F.col("p.type").alias("product_type"),
        F.col("p.status").alias("status"),
        F.col("p.categoryId").alias("category_id"),
        F.col("p.brandId").alias("brand_id"),
        F.col("p.prices.retail").cast(MONEY).alias("retail_price"),
        F.col("p.prices.import").cast(MONEY).alias("import_price"),      # chỉ tham khảo
        F.col("p.prices.wholesale").cast(MONEY).alias("wholesale_price"),
        F.col("p.prices.avgCost").cast(MONEY).alias("avg_cost"),        # chỉ tham khảo
        F.col("p.shipping.weight").cast("int").alias("weight_gram"),
        F.timestamp_seconds("p.createdAt").alias("created_at"),
        F.timestamp_seconds("p.updatedAt").alias("updated_at"),
        "_extracted_at")
    df = latest_per_key(df, ["snapshot_date", "product_id"], ["_extracted_at"]).drop("_extracted_at")
    return (df.withColumn("is_combo", F.col("product_type") == 9)
              .withColumn("is_internal", F.col("sku_code").isNull())
              .withColumn("is_active", F.col("status") == 1))


def combo_items_all(b: DataFrame) -> DataFrame:
    c = b.select(F.from_json("data", COMBO_SCHEMA).alias("c"), F.col("dt").alias("snapshot_date"), "_extracted_at")
    ex = c.select("snapshot_date", "_extracted_at", "c.id", "c.comboCode", F.explode("c.comboItems").alias("i"))
    df = ex.select(
        "snapshot_date",
        F.col("id").alias("combo_product_id"),
        F.col("comboCode").alias("combo_sku_code"),
        F.col("i.id").alias("component_product_id"),
        F.col("i.code").alias("component_sku_code"),
        F.col("i.name").alias("component_name"),
        F.col("i.qty").cast("int").alias("qty_per_combo"),
        F.col("i.price").cast(MONEY).alias("child_price"),   # giá lẻ SKU con, KHÔNG phải giá phân bổ
        "_extracted_at")
    return latest_per_key(df, ["snapshot_date", "combo_product_id", "component_product_id"], ["_extracted_at"]).drop("_extracted_at")


def current(df_all: DataFrame) -> DataFrame:
    """Lần chụp mới nhất của bảng lịch sử."""
    last = df_all.agg(F.max("snapshot_date").alias("snapshot_date"))
    return df_all.join(F.broadcast(last), "snapshot_date")


def depots(b: DataFrame) -> DataFrame:
    s = latest_snapshot(b)
    df = s.select(js("$.id").cast("bigint").alias("depot_id"), js("$.code").alias("depot_code"),
                  F.trim(js("$.name")).alias("depot_name"),
                  js("$.location.cityId").cast("int").alias("city_id"), js("$.location.cityName").alias("city_name"),
                  js("$.location.address").alias("address"))
    mapping = F.create_map(*[x for k, v in DEPOT_GROUP.items() for x in (F.lit(k), F.lit(v))])
    return df.withColumn("depot_group", F.coalesce(mapping[F.col("depot_id")], F.lit("khac")))


def brands(b: DataFrame) -> DataFrame:
    return latest_snapshot(b).select(js("$.id").cast("bigint").alias("brand_id"), F.trim(js("$.name")).alias("brand_name"),
                                     js("$.status").cast("int").alias("status"))


def categories(b: DataFrame) -> DataFrame:
    return latest_snapshot(b).select(js("$.id").cast("bigint").alias("category_id"),
                                     null_if(js("$.parentId").cast("bigint"), 0).alias("parent_id"),
                                     js("$.code").alias("category_code"), F.trim(js("$.name")).alias("category_name"),
                                     js("$.status").cast("int").alias("status"))


# ----------------------------------------------------------------------------- nhập tay
def manual_latest(b: DataFrame, cols: dict) -> DataFrame:
    """cols: tên cột Silver → biểu thức trên JSON `data` của lần cập nhật file mới nhất."""
    s = latest_snapshot(b)
    return s.select(*[expr.alias(name) for name, expr in cols.items()],
                    js("$.row", "_request").cast("int").alias("source_row"))


def fill_product_id(df: DataFrame, products: DataFrame) -> DataFrame:
    """product_id thiếu trong file nhập tay → tra theo sku_code."""
    m = products.select(F.col("sku_code").alias("_sku"), F.col("product_id").alias("_pid")).where("_sku IS NOT NULL")
    return (df.join(F.broadcast(m), F.col("sku_code") == F.col("_sku"), "left")
              .withColumn("product_id", F.coalesce("product_id", "_pid")).drop("_sku", "_pid"))


def d(path):
    return F.to_date(js(path))


def main():
    spark = build_spark("silver_catalog")
    t0 = time.perf_counter()
    ensure_namespace(spark)
    out = {}

    p_all = products_all(bronze(spark, "nhanh_products")).persist()
    c_all = combo_items_all(bronze(spark, "nhanh_combos")).persist()
    products = current(p_all).drop("snapshot_date").persist()
    out["stg_nhanh__products"] = replace_table(products, f"{SILVER}.stg_nhanh__products")
    out["stg_nhanh__products_history"] = replace_table(p_all, f"{SILVER}.stg_nhanh__products_history")
    out["stg_nhanh__combo_items"] = replace_table(current(c_all).drop("snapshot_date"), f"{SILVER}.stg_nhanh__combo_items")
    out["stg_nhanh__combo_items_history"] = replace_table(c_all, f"{SILVER}.stg_nhanh__combo_items_history")
    out["stg_nhanh__depots"] = replace_table(depots(bronze(spark, "nhanh_depots")), f"{SILVER}.stg_nhanh__depots")
    out["stg_nhanh__brands"] = replace_table(brands(bronze(spark, "nhanh_brands")), f"{SILVER}.stg_nhanh__brands")
    out["stg_nhanh__categories"] = replace_table(categories(bronze(spark, "nhanh_categories")), f"{SILVER}.stg_nhanh__categories")

    t = F.trim
    manual = {
        "category": {"category_name": t(js("$.category_name")), "category_name_en": t(js("$.category_name_en")),
                     "is_internal": js("$.is_internal").cast("boolean")},
        "product_category": {"sku_code": t(js("$.sku_code")), "product_id": js("$.product_id").cast("bigint"),
                             "category_name": t(js("$.category_name"))},
        "shop": {"shop_code": js("$.shop_code"), "shop_name": t(js("$.shop_name")),
                 "sale_channel_id": js("$.sale_channel").cast("int"), "channel_name": js("$.channel_name"),
                 "shop_id": js("$.shop_id"), "default_depot_id": js("$.default_depot_id").cast("bigint"),
                 "start_date": d("$.start_date"), "end_date": d("$.end_date"), "is_active": js("$.is_active").cast("boolean")},
        "gift_list": {"sku_code": t(js("$.sku_code")), "product_id": js("$.product_id").cast("bigint"),
                      "gift_group": js("$.gift_group"), "start_date": d("$.start_date"), "end_date": d("$.end_date")},
        "lead_time": {"sku_code": t(js("$.sku_code")), "product_id": js("$.product_id").cast("bigint"),
                      "supplier": t(js("$.supplier")), "lead_time_days": js("$.lead_time_days").cast("int")},
        "purchase_orders": {"po_id": js("$.po_id"), "sku_code": t(js("$.sku_code")), "product_id": js("$.product_id").cast("bigint"),
                            "order_date": d("$.order_date"), "quantity": js("$.quantity").cast("int"),
                            "expected_date": d("$.expected_date"), "received_date": d("$.received_date"),
                            "status": js("$.status")},
        "shopee_listing_map": {"shop_id": js("$.shop_id"), "item_id": js("$.item_id").cast("bigint"),
                               "item_name": t(js("$.item_name")), "model_id": js("$.model_id").cast("bigint"),
                               "model_name": t(js("$.model_name")), "sku_code": t(js("$.sku_code")),
                               "product_id": js("$.product_id").cast("bigint")},
    }
    for name, cols in manual.items():
        df = manual_latest(bronze(spark, f"manual_{name}"), cols)
        if "product_id" in cols:
            df = fill_product_id(df, products)
        out[f"stg_manual__{name}"] = replace_table(df, f"{SILVER}.stg_manual__{name}")

    report("silver catalog + manual", {f"{SILVER}.{k}": v for k, v in out.items()}, t0)
    pc = spark.table(f"{SILVER}.stg_manual__product_category")
    print(f"  SKU trong product_category chưa tra được product_id: {pc.where('product_id IS NULL').count()}")
    lt = spark.table(f"{SILVER}.stg_manual__lead_time")
    print(f"  SKU chưa có lead time (Gold dùng mặc định 14 ngày)  : {lt.where('lead_time_days IS NULL').count()}")
    spark.stop()


if __name__ == "__main__":
    main()
