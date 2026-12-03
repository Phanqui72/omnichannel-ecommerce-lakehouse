"""
silver_shopee.py — Làm sạch dữ liệu Shopee: Bronze → Silver.

Đọc : lakehouse.bronze.shopee_product_performance, shopee_ads_campaign_daily, shopee_ads_daily_summary, shopee_reviews
Ghi : lakehouse.silver.stg_shopee__product_performance          1 dòng / shop × listing × ngày
      lakehouse.silver.stg_shopee__product_performance_models   1 dòng / shop × listing × phân loại × ngày
      lakehouse.silver.stg_shopee__ads_campaign_daily           1 dòng / chiến dịch × ngày
      lakehouse.silver.stg_shopee__ads_daily_summary            1 dòng / shop × ngày (để kiểm tổng)
      lakehouse.silver.stg_shopee__reviews                      1 dòng / đánh giá (bản mới nhất, không PII)

Các bước làm sạch (chi tiết: docs/PIPELINE_BRONZE_SILVER.md mục 6):
  Hiệu quả sản phẩm
    1. Ngày và shop KHÔNG nằm trong payload: lấy từ _request.date và _request.shop_id.
    2. Bỏ trùng (shop, listing, ngày): crawl hằng tuần lấy 8 ngày nên ngày đầu kỳ bị lấy 2 lần → giữ lần mới nhất.
    3. Chỉ giữ số đếm và tiền; bỏ các cột tỉ lệ (ctr, conversion rate...) — tỉ lệ tính lại ở mart từ số đếm
       (cộng tỉ lệ qua nhiều ngày là sai).
    4. Tách mảng models thành bảng riêng theo phân loại.
  Quảng cáo
    5. Tiền (expense, gmv, cpc) đang nhân 100.000 → chia lại; ngày dạng "dd-mm-yyyy" → DATE.
    6. Bỏ trùng (chiến dịch, ngày): mỗi Chủ nhật quét lại 14 ngày → giữ lần lấy mới nhất (số liệu đã cập nhật đơn về muộn).
    7. Bỏ roas/cir/ctr/cr (tỉ lệ) — tính lại ở mart.
  Đánh giá
    8. Bỏ trùng comment_id (khách sửa đánh giá → xuất hiện lại): giữ bản mtime mới nhất, gắn is_edited.
    9. Bỏ thông tin cá nhân: user_id, user_name, ảnh đại diện, link ảnh (chỉ giữ số ảnh).
   10. Lý do đánh giá thấp: mảng lồng nhau → mảng tên lý do (low_rating_reasons).
  Tất cả bảng nhỏ (< 200 nghìn dòng) → tính lại toàn bộ mỗi lần chạy (CREATE OR REPLACE).

Chạy:
  docker compose exec -T spark-master /opt/spark/bin/spark-submit /opt/spark/jobs/silver_shopee.py
"""
import time

from pyspark.sql import DataFrame, functions as F

from silver_common import null_if, MONEY, SILVER, bronze, build_spark, ensure_namespace, js, latest_per_key, replace_table, report

ADS_MONEY_SCALE = 100000   # API quảng cáo trả tiền nhân 100.000

PERF_COUNTS = ["product_card_impressions", "unique_product_card_impressions", "product_card_clicks",
               "unique_product_card_clicks", "uv", "pv", "likes", "bounce_visitors", "search_clicks",
               "add_to_cart_units", "add_to_cart_buyers", "placed_units", "placed_buyers", "placed_orders",
               "paid_units", "paid_buyers", "paid_orders", "confirmed_units", "confirmed_buyers", "confirmed_orders"]
PERF_MONEY = ["placed_sales", "paid_sales", "confirmed_sales"]
MODEL_COUNTS = ["add_to_cart_units", "add_to_cart_buyers", "placed_units", "placed_buyers",
                "paid_units", "paid_buyers", "confirmed_units", "confirmed_buyers"]

PERF_SCHEMA = (
    "id BIGINT, name STRING, status INT, "
    + ", ".join(f"{c} DOUBLE" for c in PERF_COUNTS + PERF_MONEY)
    + ", models ARRAY<STRUCT<id: BIGINT, name: STRING, status: INT, "
    + ", ".join(f"{c}: DOUBLE" for c in MODEL_COUNTS + PERF_MONEY) + ">>"
)
ADS_SCHEMA = """
  shop_id STRING, campaign_id BIGINT, ad_type STRING, ad_name STRING, campaign_placement STRING, item_id BIGINT,
  date STRING, impression BIGINT, clicks BIGINT, expense DOUBLE, broad_gmv DOUBLE, broad_order BIGINT,
  broad_order_amount BIGINT, direct_gmv DOUBLE, direct_order BIGINT, direct_order_amount BIGINT, cpc DOUBLE
"""
SUMMARY_SCHEMA = """
  shop_id STRING, date STRING, impression BIGINT, clicks BIGINT, expense DOUBLE, broad_gmv DOUBLE,
  broad_order BIGINT, broad_order_amount BIGINT, direct_gmv DOUBLE, direct_order BIGINT
"""
REVIEW_SCHEMA = """
  comment_id BIGINT, is_hidden BOOLEAN, rating_star INT, comment STRING, images ARRAY<STRING>, ctime BIGINT, mtime BIGINT,
  order_sn STRING, item_id BIGINT, model_id BIGINT, product_name STRING, model_name STRING, status INT,
  reply STRUCT<comment: STRING>,
  low_rating_reasons ARRAY<STRUCT<category: STRING, low_rating_reasons: ARRAY<STRUCT<tag_name: STRING>>>>
"""


# ----------------------------------------------------------------------------- hiệu quả sản phẩm
def performance_parsed(b: DataFrame) -> DataFrame:
    p = b.select(F.from_json("data", PERF_SCHEMA).alias("p"),
                 js("$.shop_id", "_request").alias("shop_id"),
                 F.to_date(js("$.date", "_request")).alias("perf_date"),
                 "_extracted_at")
    p = p.withColumn("item_id", F.col("p.id"))
    return latest_per_key(p, ["shop_id", "item_id", "perf_date"], ["_extracted_at"])


def performance(parsed: DataFrame) -> DataFrame:
    return parsed.select(
        "shop_id", "item_id", "perf_date",
        F.col("p.name").alias("item_name"), F.col("p.status").alias("item_status"),
        *[F.col(f"p.{c}").cast("bigint").alias(c) for c in PERF_COUNTS],
        *[F.col(f"p.{c}").cast(MONEY).alias(c) for c in PERF_MONEY],
        F.col("_extracted_at").alias("_bronze_extracted_at"))


def performance_models(parsed: DataFrame) -> DataFrame:
    ex = parsed.select("shop_id", "item_id", "perf_date", "_extracted_at", F.explode("p.models").alias("m"))
    return ex.select(
        "shop_id", "item_id", F.col("m.id").alias("model_id"), "perf_date",
        F.col("m.name").alias("model_name"),
        *[F.col(f"m.{c}").cast("bigint").alias(c) for c in MODEL_COUNTS],
        *[F.col(f"m.{c}").cast(MONEY).alias(c) for c in PERF_MONEY],
        F.col("_extracted_at").alias("_bronze_extracted_at"))


# ----------------------------------------------------------------------------- quảng cáo
def ads_campaign_daily(b: DataFrame) -> DataFrame:
    a = b.select(F.from_json("data", ADS_SCHEMA).alias("a"), "_extracted_at")
    df = a.select(
        F.col("a.shop_id").alias("shop_id"),
        F.col("a.campaign_id").alias("campaign_id"),
        F.to_date("a.date", "dd-MM-yyyy").alias("ads_date"),
        F.col("a.ad_type").alias("ad_type"),                       # product_ads | shop_ads (Shop+) | live_ads
        F.trim("a.ad_name").alias("ad_name"),
        F.col("a.campaign_placement").alias("placement"),
        F.col("a.item_id").alias("item_id"),                       # chỉ có với quảng cáo sản phẩm
        F.col("a.impression").alias("impressions"),
        F.col("a.clicks").alias("clicks"),
        (F.col("a.expense") / ADS_MONEY_SCALE).cast(MONEY).alias("expense"),
        (F.col("a.broad_gmv") / ADS_MONEY_SCALE).cast(MONEY).alias("broad_gmv"),
        F.col("a.broad_order").alias("broad_orders"),
        F.col("a.broad_order_amount").alias("broad_units"),
        (F.col("a.direct_gmv") / ADS_MONEY_SCALE).cast(MONEY).alias("direct_gmv"),
        F.col("a.direct_order").alias("direct_orders"),
        F.col("a.direct_order_amount").alias("direct_units"),
        (F.col("a.cpc") / ADS_MONEY_SCALE).cast(MONEY).alias("cpc"),
        F.col("_extracted_at").alias("_bronze_extracted_at"))
    return latest_per_key(df, ["campaign_id", "ads_date"], ["_bronze_extracted_at"])


def ads_daily_summary(b: DataFrame) -> DataFrame:
    a = b.select(F.from_json("data", SUMMARY_SCHEMA).alias("a"), "_extracted_at")
    df = a.select(
        F.col("a.shop_id").alias("shop_id"),
        F.to_date("a.date", "dd-MM-yyyy").alias("ads_date"),
        F.col("a.impression").alias("impressions"), F.col("a.clicks").alias("clicks"),
        (F.col("a.expense") / ADS_MONEY_SCALE).cast(MONEY).alias("expense"),
        (F.col("a.broad_gmv") / ADS_MONEY_SCALE).cast(MONEY).alias("broad_gmv"),
        F.col("a.broad_order").alias("broad_orders"), F.col("a.broad_order_amount").alias("broad_units"),
        (F.col("a.direct_gmv") / ADS_MONEY_SCALE).cast(MONEY).alias("direct_gmv"),
        F.col("a.direct_order").alias("direct_orders"),
        F.col("_extracted_at").alias("_bronze_extracted_at"))
    return latest_per_key(df, ["shop_id", "ads_date"], ["_bronze_extracted_at"])


# ----------------------------------------------------------------------------- đánh giá
def reviews(b: DataFrame) -> DataFrame:
    r = b.select(F.from_json("data", REVIEW_SCHEMA).alias("r"), js("$.shop_id", "_request").alias("shop_id"), "_extracted_at")
    versions = r.groupBy(F.col("r.comment_id").alias("cid")).agg(F.count(F.lit(1)).alias("_versions"))
    df = r.select(
        F.col("r.comment_id").alias("comment_id"),
        "shop_id",
        F.col("r.order_sn").alias("order_sn"),                      # nối stg_nhanh__orders.app_order_id
        F.col("r.item_id").alias("item_id"),
        F.col("r.model_id").alias("model_id"),
        F.col("r.rating_star").alias("rating_star"),
        null_if(F.trim("r.comment"), "").alias("comment"),
        F.size(F.coalesce("r.images", F.array())).alias("image_count"),
        F.col("r.reply.comment").isNotNull().alias("has_reply"),
        F.col("r.is_hidden").alias("is_hidden"),
        F.col("r.status").alias("status"),
        F.flatten(F.transform(F.coalesce("r.low_rating_reasons", F.array()),
                              lambda c: F.transform(c["low_rating_reasons"], lambda t: t["tag_name"]))).alias("low_rating_reasons"),
        F.timestamp_seconds("r.ctime").alias("created_at"),
        F.timestamp_seconds("r.mtime").alias("modified_at"),
        F.col("_extracted_at").alias("_bronze_extracted_at"))
    df = latest_per_key(df, ["comment_id"], ["modified_at", "_bronze_extracted_at"])
    return (df.join(versions, df.comment_id == versions.cid).drop("cid")
              .withColumn("is_edited", (F.col("_versions") > 1) | (F.col("modified_at") > F.col("created_at")))
              .drop("_versions")
              .withColumn("review_date", F.to_date("created_at")))


def main():
    spark = build_spark("silver_shopee")
    t0 = time.perf_counter()
    ensure_namespace(spark)
    out = {}

    parsed = performance_parsed(bronze(spark, "shopee_product_performance")).persist()
    out["stg_shopee__product_performance"] = replace_table(performance(parsed), f"{SILVER}.stg_shopee__product_performance",
                                                           partition_by=[F.months("perf_date")])
    out["stg_shopee__product_performance_models"] = replace_table(performance_models(parsed),
                                                                  f"{SILVER}.stg_shopee__product_performance_models",
                                                                  partition_by=[F.months("perf_date")])
    out["stg_shopee__ads_campaign_daily"] = replace_table(ads_campaign_daily(bronze(spark, "shopee_ads_campaign_daily")),
                                                          f"{SILVER}.stg_shopee__ads_campaign_daily",
                                                          partition_by=[F.months("ads_date")])
    out["stg_shopee__ads_daily_summary"] = replace_table(ads_daily_summary(bronze(spark, "shopee_ads_daily_summary")),
                                                         f"{SILVER}.stg_shopee__ads_daily_summary")
    out["stg_shopee__reviews"] = replace_table(reviews(bronze(spark, "shopee_reviews")), f"{SILVER}.stg_shopee__reviews",
                                               partition_by=[F.months("review_date")])

    report("silver shopee", {f"{SILVER}.{k}": v for k, v in out.items()}, t0)
    # kiểm: tổng chi phí các chiến dịch = bảng tổng ngày (từng shop × ngày)
    camp = (spark.table(f"{SILVER}.stg_shopee__ads_campaign_daily").groupBy("shop_id", "ads_date")
            .agg(F.sum("expense").alias("e1")))
    summ = spark.table(f"{SILVER}.stg_shopee__ads_daily_summary").select("shop_id", "ads_date", F.col("expense").alias("e2"))
    bad = camp.join(summ, ["shop_id", "ads_date"], "full").where(~F.col("e1").eqNullSafe(F.col("e2"))).count()
    print(f"  Quảng cáo: tổng chiến dịch ≠ bảng tổng ngày: {bad} (shop × ngày, kỳ vọng 0)")
    spark.stop()


if __name__ == "__main__":
    main()
