"""
bronze_ingest.py — Nạp file JSONL.gz từ landing vào bảng Iceberg Bronze.

Mỗi source/entity thành một bảng lakehouse.bronze.<source>_<entity>.
Bronze giữ nguyên dữ liệu nguồn: payload `data` lưu nguyên chuỗi JSON, chưa tách cột (việc của Silver).

    landing/source=nhanh/entity=orders/dt=2026-11-01/xxx.jsonl.gz
      → spark.read.text      : mỗi dòng JSON là 1 hàng (cột value), Spark tự giải nén .gz
      → partition discovery  : thư mục dt=... thành cột dt kiểu DATE
      → get_json_object      : tách phong bì (_source, _batch_id, ...), data giữ nguyên chuỗi
      → writeTo().overwritePartitions() : chỉ thay các dt có trong lần chạy → chạy lại không nhân đôi

Chạy (đứng ở thư mục lakehouse):
  docker compose exec spark-master /opt/spark/bin/spark-submit /opt/spark/jobs/bronze_ingest.py \
      --source nhanh --entity orders --start 2026-11-01 --end 2026-11-08
Không truyền --start/--end = nạp toàn bộ.
"""
import argparse
import os
import sys
import time

from pyspark import StorageLevel
from pyspark.sql import SparkSession, functions as F

LANDING_BUCKET = os.environ.get("LANDING_BUCKET", "landing")
CATALOG = "lakehouse"
NAMESPACE = "bronze"

# Thứ tự cột của bảng Bronze (dùng cho cả CREATE TABLE và select trước khi ghi)
COLUMNS_DDL = """
    _source       STRING    COMMENT 'Nguồn: nhanh | shopee | manual',
    _entity       STRING    COMMENT 'Thực thể theo nguồn, ví dụ orders',
    _batch_id     STRING    COMMENT 'Mã lần lấy dữ liệu',
    _extracted_at TIMESTAMP COMMENT 'Lúc lấy dữ liệu từ nguồn',
    _request      STRING    COMMENT 'Tham số đã gọi nguồn (chuỗi JSON)',
    data          STRING    COMMENT 'Payload gốc, nguyên chuỗi JSON',
    _file         STRING    COMMENT 'Đường dẫn file landing chứa dòng này',
    _ingested_at  TIMESTAMP COMMENT 'Lúc nạp vào Bronze',
    dt            DATE      COMMENT 'Ngày của thư mục landing (partition)'
"""
COLUMNS = ["_source", "_entity", "_batch_id", "_extracted_at", "_request",
           "data", "_file", "_ingested_at", "dt"]


def parse_args():
    p = argparse.ArgumentParser(description="Nạp landing → Bronze (Iceberg)")
    p.add_argument("--source", required=True, help="nhanh | shopee | manual")
    p.add_argument("--entity", required=True, help="ví dụ orders, inventory, reviews")
    p.add_argument("--start", default=None, help="dt nhỏ nhất YYYY-MM-DD (tính cả ngày này)")
    p.add_argument("--end", default=None, help="dt lớn nhất YYYY-MM-DD (tính cả ngày này)")
    p.add_argument("--landing-uri", default=f"s3a://{LANDING_BUCKET}",
                   help="Gốc landing (mặc định s3a://landing). Đọc file thô đi qua hadoop-aws nên dùng s3a://")
    return p.parse_args()


def build_spark(app_name):
    """Catalog lakehouse, s3a, múi giờ… đã cấu hình sẵn trong spark-defaults.conf."""
    spark = SparkSession.builder.appName(app_name).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


# Cách ghi:
# - Mặc định Iceberg (distribution-mode = hash) gom dữ liệu theo dt bằng một bước shuffle trước khi ghi.
#   Với cột `data` là chuỗi JSON lớn, bước shuffle này dồn hàng trăm MB vào vài task → executor 2 GB
#   bị OutOfMemoryError (đã gặp với orders, inventory, inventory_bills, product_performance).
# - Bronze không cần shuffle: mỗi file landing chỉ thuộc đúng 1 dt. Đặt distribution-mode = none để
#   mỗi task ghi thẳng phần dữ liệu nó đọc. Một task có thể đọc gộp nhiều file nhỏ thuộc nhiều dt
#   khác nhau, nên bật fanout (mở một writer cho mỗi dt trong task) để không cần sắp xếp trước.
WRITE_PROPERTIES = {
    "write.format.default": "parquet",
    "write.parquet.compression-codec": "zstd",
    "write.distribution-mode": "none",
    "write.spark.fanout.enabled": "true",
}


def ensure_table(spark, table):
    """
    Tạo namespace và bảng nếu chưa có. Chạy nhiều lần vẫn an toàn (IF NOT EXISTS).
    Luôn đặt lại WRITE_PROPERTIES để bảng tạo từ phiên bản job cũ cũng nhận cấu hình mới.
    """
    props = ", ".join(f"'{k}' = '{v}'" for k, v in WRITE_PROPERTIES.items())
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {CATALOG}.{NAMESPACE}")
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {table} ({COLUMNS_DDL})
        USING iceberg
        PARTITIONED BY (dt)
        TBLPROPERTIES ({props})
    """)
    spark.sql(f"ALTER TABLE {table} SET TBLPROPERTIES ({props})")


def read_landing(spark, landing_uri, source, entity, start, end):
    """
    Đọc thư mục của một entity. Lọc theo dt ngay sau khi đọc để Spark chỉ liệt kê và đọc
    các thư mục dt nằm trong khoảng (partition pruning), không quét cả entity.
    """
    path = f"{landing_uri.rstrip('/')}/source={source}/entity={entity}/"
    df = spark.read.text(path)                      # cột: value (chuỗi), dt (tự nhận từ thư mục)
    df = df.withColumn("dt", F.col("dt").cast("date"))
    if start:
        df = df.where(F.col("dt") >= F.lit(start).cast("date"))
    if end:
        df = df.where(F.col("dt") <= F.lit(end).cast("date"))
    # input_file_name() phải lấy ngay sau khi đọc; sau join/groupBy sẽ ra chuỗi rỗng
    return df.withColumn("_file", F.input_file_name())


def to_bronze(df):
    """Tách phong bì, giữ nguyên payload. get_json_object với object trả về chuỗi JSON của object đó."""
    j = lambda p: F.get_json_object(F.col("value"), p)  # noqa: E731
    return df.select(
        j("$._source").alias("_source"),
        j("$._entity").alias("_entity"),
        j("$._batch_id").alias("_batch_id"),
        j("$._extracted_at").cast("timestamp").alias("_extracted_at"),  # "2026-11-01T23:05:11Z" → thời điểm UTC
        j("$._request").alias("_request"),
        j("$.data").alias("data"),
        F.col("_file"),
        F.current_timestamp().alias("_ingested_at"),
        F.col("dt"),
    ).select(*COLUMNS)


def check_quality(df):
    """
    Dòng hỏng (không phải JSON, thiếu phong bì hoặc payload) có _batch_id/data = NULL.
    Bronze không tự ý bỏ dòng: có dòng hỏng thì dừng để người xem.
    Trả về (tổng số dòng, số partition, dt nhỏ nhất, dt lớn nhất).
    """
    bad = df.where(F.col("_batch_id").isNull() | F.col("data").isNull())
    n_bad = bad.count()
    if n_bad:
        print(f"LỖI: {n_bad:,} dòng hỏng. Ví dụ các file:")
        for r in bad.select("_file").distinct().limit(10).collect():
            print("   ", r["_file"])
        sys.exit(1)

    stats = df.agg(
        F.count(F.lit(1)).alias("rows"),
        F.countDistinct("dt").alias("partitions"),
        F.min("dt").alias("dt_min"),
        F.max("dt").alias("dt_max"),
    ).first()
    return stats["rows"], stats["partitions"], stats["dt_min"], stats["dt_max"]


def write_bronze(df, table):
    """Chỉ thay các partition dt có mặt trong df; partition khác giữ nguyên → idempotent theo ngày."""
    df.writeTo(table).overwritePartitions()


def main():
    args = parse_args()
    table = f"{CATALOG}.{NAMESPACE}.{args.source}_{args.entity}"
    scope = f"{args.start or 'đầu'} → {args.end or 'cuối'}"
    spark = build_spark(f"bronze_{args.source}_{args.entity}")
    t0 = time.perf_counter()

    ensure_table(spark, table)
    df = to_bronze(read_landing(spark, args.landing_uri, args.source, args.entity, args.start, args.end))
    # Dùng 2 lần (kiểm tra + ghi) → giữ lại để không đọc lại S3. DISK_ONLY: không chiếm heap của executor
    # (cache() mặc định giữ trong RAM, góp phần gây OutOfMemoryError với bảng lớn).
    df = df.persist(StorageLevel.DISK_ONLY)

    rows, parts, dt_min, dt_max = check_quality(df)
    if rows == 0:
        print(f"Không có dòng nào cho {args.source}/{args.entity} trong khoảng {scope}. Không ghi gì.")
        spark.stop()
        return

    write_bronze(df, table)
    df.unpersist()

    total = spark.table(table).count()
    print(f"\n{table}")
    print(f"  Khoảng chạy   : {scope}")
    print(f"  Đã ghi        : {rows:,} dòng, {parts:,} partition ({dt_min} → {dt_max})")
    print(f"  Tổng trong bảng: {total:,} dòng")
    print(f"  Thời gian     : {time.perf_counter() - t0:,.1f} giây")
    spark.stop()


if __name__ == "__main__":
    main()
