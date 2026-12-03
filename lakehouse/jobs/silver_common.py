"""
silver_common.py — Hàm dùng chung cho các job Silver (silver_inventory, silver_catalog, silver_shopee).

Không chạy file này trực tiếp. Các job import nó: `from silver_common import ...`
(spark-submit đặt thư mục chứa file job vào sys.path của driver nên import được; các hàm ở đây chỉ chạy
trên driver hoặc là biểu thức Spark, không dùng UDF nên executor không cần file này).
"""
import time

from pyspark.sql import DataFrame, SparkSession, Window, functions as F

CATALOG = "lakehouse"
BRONZE = f"{CATALOG}.bronze"
SILVER = f"{CATALOG}.silver"
MONEY = "decimal(18,2)"
TABLE_PROPS = {"write.format.default": "parquet", "write.parquet.compression-codec": "zstd", "format-version": "2"}

# Lỗi catalog bận (SQLite bị khoá → HTTP 500) hoặc xung đột commit: thử lại an toàn vì commit hỏng thì bảng không đổi
RETRY_MARKERS = ("database is locked", "SQLITE_BUSY", "Service failed: 500", "CommitFailedException")


def build_spark(app_name: str) -> SparkSession:
    """Catalog lakehouse, s3a, múi giờ Asia/Ho_Chi_Minh đã có trong spark-defaults.conf."""
    spark = SparkSession.builder.appName(app_name).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def with_retry(what, fn, attempts=4):
    """Chạy một thao tác ghi Iceberg, thử lại khi catalog bận (chờ 10, 20, 30 giây)."""
    for i in range(1, attempts + 1):
        try:
            return fn()
        except Exception as e:  # py4j bọc lỗi Java thành Exception chung
            if i < attempts and any(m in str(e) for m in RETRY_MARKERS):
                print(f"  [thử lại] {what}: catalog bận (lần {i}/{attempts - 1}), chờ {10 * i} giây...")
                time.sleep(10 * i)
                continue
            raise


def bronze(spark, name: str) -> DataFrame:
    return spark.table(f"{BRONZE}.{name}")


def js(path: str, col: str = "data"):
    """Lấy một trường từ chuỗi JSON (dùng cho bảng nhỏ hoặc ít trường; bảng lớn nhiều trường dùng from_json)."""
    return F.get_json_object(F.col(col), path)


def null_if(col, value):
    """Giá trị "giả rỗng" của nguồn (0, -1, chuỗi rỗng) → NULL. (F.nullif của Spark 3.5 lỗi với cột chưa resolve.)"""
    col = F.col(col) if isinstance(col, str) else col
    return F.when(col == F.lit(value), F.lit(None)).otherwise(col)


def latest_snapshot(df: DataFrame) -> DataFrame:
    """Bảng dạng snapshot (danh mục, file nhập tay): chỉ giữ các dòng của lần chụp mới nhất (dt lớn nhất)."""
    last = df.agg(F.max("dt").alias("dt"))
    return df.join(F.broadcast(last), "dt")


def latest_per_key(df: DataFrame, keys, order_cols) -> DataFrame:
    """Bỏ trùng: mỗi khoá giữ 1 dòng theo thứ tự order_cols (cột đầu quan trọng nhất, giảm dần)."""
    w = Window.partitionBy(*keys).orderBy(*[F.col(c).desc_nulls_last() for c in order_cols])
    return df.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")


def ensure_namespace(spark):
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {SILVER}")


def replace_table(df: DataFrame, table: str, partition_by=None) -> int:
    """
    Ghi lại TOÀN BỘ bảng (CREATE OR REPLACE): dùng cho bảng nhỏ/vừa, tính lại từ Bronze mỗi lần chạy.
    Atomic: người đọc thấy bản cũ cho tới khi bản mới commit xong; lịch sử snapshot cũ vẫn còn (time travel).
    Trả về số dòng đã ghi.
    """
    df = df.withColumn("_silver_loaded_at", F.current_timestamp()).persist()
    n = df.count()
    w = df.writeTo(table).using("iceberg")
    for k, v in TABLE_PROPS.items():
        w = w.tableProperty(k, v)
    if partition_by is not None:
        w = w.partitionedBy(*partition_by)
    with_retry(f"ghi {table}", w.createOrReplace)
    df.unpersist()
    return n


def table_exists(spark, table: str) -> bool:
    ns, name = table.rsplit(".", 1)
    return spark.sql(f"SHOW TABLES IN {ns}").where(F.col("tableName") == name).count() > 0


def report(title: str, rows: dict, t0: float):
    print(f"\n{title}")
    for t, n in rows.items():
        print(f"  {t:<58} {n:>10,} dòng")
    print(f"  Thời gian: {time.perf_counter() - t0:,.1f} giây")
