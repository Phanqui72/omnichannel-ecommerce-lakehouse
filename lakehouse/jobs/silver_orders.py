"""
silver_orders.py — Làm sạch đơn hàng Nhanh: Bronze → Silver.

Đọc   : lakehouse.bronze.nhanh_orders            (mọi phiên bản của đơn, payload JSON nguyên chuỗi)
        lakehouse.bronze.nhanh_orders_deleted    (nhật ký xoá đơn)
        lakehouse.bronze.nhanh_inventory_bills   (+ _deleted) → phát hiện trả hàng một phần
        lakehouse.bronze.manual_gift_list        → đánh dấu dòng quà tặng
Ghi   : lakehouse.silver.stg_nhanh__orders                   1 dòng / đơn
        lakehouse.silver.stg_nhanh__order_lines              1 dòng / sản phẩm trong đơn
        lakehouse.silver.stg_nhanh__order_line_combo_items   1 dòng / SKU con của combo (thành phần LÚC BÁN)

Các bước làm sạch (chi tiết: docs/SILVER.md):
  1. Parse JSON `data` theo schema khai báo sẵn, chỉ lấy trường cần dùng.
  2. Bỏ trùng: mỗi đơn giữ phiên bản updatedAt mới nhất (hoà thì lấy _extracted_at mới nhất).
  3. Chuẩn hoá: đổi tên cột snake_case, Unix time → timestamp, ngày theo giờ VN, tiền → DECIMAL(18,2).
  4. Bỏ thông tin cá nhân: không giữ tên/SĐT/địa chỉ; chỉ giữ customer_key = SHA-256(có salt).
  5. Gắn cờ: is_wholesale (kho Vận hành), is_negative_received, is_deleted, has_partial_return, is_gift (dòng).
  6. Ghi incremental: MERGE vào orders chỉ khi phiên bản mới hơn; dòng hàng/combo của đơn thay đổi thì xoá rồi ghi lại.
  7. Làm mới cờ is_deleted / has_partial_return cho mọi đơn có trong nhật ký xoá hoặc phiếu nhập hoàn (đến muộn).

Chạy (đứng ở thư mục lakehouse):
  docker compose exec -T spark-master /opt/spark/bin/spark-submit /opt/spark/jobs/silver_orders.py --full
  docker compose exec -T spark-master /opt/spark/bin/spark-submit /opt/spark/jobs/silver_orders.py            # 14 ngày gần nhất
  docker compose exec -T spark-master /opt/spark/bin/spark-submit /opt/spark/jobs/silver_orders.py --start 2026-11-01 --end 2026-11-08
"""
import argparse
import os
import time
from datetime import date, timedelta

from pyspark.sql import DataFrame, SparkSession, Window, functions as F

CATALOG = "lakehouse"
BRONZE = f"{CATALOG}.bronze"
SILVER = f"{CATALOG}.silver"
T_ORDERS = f"{SILVER}.stg_nhanh__orders"
T_LINES = f"{SILVER}.stg_nhanh__order_lines"
T_COMBO = f"{SILVER}.stg_nhanh__order_line_combo_items"

WHOLESALE_DEPOT_IDS = [300001]          # kho Vận hành: đơn xuất từ đây là đơn sỉ
STATUS_SUCCESS = 60                     # "Thành công"
PII_SALT = os.environ.get("PII_SALT", "tlcn-lakehouse")   # salt cho hash khách hàng (đổi được qua biến môi trường)
DEFAULT_LOOKBACK_DAYS = 14              # đơn cũ vẫn đổi trạng thái (hoàn hàng sau 1–3 tuần) → đọc lại 14 ngày

# Chỉ khai báo các trường cần dùng; trường thừa trong JSON bị bỏ qua, trường thiếu thành NULL.
ORDER_SCHEMA = """
  info STRUCT<id: BIGINT, type: INT, depotId: BIGINT, createdAt: BIGINT, updatedAt: BIGINT, status: INT>,
  channel STRUCT<appOrderId: STRING, saleChannel: INT, shopId: STRING>,
  shippingAddress STRUCT<name: STRING, mobile: STRING, address: STRING, cityId: INT, wardId: INT, location: STRING>,
  products ARRAY<STRUCT<id: BIGINT, orderProductId: BIGINT, code: STRING, name: STRING,
                        quantity: DOUBLE, price: DOUBLE, discount: DOUBLE, avgCost: DOUBLE, totalAmount: DOUBLE,
                        combos: ARRAY<STRUCT<id: BIGINT, code: STRING, name: STRING, quantity: DOUBLE>>>>,
  carrier STRUCT<name: STRING, deliveryAt: BIGINT, codFee: DOUBLE, ecomFee: DOUBLE, checkGoods: INT, shipFee: DOUBLE,
                 customerShipFee: DOUBLE, isPartDelivery: INT>,
  payment STRUCT<businessPayment: DOUBLE, codAmount: DOUBLE, transfer: STRUCT<amount: DOUBLE>,
                 deposit: STRUCT<amount: DOUBLE>, credit: STRUCT<amount: DOUBLE>, discount: STRUCT<amount: DOUBLE>,
                 usedPoints: STRUCT<amount: DOUBLE>>
"""
MONEY = "decimal(18,2)"


# ----------------------------------------------------------------------------- tham số, Spark
def parse_args():
    p = argparse.ArgumentParser(description="Bronze nhanh_orders → Silver stg_nhanh__orders/order_lines/combo_items")
    g = p.add_mutually_exclusive_group()
    g.add_argument("--full", action="store_true", help="Đọc toàn bộ Bronze (lần đầu hoặc khi đổi logic)")
    g.add_argument("--start", help="dt nhỏ nhất YYYY-MM-DD")
    p.add_argument("--end", help="dt lớn nhất YYYY-MM-DD (mặc định: dt mới nhất trong Bronze)")
    p.add_argument("--lookback-days", type=int, default=DEFAULT_LOOKBACK_DAYS)
    p.add_argument("--backfill-orders", action="store_true",
                   help="Ghi lại MỌI đơn trong khoảng đọc vào bảng orders (điền cột mới cho đơn cũ), không đụng dòng hàng")
    return p.parse_args()


def build_spark():
    spark = SparkSession.builder.appName("silver_nhanh_orders").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


# ----------------------------------------------------------------------------- bước 1–2: parse + bỏ trùng
def first_version_fields(bronze_orders: DataFrame) -> DataFrame:
    """
    Thông tin thanh toán / vận chuyển LÚC ĐẶT ĐƠN = phiên bản SỚM NHẤT của đơn trong Bronze.
    Không lấy bản mới nhất vì Nhanh sửa các trường này theo kết quả đơn (vd đơn hoàn → codAmount về 0,
    đơn đã giao → đổi "Tự Vận Chuyển" thành hãng thật). Dùng bản mới nhất cho học máy là RÒ RỈ NHÃN.
    """
    p = (bronze_orders.select(F.from_json("data", ORDER_SCHEMA).alias("o"), "_extracted_at")
         .where(F.col("o.info.id").isNotNull()))
    w = Window.partitionBy("o.info.id").orderBy(F.col("o.info.updatedAt").asc(), F.col("_extracted_at").asc())
    f = p.withColumn("_rn", F.row_number().over(w)).where("_rn = 1")
    return f.select(
        F.col("o.info.id").alias("order_id"),
        F.col("o.carrier.name").alias("carrier_name_initial"),
        F.col("o.payment.codAmount").cast(MONEY).alias("cod_amount"),
        (F.coalesce(F.col("o.payment.transfer.amount"), F.lit(0.0)) + F.coalesce(F.col("o.payment.deposit.amount"), F.lit(0.0))
         + F.coalesce(F.col("o.payment.credit.amount"), F.lit(0.0))).cast(MONEY).alias("prepaid_amount"),
        F.coalesce(F.col("o.payment.discount.amount"), F.lit(0.0)).cast(MONEY).alias("order_discount_amount"),
        F.coalesce(F.col("o.payment.usedPoints.amount"), F.lit(0.0)).cast(MONEY).alias("used_points_amount"),
        (F.col("o.carrier.checkGoods") == 1).alias("allow_check_goods"),
        F.col("o.carrier.shipFee").cast(MONEY).alias("ship_fee"),
        F.col("o.carrier.customerShipFee").cast(MONEY).alias("customer_ship_fee"))


def latest_versions(bronze_orders: DataFrame) -> DataFrame:
    """
    Parse JSON và giữ phiên bản mới nhất của mỗi đơn trong khoảng đọc.
    Parse TRƯỚC khi shuffle để không kéo chuỗi JSON lớn qua bước Window (tránh OutOfMemoryError).
    """
    parsed = (bronze_orders
              .select(F.from_json("data", ORDER_SCHEMA).alias("o"), "_extracted_at", "_batch_id")
              .where(F.col("o.info.id").isNotNull()))
    w = Window.partitionBy("o.info.id").orderBy(F.col("o.info.updatedAt").desc(), F.col("_extracted_at").desc())
    return (parsed.withColumn("_rn", F.row_number().over(w))
            .where("_rn = 1").drop("_rn"))


# ----------------------------------------------------------------------------- nguồn cờ (bảng nhỏ)
def deleted_orders(bronze_deleted: DataFrame) -> DataFrame:
    """order_id, deleted_at — mỗi đơn 1 dòng (lấy lần xoá muộn nhất)."""
    return (bronze_deleted
            .select(F.get_json_object("data", "$.id").cast("bigint").alias("order_id"),
                    F.timestamp_seconds(F.get_json_object("data", "$.deletedAt").cast("bigint")).alias("deleted_at"))
            .groupBy("order_id").agg(F.max("deleted_at").alias("deleted_at")))


def return_bill_orders(bronze_bills: DataFrame, bronze_bills_deleted: DataFrame) -> DataFrame:
    """
    Đơn có phiếu NHẬP HOÀN (type=1, mode=1, có orderId), bỏ dòng phiếu đã bị xoá.
    Đơn còn "Thành công" mà có phiếu này = trả hàng một phần (Nhanh không đổi trạng thái đơn).
    """
    deleted_ids = bronze_bills_deleted.select(F.get_json_object("data", "$.id").cast("bigint").alias("line_id"))
    bills = bronze_bills.select(
        F.get_json_object("data", "$.id").cast("bigint").alias("line_id"),
        F.get_json_object("data", "$.type").cast("int").alias("type"),
        F.get_json_object("data", "$.mode").cast("int").alias("mode"),
        F.get_json_object("data", "$.reference.orderId").cast("bigint").alias("order_id"),
        F.get_json_object("data", "$.quantity").cast("double").alias("quantity"))
    return (bills.where("type = 1 AND mode = 1 AND order_id > 0")
            .join(deleted_ids, "line_id", "left_anti")
            .groupBy("order_id").agg(F.sum("quantity").alias("return_bill_qty")))


def gift_product_ids(bronze_gift_list: DataFrame) -> DataFrame:
    """product_id của các SKU trong danh sách quà, lấy từ lần cập nhật file mới nhất."""
    last = bronze_gift_list.agg(F.max("dt").alias("dt"))
    return (bronze_gift_list.join(last, "dt")
            .select(F.get_json_object("data", "$.product_id").cast("bigint").alias("product_id"))
            .distinct())


# ----------------------------------------------------------------------------- bước 3–5: ba bảng Silver
def build_orders(latest: DataFrame, deleted: DataFrame, returns: DataFrame, first: DataFrame) -> DataFrame:
    o = latest
    addr = F.col("o.shippingAddress")
    # Khách hàng: SĐT (đơn Admin) hoặc tên + địa chỉ (đơn sàn) → hash có salt, KHÔNG lưu dạng đọc được
    phone = F.regexp_replace(addr["mobile"], r"\D", "")
    cust_raw = F.concat_ws("|", F.lower(F.trim(addr["name"])),
                           F.when(F.length(phone) > 0, phone).otherwise(F.lower(F.trim(addr["address"]))))
    lines = F.col("o.products")
    df = o.select(
        F.col("o.info.id").alias("order_id"),
        F.col("o.channel.appOrderId").alias("app_order_id"),
        F.col("o.channel.saleChannel").alias("sale_channel_id"),
        F.col("o.channel.shopId").alias("shop_id"),
        F.col("o.info.depotId").alias("depot_id"),
        F.col("o.info.type").alias("order_type"),
        F.col("o.info.status").alias("status_code"),
        F.timestamp_seconds("o.info.createdAt").alias("created_at"),
        F.timestamp_seconds("o.info.updatedAt").alias("updated_at"),
        F.when(F.col("o.carrier.deliveryAt") > 0, F.timestamp_seconds("o.carrier.deliveryAt")).alias("delivered_at"),
        F.col("o.carrier.name").alias("carrier_name"),
        # Hai cột tiền cấp đơn (quy ước đã chốt):
        F.col("o.payment.businessPayment").cast(MONEY).alias("seller_received_amount"),   # "Trả người gửi"
        F.col("o.carrier.codFee").cast(MONEY).alias("platform_fee_amount"),               # "Phí thu tiền hộ" — chỉ đúng Shopee
        F.size(lines).alias("line_count"),
        F.aggregate(lines, F.lit(0.0), lambda acc, x: acc + F.coalesce(x.quantity, F.lit(0.0))).cast("int").alias("item_qty"),
        F.when(addr["name"].isNotNull() | addr["mobile"].isNotNull(),
               F.sha2(F.concat_ws("|", F.lit(PII_SALT), cust_raw), 256)).alias("customer_key"),
        addr["cityId"].alias("ship_city_id"),
        addr["wardId"].alias("ship_ward_id"),
        # Giai đoạn 10 — thông tin thanh toán / giao hàng cho học máy (dự đoán huỷ / hoàn, mua lại).
        # Chỉ lấy TỈNH (phần cuối "Phường …, Tỉnh …"), không lưu phường / địa chỉ (PII).
        F.trim(F.element_at(F.split(addr["location"], ","), -1)).alias("ship_province"),
        F.col("_batch_id").alias("_bronze_batch_id"),
        F.col("_extracted_at").alias("_bronze_extracted_at"),
    )
    df = df.join(first, "order_id", "left")                           # thanh toán / vận chuyển lúc đặt đơn
    df = df.withColumn("payment_method", F.when(F.col("cod_amount") > 0,
                                                F.when(F.col("prepaid_amount") > 0, F.lit("ket_hop")).otherwise(F.lit("cod")))
                       .otherwise(F.lit("tra_truoc")))
    df = (df.withColumn("created_date", F.to_date("created_at"))   # session timezone = Asia/Ho_Chi_Minh → ngày VN
            .withColumn("is_wholesale", F.col("depot_id").isin(WHOLESALE_DEPOT_IDS))
            .withColumn("is_negative_received", F.col("seller_received_amount") < 0)
            .join(deleted, "order_id", "left")
            .withColumn("is_deleted", F.col("deleted_at").isNotNull())
            .join(returns, "order_id", "left")
            .withColumn("has_return_bill", F.col("return_bill_qty").isNotNull())
            .withColumn("has_partial_return", F.col("has_return_bill") & (F.col("status_code") == STATUS_SUCCESS))
            .drop("return_bill_qty")
            .withColumn("_silver_loaded_at", F.current_timestamp()))
    return df.select(*ORDER_COLUMNS)


def build_lines(latest: DataFrame, gifts: DataFrame) -> DataFrame:
    """
    Explode products: 1 dòng / sản phẩm.
    revenue_amount = giá bán × SL − chiết khấu SP (quy ước đã chốt).
    Lưu ý: `discount` của Nhanh là chiết khấu TRÊN 1 ĐƠN VỊ (đã kiểm bằng dữ liệu mẫu: totalAmount = (price − discount) × quantity),
    nên chiết khấu của dòng = discount × quantity.
    """
    ex = latest.select(
        F.col("o.info.id").alias("order_id"),
        F.to_date(F.timestamp_seconds("o.info.createdAt")).alias("created_date"),
        F.posexplode("o.products").alias("pos", "p"))
    qty = F.col("p.quantity")
    price = F.col("p.price")
    disc = F.coalesce(F.col("p.discount"), F.lit(0.0)) * qty      # chiết khấu cả dòng
    df = ex.select(
        F.col("p.orderProductId").alias("order_line_id"),
        "order_id",
        (F.col("pos") + 1).alias("line_no"),
        F.col("p.id").alias("product_id"),
        F.col("p.code").alias("sku_code"),
        F.col("p.name").alias("product_name"),
        qty.cast("int").alias("quantity"),
        price.cast(MONEY).alias("unit_price"),
        (price * qty).cast(MONEY).alias("gross_amount"),
        disc.cast(MONEY).alias("discount_amount"),
        (price * qty - disc).cast(MONEY).alias("revenue_amount"),
        F.col("p.totalAmount").cast(MONEY).alias("nhanh_total_amount"),   # chỉ để truy vết, không dùng tính doanh thu
        F.col("p.avgCost").cast(MONEY).alias("avg_cost"),
        (F.col("p.avgCost") * qty).cast(MONEY).alias("cost_amount"),
        (F.size(F.coalesce(F.col("p.combos"), F.array())) > 0).alias("is_combo"),
        "created_date")
    gifts = gifts.withColumn("is_gift", F.lit(True))
    return (df.join(F.broadcast(gifts), "product_id", "left")
              .withColumn("is_gift", F.coalesce("is_gift", F.lit(False)))
              .withColumn("_silver_loaded_at", F.current_timestamp())
              .select(*LINE_COLUMNS))


def build_combo_items(latest: DataFrame) -> DataFrame:
    """Tách combo thành SKU con theo thành phần GHI TRONG ĐƠN (lúc bán), không theo danh mục combo hiện tại."""
    ex = latest.select(
        F.col("o.info.id").alias("order_id"),
        F.to_date(F.timestamp_seconds("o.info.createdAt")).alias("created_date"),
        F.explode("o.products").alias("p"))
    ex = ex.select("order_id", "created_date", "p", F.explode("p.combos").alias("c"))
    return ex.select(
        F.col("p.orderProductId").alias("order_line_id"),
        "order_id",
        F.col("p.id").alias("combo_product_id"),
        F.col("p.code").alias("combo_sku_code"),
        F.col("c.id").alias("component_product_id"),
        F.col("c.code").alias("component_sku_code"),
        F.col("c.name").alias("component_name"),
        F.col("c.quantity").cast("int").alias("qty_per_combo"),
        (F.col("c.quantity") * F.col("p.quantity")).cast("int").alias("component_quantity"),
        "created_date",
        F.current_timestamp().alias("_silver_loaded_at"))


# Cột thêm ở giai đoạn 10 (bảng đã có → ALTER TABLE ADD COLUMN trong ensure_tables, rồi chạy --full --backfill-orders)
NEW_ORDER_COLUMNS = ["ship_province", "payment_method", "cod_amount", "prepaid_amount", "order_discount_amount",
                     "used_points_amount", "allow_check_goods", "ship_fee", "customer_ship_fee", "carrier_name_initial"]
NEW_ORDER_DDL = {"ship_province": "STRING", "payment_method": "STRING", "cod_amount": "DECIMAL(18,2)",
                 "prepaid_amount": "DECIMAL(18,2)", "order_discount_amount": "DECIMAL(18,2)",
                 "used_points_amount": "DECIMAL(18,2)", "allow_check_goods": "BOOLEAN", "ship_fee": "DECIMAL(18,2)",
                 "customer_ship_fee": "DECIMAL(18,2)", "carrier_name_initial": "STRING"}

INITIAL_COLUMNS = ["carrier_name_initial", "cod_amount", "prepaid_amount", "order_discount_amount", "used_points_amount",
                   "allow_check_goods", "ship_fee", "customer_ship_fee"]

ORDER_COLUMNS = ["order_id", "app_order_id", "sale_channel_id", "shop_id", "depot_id", "order_type", "status_code",
                 "created_at", "created_date", "updated_at", "delivered_at", "carrier_name",
                 "seller_received_amount", "platform_fee_amount", "line_count", "item_qty", "customer_key",
                 "ship_city_id", "ship_ward_id", "is_wholesale", "is_negative_received", "is_deleted", "deleted_at",
                 "has_return_bill", "has_partial_return", "_bronze_batch_id", "_bronze_extracted_at", "_silver_loaded_at",
                 *NEW_ORDER_COLUMNS]
LINE_COLUMNS = ["order_line_id", "order_id", "line_no", "product_id", "sku_code", "product_name", "quantity", "unit_price",
                "gross_amount", "discount_amount", "revenue_amount", "nhanh_total_amount", "avg_cost", "cost_amount",
                "is_combo", "is_gift", "created_date", "_silver_loaded_at"]

DDL = {
    T_ORDERS: """
        order_id BIGINT, app_order_id STRING, sale_channel_id INT, shop_id STRING, depot_id BIGINT, order_type INT,
        status_code INT, created_at TIMESTAMP, created_date DATE, updated_at TIMESTAMP, delivered_at TIMESTAMP,
        carrier_name STRING, seller_received_amount DECIMAL(18,2), platform_fee_amount DECIMAL(18,2),
        line_count INT, item_qty INT, customer_key STRING, ship_city_id INT, ship_ward_id INT,
        is_wholesale BOOLEAN, is_negative_received BOOLEAN, is_deleted BOOLEAN, deleted_at TIMESTAMP,
        has_return_bill BOOLEAN, has_partial_return BOOLEAN,
        _bronze_batch_id STRING, _bronze_extracted_at TIMESTAMP, _silver_loaded_at TIMESTAMP,
        ship_province STRING, payment_method STRING, cod_amount DECIMAL(18,2), prepaid_amount DECIMAL(18,2),
        order_discount_amount DECIMAL(18,2), used_points_amount DECIMAL(18,2), allow_check_goods BOOLEAN,
        ship_fee DECIMAL(18,2), customer_ship_fee DECIMAL(18,2), carrier_name_initial STRING""",
    T_LINES: """
        order_line_id BIGINT, order_id BIGINT, line_no INT, product_id BIGINT, sku_code STRING, product_name STRING,
        quantity INT, unit_price DECIMAL(18,2), gross_amount DECIMAL(18,2), discount_amount DECIMAL(18,2),
        revenue_amount DECIMAL(18,2), nhanh_total_amount DECIMAL(18,2), avg_cost DECIMAL(18,2), cost_amount DECIMAL(18,2),
        is_combo BOOLEAN, is_gift BOOLEAN, created_date DATE, _silver_loaded_at TIMESTAMP""",
    T_COMBO: """
        order_line_id BIGINT, order_id BIGINT, combo_product_id BIGINT, combo_sku_code STRING,
        component_product_id BIGINT, component_sku_code STRING, component_name STRING,
        qty_per_combo INT, component_quantity INT, created_date DATE, _silver_loaded_at TIMESTAMP""",
}


# ----------------------------------------------------------------------------- ghi Iceberg
def ensure_tables(spark):
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {SILVER}")
    for table, cols in DDL.items():
        spark.sql(f"""
            CREATE TABLE IF NOT EXISTS {table} ({cols})
            USING iceberg
            PARTITIONED BY (months(created_date))
            TBLPROPERTIES ('write.format.default'='parquet', 'write.parquet.compression-codec'='zstd',
                           'format-version'='2')
        """)
    # bảng orders tạo từ trước giai đoạn 10 → thêm cột mới (Iceberg đổi schema không cần ghi lại dữ liệu)
    have = {f.name for f in spark.table(T_ORDERS).schema.fields}
    for col, typ in NEW_ORDER_DDL.items():
        if col not in have:
            spark.sql(f"ALTER TABLE {T_ORDERS} ADD COLUMN {col} {typ}")
            print(f"  + thêm cột {col} vào {T_ORDERS}")


def changed_orders(spark, orders: DataFrame) -> DataFrame:
    """Chỉ giữ đơn mới hoặc có phiên bản mới hơn bản đang có ở Silver (tránh ghi lại vô ích)."""
    cur = spark.table(T_ORDERS).select("order_id", F.col("updated_at").alias("_cur_updated_at"))
    return (orders.join(cur, "order_id", "left")
            .where(F.col("_cur_updated_at").isNull() | (F.col("updated_at") > F.col("_cur_updated_at")))
            .drop("_cur_updated_at"))


RETRY_MARKERS = ("database is locked", "SQLITE_BUSY", "Service failed: 500", "CommitFailedException")


def with_retry(what, fn, attempts=4):
    """
    Chạy một thao tác ghi Iceberg, thử lại khi catalog bận.
    Commit thất bại thì bảng KHÔNG đổi (Iceberg chỉ chuyển snapshot khi commit thành công), nên chạy lại an toàn.
    Lỗi đã gặp: iceberg-rest dùng SQLite trả 500 "[SQLITE_BUSY] database is locked" khi đang có request khác.
    """
    for i in range(1, attempts + 1):
        try:
            return fn()
        except Exception as e:  # py4j bọc lỗi Java thành Exception chung
            msg = str(e)
            if i < attempts and any(m in msg for m in RETRY_MARKERS):
                wait = 10 * i
                print(f"  [thử lại] {what}: catalog bận (lần {i}/{attempts - 1}), chờ {wait} giây...")
                time.sleep(wait)
                continue
            raise


def write_orders(spark, upd: DataFrame):
    upd.createOrReplaceTempView("upd_orders")
    with_retry("MERGE orders", lambda: spark.sql(f"""
        MERGE INTO {T_ORDERS} t
        USING upd_orders s
        ON t.order_id = s.order_id
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """))


def replace_children(spark, table, changed_ids: DataFrame, rows: DataFrame, first_load: bool):
    """Dòng hàng / combo của đơn thay đổi: xoá hết rồi ghi lại (số dòng của đơn có thể đổi giữa các phiên bản)."""
    if not first_load:
        changed_ids.createOrReplaceTempView("changed_ids")
        with_retry(f"xoá dòng cũ {table}", lambda: spark.sql(f"""
            MERGE INTO {table} t
            USING changed_ids s
            ON t.order_id = s.order_id
            WHEN MATCHED THEN DELETE
        """))
    with_retry(f"ghi {table}", lambda: rows.writeTo(table).append())


def refresh_flags(spark, deleted: DataFrame, returns: DataFrame) -> int:
    """
    Nhật ký xoá và phiếu nhập hoàn có thể đến SAU khi đơn đã vào Silver (đơn không đổi updatedAt),
    nên mỗi lần chạy tính lại cờ cho các đơn liên quan.

    Chỉ MERGE những đơn có cờ THẬT SỰ đổi. Lý do: MERGE copy-on-write của Iceberg ghi lại mọi file chứa
    dòng khớp điều kiện ON, kể cả khi điều kiện WHEN không đúng → nếu MERGE thẳng nguồn cờ (~12 nghìn đơn
    rải khắp các tháng) thì lần nào cũng ghi lại gần như cả bảng. Trả về số đơn đã cập nhật.
    """
    src = (deleted.join(returns, "order_id", "full")
           .select("order_id", F.col("deleted_at").alias("n_deleted_at"),
                   F.col("return_bill_qty").isNotNull().alias("n_has_return_bill")))
    cur = spark.table(T_ORDERS).select("order_id", "status_code", "is_deleted", "deleted_at",
                                       "has_return_bill", "has_partial_return")
    # đơn cần xét: có trong nguồn cờ, hoặc đang bật cờ (để tắt nếu nguồn không còn)
    cand = (src.select("order_id")
            .unionByName(cur.where("is_deleted OR has_return_bill").select("order_id"))
            .distinct())
    diff = (cand.join(cur, "order_id").join(src, "order_id", "left")
            .withColumn("n_is_deleted", F.col("n_deleted_at").isNotNull())
            .withColumn("n_has_return_bill", F.coalesce("n_has_return_bill", F.lit(False)))
            .withColumn("n_has_partial_return", F.col("n_has_return_bill") & (F.col("status_code") == STATUS_SUCCESS))
            .where((F.col("is_deleted") != F.col("n_is_deleted"))
                   | ~F.col("deleted_at").eqNullSafe(F.col("n_deleted_at"))
                   | (F.col("has_return_bill") != F.col("n_has_return_bill"))
                   | (F.col("has_partial_return") != F.col("n_has_partial_return")))
            .select("order_id", "n_is_deleted", "n_deleted_at", "n_has_return_bill", "n_has_partial_return")
            .persist())
    n = diff.count()
    if n:
        diff.createOrReplaceTempView("flag_diff")
        with_retry("cập nhật cờ", lambda: spark.sql(f"""
            MERGE INTO {T_ORDERS} t
            USING flag_diff s
            ON t.order_id = s.order_id
            WHEN MATCHED THEN UPDATE SET
                t.is_deleted = s.n_is_deleted,
                t.deleted_at = s.n_deleted_at,
                t.has_return_bill = s.n_has_return_bill,
                t.has_partial_return = s.n_has_partial_return,
                t._silver_loaded_at = current_timestamp()
        """))
    diff.unpersist()
    return n


# ----------------------------------------------------------------------------- main
def main():
    args = parse_args()
    spark = build_spark()
    t0 = time.perf_counter()
    ensure_tables(spark)

    bronze = spark.table(f"{BRONZE}.nhanh_orders")
    if args.full:
        scope = "toàn bộ"
    else:
        end = date.fromisoformat(args.end) if args.end else bronze.agg(F.max("dt")).first()[0]
        start = date.fromisoformat(args.start) if args.start else end - timedelta(days=args.lookback_days)
        bronze = bronze.where(F.col("dt").between(F.lit(start), F.lit(end)))
        scope = f"{start} → {end}"

    latest = latest_versions(bronze).persist()
    deleted = deleted_orders(spark.table(f"{BRONZE}.nhanh_orders_deleted")).persist()
    returns = return_bill_orders(spark.table(f"{BRONZE}.nhanh_inventory_bills"),
                                 spark.table(f"{BRONZE}.nhanh_inventory_bills_deleted")).persist()
    gifts = gift_product_ids(spark.table(f"{BRONZE}.manual_gift_list"))

    first_load = spark.table(T_ORDERS).limit(1).count() == 0
    first = first_version_fields(bronze)
    orders = build_orders(latest, deleted, returns, first)
    if not first_load and not args.backfill_orders:
        # chạy tăng dần: khoảng đọc có thể không chứa phiên bản đầu của đơn cũ → giữ giá trị "lúc đặt" đã lưu ở Silver
        old = spark.table(T_ORDERS).select("order_id", *[F.col(c).alias(f"_old_{c}") for c in INITIAL_COLUMNS])
        orders = orders.join(old, "order_id", "left")
        for c in INITIAL_COLUMNS:
            orders = orders.withColumn(c, F.coalesce(F.col(f"_old_{c}"), F.col(c))).drop(f"_old_{c}")
        orders = orders.withColumn("payment_method", F.when(F.col("cod_amount") > 0,
                                   F.when(F.col("prepaid_amount") > 0, F.lit("ket_hop")).otherwise(F.lit("cod")))
                                   .otherwise(F.lit("tra_truoc"))).select(*ORDER_COLUMNS)
    if args.backfill_orders and not first_load:
        upd = orders.persist()
        n_upd = upd.count()
        print(f"  backfill: ghi lại {n_upd:,} đơn (chỉ bảng orders)")
        write_orders(spark, upd)
        n_upd = 0                                     # không ghi lại dòng hàng / combo
    else:
        upd = (orders if first_load else changed_orders(spark, orders)).persist()
        n_upd = upd.count()

    if n_upd:
        ids = upd.select("order_id")
        latest_upd = latest.join(ids.withColumnRenamed("order_id", "_id"), F.col("o.info.id") == F.col("_id"), "left_semi")
        write_orders(spark, upd)
        replace_children(spark, T_LINES, ids, build_lines(latest_upd, gifts), first_load)
        replace_children(spark, T_COMBO, ids, build_combo_items(latest_upd), first_load)
    n_flags = refresh_flags(spark, deleted, returns)

    o = spark.table(T_ORDERS)
    stats = o.agg(F.count(F.lit(1)).alias("n"),
                  F.sum(F.col("is_deleted").cast("int")).alias("deleted"),
                  F.sum(F.col("is_wholesale").cast("int")).alias("wholesale"),
                  F.sum(F.col("has_partial_return").cast("int")).alias("partial"),
                  F.sum(F.col("is_negative_received").cast("int")).alias("neg")).first()
    print(f"\nsilver nhanh orders — khoảng đọc Bronze: {scope}")
    print(f"  Đơn ghi mới/cập nhật lần này : {n_upd:,}")
    print(f"  Đơn được cập nhật lại cờ     : {n_flags:,}")
    print(f"  {T_ORDERS:<52} {stats['n']:>9,} đơn")
    print(f"  {T_LINES:<52} {spark.table(T_LINES).count():>9,} dòng")
    print(f"  {T_COMBO:<52} {spark.table(T_COMBO).count():>9,} dòng")
    print(f"  Cờ: xoá {stats['deleted']}, sỉ {stats['wholesale']:,}, trả một phần {stats['partial']:,}, "
          f"nhận âm {stats['neg']:,}")
    print(f"  Thời gian: {time.perf_counter() - t0:,.1f} giây")
    spark.stop()


if __name__ == "__main__":
    main()
