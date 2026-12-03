# Pipeline dữ liệu: Landing → Bronze → Silver

Tài liệu ghi lại **những gì đã làm** ở tầng dữ liệu, **mỗi file code để làm gì**, và **Silver đã làm sạch những gì**. Đọc cùng `HUONG_DAN_BAN_GIAO.md` (hạ tầng) và `dataset/README.md` (bộ dữ liệu giả lập).

Cập nhật: 03/12/2026 — dataset v2, toàn bộ tầng Silver (đơn hàng, tồn kho, danh mục, Shopee).

---

## 1. Các file code đã viết

| File | Tầng | Chạy ở đâu | Ý nghĩa |
|---|---|---|---|
| `pipelines/ingest/replay_landing.py` | Landing | Windows (Python trong `.venv`) | Đóng vai **extractor**: chép file `*.jsonl.gz` từ `D:\TLCN\dataset` lên bucket `landing`, giữ nguyên đường dẫn `source=/entity=/dt=`. Không sửa nội dung. Chạy lại chỉ ghi đè (idempotent). Tự kiểm tra số file trên MinIO sau khi đẩy. |
| `pipelines/ingest/requirements.txt` | Landing | — | `boto3`, `python-dotenv` cho script trên. |
| `jobs/bronze_ingest.py` | Bronze | Spark (`spark-submit`) | Đọc file landing của **một** `source/entity`, tách phần "phong bì" (`_source`, `_batch_id`, `_extracted_at`, `_request`), giữ payload `data` **nguyên chuỗi JSON**, thêm `_file`, `_ingested_at`. Ghi bảng `bronze.<source>_<entity>` partition theo `dt` bằng `overwritePartitions` → chạy lại không nhân đôi. Dòng hỏng (thiếu phong bì) thì dừng job. |
| `scripts/reload_landing_bronze.ps1` | Landing + Bronze | PowerShell | Nạp lại toàn bộ: xoá landing → replay → Bronze cho mọi entity (đọc danh sách từ `dataset/_reference/summary.json`) → đếm số dòng bằng Trino và so với `summary.json`. Tuỳ chọn `-SkipLanding`, `-Only`, `-VerifyOnly`. |
| `jobs/silver_orders.py` | Silver | Spark (`spark-submit`) | Làm sạch đơn hàng Nhanh: 3 bảng `stg_nhanh__orders`, `stg_nhanh__order_lines`, `stg_nhanh__order_line_combo_items`. Ghi incremental bằng MERGE. Chi tiết ở mục 3. |
| `jobs/silver_common.py` | Silver | (thư viện) | Hàm dùng chung cho 3 job dưới: tạo Spark, `with_retry` (thử lại khi catalog bận), `latest_snapshot` (lấy lần chụp mới nhất), `latest_per_key` (bỏ trùng), `replace_table` (ghi đè cả bảng), `null_if`, `js` (đọc trường JSON). Không chạy trực tiếp. |
| `jobs/silver_inventory.py` | Silver | Spark | Tồn kho SKU × kho × ngày và dòng phiếu kho (cờ `is_deleted`); cuối job đối soát tồn = Σ phiếu. Mục 4. |
| `jobs/silver_catalog.py` | Silver | Spark | Sản phẩm, combo (bản hiện tại + lịch sử), kho, thương hiệu, danh mục Nhanh và 7 file nhập tay. Mục 5. |
| `jobs/silver_shopee.py` | Silver | Spark | Hiệu quả sản phẩm (listing + phân loại), quảng cáo (chiến dịch + tổng ngày), đánh giá. Mục 6. |
| `scripts/run_silver.sh` | Silver | Git Bash | Chạy 4 job Silver theo thứ tự, tự đặt `MSYS_NO_PATHCONV=1`. Log đầy đủ lưu ở `logs/silver/<thời điểm>/`, màn hình chỉ hiện kết quả; cuối cùng báo job nào lỗi. `--full` để tính lại toàn bộ. |

Quy ước đặt tên bảng Silver theo dự án thật: `stg_<nguồn>__<thực thể>` (2 dấu gạch dưới giữa nguồn và thực thể).

## 2. Bronze — trạng thái hiện tại (dataset v2)

21 bảng trong namespace `lakehouse.bronze`, số dòng khớp 100% với `dataset/_reference/summary.json` (đã kiểm 03/12/2026).

| Bảng | Số dòng | Bảng | Số dòng |
|---|---|---|---|
| `nhanh_orders` | 504.333 | `shopee_product_performance` | 170.153 |
| `nhanh_inventory` | 237.574 | `shopee_reviews` | 44.047 |
| `nhanh_inventory_bills` | 261.697 | `shopee_ads_campaign_daily` | 45.640 |
| `nhanh_inventory_bills_deleted` | 563 | `shopee_ads_daily_summary` | 978 |
| `nhanh_orders_deleted` | 14 | `manual_shop` | 93 |
| `nhanh_products` | 11.486 | `manual_gift_list` | 6 |
| `nhanh_combos` | 2.819 | `manual_lead_time` | 3.096 |
| `nhanh_categories` | 1.392 | `manual_purchase_orders` | 1.898 |
| `nhanh_brands` | 2.400 | `manual_category` | 330 |
| `nhanh_depots` | 226 | `manual_product_category` | 2.738 |
| | | `manual_shopee_listing_map` | 4.224 |

Mọi bảng Bronze có cùng 9 cột: `_source, _entity, _batch_id, _extracted_at, _request, data, _file, _ingested_at, dt`.

**Bài học khi làm Bronze:** lần đầu 4 bảng lớn bị `OutOfMemoryError` vì Iceberg mặc định shuffle theo `dt` trước khi ghi, dồn chuỗi JSON lớn vào vài task. Đã sửa bằng `write.distribution-mode = none` + `write.spark.fanout.enabled = true` (mỗi file landing chỉ thuộc 1 `dt` nên không cần shuffle) và `persist(DISK_ONLY)` thay `cache()`.

---

## 3. Silver đơn hàng — `jobs/silver_orders.py`

### 3.1 Vào / ra

```
bronze.nhanh_orders ──────────────┐
bronze.nhanh_orders_deleted ──────┤  (cờ is_deleted)
bronze.nhanh_inventory_bills ─────┤  (cờ has_partial_return)
bronze.nhanh_inventory_bills_deleted
bronze.manual_gift_list ──────────┘  (cờ is_gift)
        │  silver_orders.py
        ▼
silver.stg_nhanh__orders                  1 dòng / đơn
silver.stg_nhanh__order_lines             1 dòng / sản phẩm trong đơn
silver.stg_nhanh__order_line_combo_items  1 dòng / SKU con của combo
```

Cả 3 bảng là Iceberg format v2, partition `months(created_date)`, Parquet + ZSTD.

### 3.2 Các bước làm sạch

| # | Bước | Làm gì | Vì sao |
|---|---|---|---|
| 1 | **Parse JSON** | `from_json(data, ORDER_SCHEMA)`; schema chỉ khai báo trường cần dùng | Bronze giữ chuỗi JSON nguyên vẹn. Parse **trước** khi shuffle để không kéo chuỗi lớn qua bước Window (bài học OOM ở Bronze). Trường thừa bị bỏ qua, trường thiếu thành NULL nên API thêm trường không làm vỡ job. |
| 2 | **Bỏ trùng phiên bản** | `ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY updatedAt DESC, _extracted_at DESC)`, giữ `rn = 1` | Nhanh trả lại cả đơn mỗi lần đổi trạng thái → 504.333 bản ghi cho 192.339 đơn (~2,6 phiên bản/đơn). |
| 3 | **Chuẩn hoá kiểu và tên** | snake_case; Unix time → `TIMESTAMP`; `created_date` theo giờ VN (session timezone `Asia/Ho_Chi_Minh`); tiền → `DECIMAL(18,2)` | Thống nhất cho Gold; tiền dùng DECIMAL để cộng không sai số như DOUBLE. |
| 4 | **Bỏ thông tin cá nhân** | Không giữ tên, SĐT, địa chỉ. Chỉ giữ `customer_key = SHA-256(salt + tên + SĐT hoặc địa chỉ)`, `ship_city_id`, `ship_ward_id` | Vẫn đếm khách quay lại (RFM/cohort) mà không lộ PII. Salt lấy từ biến môi trường `PII_SALT` để không dò ngược được SĐT. |
| 5 | **Tiền cấp đơn: chỉ 2 cột** | `seller_received_amount` = `payment.businessPayment` ("Trả người gửi"); `platform_fee_amount` = `carrier.codFee` ("Phí thu tiền hộ") | Theo quy ước đã chốt. Phí này **chỉ đúng cho Shopee**; TikTok trên Nhanh ghi sai (~4–5%) → Gold thay bằng tỉ lệ giả định. |
| 6 | **Doanh thu dòng** | `gross_amount = price × quantity`; `discount_amount = discount × quantity`; `revenue_amount = gross − discount`; `nhanh_total_amount` giữ để truy vết | `discount` của Nhanh là chiết khấu **trên 1 đơn vị** (kiểm bằng dữ liệu mẫu: `totalAmount = (price − discount) × quantity`). Nếu trừ thẳng `discount` một lần thì doanh thu TikTok bị thừa. Sau khi sửa: 0/235.330 dòng lệch quá 1đ so với `totalAmount`. |
| 7 | **Tách combo theo thành phần LÚC BÁN** | `explode(products[].combos)` → `component_quantity = qty_per_combo × quantity` | Combo có thể đổi thành phần (VD combo `TMR-CMB-DAILY11` thay `TMR-TUI-D1H` bằng `TMR-OL-N35D` từ 01/08/2026). Đơn cũ phải trừ đúng SKU con của ngày bán, nên không lấy thành phần từ danh mục combo hiện tại. |
| 8 | **Gắn cờ** | xem 3.3 | Gold và email cảnh báo dùng cờ thay vì tự tính lại. |
| 9 | **Ghi incremental** | Xem 3.4 | Đơn đổi trạng thái sau nhiều ngày; chỉ ghi phần thay đổi. |

### 3.3 Các cờ

| Cờ | Bảng | Định nghĩa | Số đơn/dòng (full) |
|---|---|---|---|
| `is_wholesale` | orders | `depot_id = 300001` (kho Vận hành) | 477 đơn |
| `is_negative_received` | orders | `seller_received_amount < 0` — toàn bộ là đơn Admin (giao bù, sỉ): tiền thu ngoài Nhanh, chỉ còn phí ship trừ vào | 1.019 đơn |
| `is_deleted`, `deleted_at` | orders | Có trong `nhanh_orders_deleted` | 14 đơn |
| `has_return_bill` | orders | Có phiếu kho `type=1, mode=1` trỏ tới đơn (bỏ dòng phiếu đã xoá) | 11.930 đơn |
| `has_partial_return` | orders | `has_return_bill` **và** đơn vẫn `status = 60` — Nhanh không đổi trạng thái khi khách trả một phần | 2.444 đơn |
| `is_combo` | lines | Dòng có mảng `combos` | 21.509 dòng |
| `is_gift` | lines | `product_id` có trong `manual_gift_list` (lần cập nhật mới nhất) | 1.952 dòng, trong đó 1.155 dòng có giá > 0 |

Silver **không** đổi doanh thu dòng quà về 0 — Silver giữ đúng dữ liệu nguồn. Quy tắc "doanh thu quà = 0" (D01) áp ở Gold dựa vào `is_gift`.

Cách nhận biết trả hàng một phần không dựa vào `description` của phiếu (dữ liệu thật không có), mà dựa vào: có phiếu nhập hoàn **nhưng** đơn vẫn "Thành công".

### 3.4 Ghi incremental

1. Mặc định đọc Bronze **14 ngày gần nhất** (tính từ `dt` mới nhất). `--full` đọc toàn bộ; `--start/--end` chọn khoảng.
2. So với Silver hiện có: chỉ giữ đơn **mới** hoặc có `updated_at` **mới hơn** bản đang có.
3. `MERGE INTO stg_nhanh__orders` theo `order_id` (UPDATE nếu có, INSERT nếu chưa).
4. Dòng hàng và combo của các đơn thay đổi: `MERGE ... WHEN MATCHED THEN DELETE` rồi `append` lại (số dòng của một đơn có thể đổi giữa các phiên bản nên không MERGE từng dòng).
5. **Làm mới cờ đến muộn:** nhật ký xoá và phiếu nhập hoàn có thể đến **sau** khi đơn đã vào Silver mà đơn không đổi `updatedAt`. Mỗi lần chạy, job tính lại `is_deleted`, `has_return_bill`, `has_partial_return` cho các đơn liên quan, **so với giá trị đang có, và chỉ MERGE những đơn có cờ thật sự đổi**. Không có gì đổi thì không commit.
6. **Thử lại khi catalog bận:** mọi thao tác ghi đi qua hàm `with_retry` — gặp lỗi `database is locked` / `500` / `CommitFailedException` thì chờ 10, 20, 30 giây rồi chạy lại. An toàn vì commit thất bại thì bảng không đổi.

Đơn đang bật cờ mà nguồn không còn (VD dòng phiếu nhập hoàn bị xoá sau đó) cũng được xét, nên cờ tự tắt đúng.

**Bài học khi chạy lần 2 (03/12/2026):**
- Lỗi `ServiceFailureException: Service failed: 500` khi commit; log `iceberg-rest` cho thấy `[SQLITE_BUSY] The database file is locked`. Catalog lưu bằng SQLite, chỉ cho một bên ghi; catalog mặc định mở 2 kết nối DB nên các request tự khoá nhau. Sửa ở `docker-compose.yml`: `CATALOG_CLIENTS: "1"`, thêm `journal_mode=WAL&busy_timeout=30000` vào `CATALOG_URI`. Môi trường thật nên dùng Postgres cho catalog.
- Lần `--full` đầu, bước làm mới cờ ghi lại cả 192.339 đơn dù không cờ nào đổi: MERGE copy-on-write của Iceberg ghi lại **mọi file chứa dòng khớp ON**, không quan tâm điều kiện `WHEN`. Sửa bằng cách lọc trước các đơn có cờ đổi.

### 3.5 Cột của từng bảng

**`stg_nhanh__orders`** — 1 dòng / đơn

| Cột | Nguồn / ý nghĩa |
|---|---|
| `order_id` | `info.id` (khoá) |
| `app_order_id` | Mã đơn trên sàn (`channel.appOrderId`) — nối với review Shopee |
| `sale_channel_id` | 42 Shopee, 48 TikTok, 1 Admin |
| `shop_id`, `depot_id`, `order_type` | Shop sàn, kho xuất, loại đơn |
| `status_code` | Mã trạng thái Nhanh. Tên/nhóm/cờ trạng thái sẽ lấy từ seed `seed_nhanh_order_status` ở dbt |
| `created_at`, `created_date`, `updated_at`, `delivered_at` | Thời điểm (TIMESTAMP), ngày tạo theo giờ VN |
| `carrier_name` | Đơn vị vận chuyển |
| `seller_received_amount`, `platform_fee_amount` | Hai cột tiền cấp đơn (mục 3.2 bước 5) |
| `line_count`, `item_qty` | Số dòng, tổng số lượng |
| `customer_key` | Hash khách hàng (không PII) |
| `ship_city_id`, `ship_ward_id` | Vị trí giao ở mức tỉnh/phường |
| các cờ | mục 3.3 |
| `_bronze_batch_id`, `_bronze_extracted_at`, `_silver_loaded_at` | Truy vết lần lấy dữ liệu và lần nạp Silver |

**`stg_nhanh__order_lines`** — 1 dòng / sản phẩm trong đơn

`order_line_id` (khoá, `orderProductId`), `order_id`, `line_no`, `product_id`, `sku_code`, `product_name`, `quantity`, `unit_price`, `gross_amount`, `discount_amount`, `revenue_amount`, `nhanh_total_amount` (chỉ truy vết), `avg_cost`, `cost_amount` (= giá vốn BQ × SL, chỉ tham khảo), `is_combo`, `is_gift`, `created_date`, `_silver_loaded_at`.

**`stg_nhanh__order_line_combo_items`** — 1 dòng / SKU con

`order_line_id`, `order_id`, `combo_product_id`, `combo_sku_code`, `component_product_id`, `component_sku_code`, `component_name`, `qty_per_combo`, `component_quantity`, `created_date`, `_silver_loaded_at`.

Việc **phân bổ doanh thu combo** xuống SKU con (theo tỉ lệ giá lẻ) để ở bước Gold, không làm ở Silver.

### 3.6 Số mong đợi sau khi chạy `--full`

Tính bằng hai cách độc lập (Python thuần đọc file dataset, và PySpark chạy chính các hàm trong `silver_orders.py`) — khớp 100%.

| Chỉ số | Giá trị |
|---|---|
| `stg_nhanh__orders` | **192.339** đơn (không trùng `order_id`) |
| `stg_nhanh__order_lines` | **235.330** dòng |
| `stg_nhanh__order_line_combo_items` | **49.267** dòng (tổng `component_quantity` = 87.210) |
| Khách hàng khác nhau (`customer_key`) | 147.778 |
| Σ `revenue_amount` | 14.625.919.906,94 |
| Σ `nhanh_total_amount` | 14.625.919.900,00 (lệch 6,94đ do giá lẻ thập phân của Shopee) |
| Σ `seller_received_amount` | 10.718.248.945 |
| Σ `platform_fee_amount` | 2.469.989.955 |
| Đơn theo trạng thái | 60: 160.417 · 63: 15.097 · 74: 6.580 · 64: 3.946 · 72: 2.912 · 68: 1.613 · 59: 808 · 58: 733 · 56: 148 · 71: 56 · 61: 16 · 54: 9 · 43: 4 |

### 3.7 Ví dụ

| Đơn | Tình huống | Silver thể hiện |
|---|---|---|
| 310896025 (TikTok) | Chiết khấu theo đơn vị | Dòng 1: 3 × 37.900 = 113.700; chiết khấu 6.000/cái × 3 = 18.000 → `revenue_amount` 95.700 = `nhanh_total_amount` |
| 482406277 (Shopee, 27/05/2026) | Quà tự động có giá | Dòng 2 `TMR-MT-QTH`: `unit_price` 25.900, `is_gift = true` → Gold tính doanh thu 0 |
| 518351868 (Shopee, 01/10/2026) | Trả hàng một phần | `status_code = 60`, `has_return_bill = true`, `has_partial_return = true` |
| 518540961 (Admin, kho 300001) | Đơn sỉ | `is_wholesale = true`, 50 + 20 sản phẩm/dòng; `seller_received_amount = −30.000` → `is_negative_received = true` |
| 471646964 (Admin, kho 300001) | Đơn sỉ kẹt | `status_code = 59` (Đang chuyển) từ 14/04/2026, không có `delivered_at` |
| 345441524 (Admin) | Đơn đã xoá | `is_deleted = true`, có `deleted_at` |
| 500643316 (Shopee, 02/08/2026) | Combo đã đổi thành phần | Combo `TMR-CMB-DAILY11` tách ra 7 SKU con, có `TMR-OL-N35D` (thành phần mới), không có `TMR-TUI-D1H` |

---

## 4. Silver tồn kho — `jobs/silver_inventory.py`

```
bronze.nhanh_inventory ─────────────────────────► silver.stg_nhanh__inventory         1 dòng / SKU × kho × ngày
bronze.nhanh_inventory_bills ──┬────────────────► silver.stg_nhanh__inventory_bills   1 dòng / dòng phiếu
bronze.nhanh_inventory_bills_deleted ┘ (is_deleted)
```

### 4.1 Các bước làm sạch

| # | Bước | Làm gì | Vì sao |
|---|---|---|---|
| 1 | Tách kho | Mỗi bản ghi Bronze là 1 SP kèm mảng `depots` → `explode` thành mỗi kho một dòng | Báo cáo tồn theo kho / nhóm kho |
| 2 | Đặt tên theo quy ước | `available_qty` = "Có thể bán" (**cột chính**), `remain_qty` = "Tồn", `reserved_qty = remain − available` (đang giữ cho đơn chưa xuất), `holding/shipping/transferring/damaged_qty` | Quy ước đã chốt: tồn dùng để bán là "Có thể bán". Sửa chính tả `transfering` của nguồn |
| 3 | Bỏ trùng + cờ | Một ngày bị chụp 2 lần thì giữ lần mới nhất; `is_negative_stock` khi `remain < 0` hoặc `available < 0` | Nhanh cho phép bán âm (đơn Admin không chặn tồn) |
| 4 | Ghi theo ngày | Partition `snapshot_date`; lần đầu ghi toàn bộ, sau đó chỉ ghi lại 7 ngày gần nhất bằng `overwritePartitions` | Ảnh chụp ngày cũ không đổi; chạy lại không nhân đôi |
| 5 | Phiếu kho | Đổi tên, `bill_date` → DATE, `signed_quantity` (+ nhập, − xuất); `order_id`, `supplier_id`, `related_depot_id` = 0 → NULL | Cộng `signed_quantity` ra tồn; NULL rõ nghĩa hơn số 0 |
| 6 | Cờ xoá | `is_deleted`, `deleted_at` từ nhật ký xoá | Phiếu tạo nhầm vẫn nằm trong dữ liệu Nhanh; tồn chỉ tính phiếu chưa xoá |
| 7 | Ghi lại cả bảng phiếu | ~262 nghìn dòng → `CREATE OR REPLACE` mỗi lần | Đơn giản, luôn đúng cờ xoá đến muộn |
| 8 | **Đối soát** | Tồn cuối của ngày mới nhất so với Σ `signed_quantity` của phiếu chưa xoá, từng kho × SP | Chứng minh tồn kho và phiếu kho khớp nhau. Kỳ vọng 0 ô lệch |

Nhóm kiểu phiếu (`bill_mode_group`: nhập hàng, xuất bán, chuyển kho, hao hụt...) sẽ gắn ở dbt bằng seed `seed_nhanh_bill_mode`, không ghi cứng trong Spark.

### 4.2 Cột

**`stg_nhanh__inventory`**: `snapshot_date`, `product_id`, `depot_id`, `available_qty`, `remain_qty`, `reserved_qty`, `holding_qty`, `shipping_qty`, `transferring_qty`, `damaged_qty`, `avg_cost`, `is_negative_stock`, `_silver_loaded_at`.

**`stg_nhanh__inventory_bills`**: `bill_line_id` (khoá), `bill_id`, `bill_date`, `created_at`, `bill_type` (1 nhập / 2 xuất), `bill_mode`, `depot_id`, `related_depot_id`, `supplier_id`, `order_id`, `requirement_bill_id`, `product_id`, `sku_code`, `quantity`, `signed_quantity`, `unit_cost`, `product_price`, `discount_amount`, `description`, `is_deleted`, `deleted_at`, `_silver_loaded_at`.

### 4.3 Số mong đợi

| Chỉ số | Giá trị |
|---|---|
| `stg_nhanh__inventory` | **1.103.506** dòng (1.044 ngày × SP × kho) |
| Ô tồn âm (cộng mọi ngày) | 7.120 |
| `reserved_qty < 0` | 0 |
| `stg_nhanh__inventory_bills` | **261.697** dòng, trong đó 563 dòng `is_deleted` |
| Đối soát tồn = Σ phiếu (ngày 09/11/2026) | **0** ô lệch |

---

## 5. Silver danh mục và file nhập tay — `jobs/silver_catalog.py`

Tất cả là bảng nhỏ dạng ảnh chụp → mỗi lần chạy tính lại và ghi đè cả bảng.

### 5.1 Các bước làm sạch

| # | Bước | Làm gì |
|---|---|---|
| 1 | Bản hiện tại vs lịch sử | Bảng hiện tại lấy **lần chụp mới nhất**; bảng `_history` giữ **mọi lần chụp** (ngày 1 hằng tháng + mỗi ngày từ 27/10/2026), 1 dòng / khoá / ngày — nền để dbt dựng SCD2 |
| 2 | Chuẩn hoá | snake_case; giá → DECIMAL; `parentId = -1` → NULL; mã SKU rỗng → NULL; tên `trim` |
| 3 | Cờ sản phẩm | `is_combo` (type 9), `is_internal` (không có mã SKU: Giao bù, test, Ahamove…), `is_active` (status 1). Giá nhập / giá vốn **chỉ tham khảo** |
| 4 | Combo | `child_price` = **giá lẻ của SKU con**, không phải giá đã phân bổ. Thành phần trong bảng này là **hiện tại**; tách combo của đơn cũ dùng `stg_nhanh__order_line_combo_items` (thành phần lúc bán) |
| 5 | Kho | Gắn `depot_group`: `ban_le_hcm` (109169), `ban_le_hn` (181215), `si_van_hanh` (300001), `san_fbs` (236619), `nguyen_lieu` (168523). Gold ghép thành 4 nhóm kho: Tổng = HCM + HN + Vận hành, HCM = HCM + Vận hành… |
| 6 | File nhập tay | Lấy lần cập nhật file mới nhất; `trim` chuỗi; ngày → DATE; giữ `source_row` (dòng trong Excel) để báo lỗi cho người nhập; **`product_id` thiếu thì tra theo `sku_code`** (268/272 dòng `product_category` không có `product_id` → sau khi tra còn 0) |
| 7 | Lead time trống | Giữ NULL (10 SKU), Gold dùng mặc định 14 ngày và đưa vào danh sách cần bổ sung |

### 5.2 Bảng và số dòng mong đợi

| Bảng | Dòng | Bảng | Dòng |
|---|---|---|---|
| `stg_nhanh__products` | 272 (73 combo) | `stg_manual__category` | 28 |
| `stg_nhanh__products_history` | 11.486 | `stg_manual__product_category` | 272 |
| `stg_nhanh__combo_items` | 200 | `stg_manual__shop` | 8 (6 đang hoạt động) |
| `stg_nhanh__combo_items_history` | 7.439 | `stg_manual__gift_list` | 2 |
| `stg_nhanh__depots` | 5 | `stg_manual__lead_time` | 129 (10 trống) |
| `stg_nhanh__brands` | 50 | `stg_manual__purchase_orders` | 111 |
| `stg_nhanh__categories` | 29 | `stg_manual__shopee_listing_map` | 438 |

---

## 6. Silver Shopee — `jobs/silver_shopee.py`

### 6.1 Các bước làm sạch

| # | Bảng | Bước | Vì sao |
|---|---|---|---|
| 1 | product_performance | **Ngày và shop lấy từ `_request`** (`_request.date`, `_request.shop_id`) | Payload của API không có ngày/shop — chỉ tham số gọi API mới có. Đây là lý do Bronze phải giữ `_request` |
| 2 | product_performance | Bỏ trùng (shop, listing, ngày), giữ lần lấy mới nhất | Crawl Chủ nhật lấy 8 ngày → ngày đầu kỳ bị lấy 2 lần: 170.153 → 148.993 dòng |
| 3 | product_performance | Chỉ giữ **số đếm và tiền**; bỏ ctr, conversion rate, bounce rate… | Tỉ lệ không cộng được qua nhiều ngày; mart tính lại từ số đếm |
| 4 | product_performance_models | Tách mảng `models` thành bảng theo phân loại | Phân tích theo màu/size |
| 5 | ads_campaign_daily | Tiền `expense`, `broad_gmv`, `direct_gmv`, `cpc` **÷ 100.000**; ngày `dd-mm-yyyy` → DATE | API quảng cáo trả tiền nhân 100.000; định dạng ngày khác mọi nguồn khác |
| 6 | ads_campaign_daily | Bỏ trùng (chiến dịch, ngày), giữ lần lấy mới nhất | Chủ nhật quét lại 14 ngày để cập nhật đơn về muộn: 45.640 → 16.353 dòng |
| 7 | ads_* | Bỏ roas / cir / ctr / cr | Tính lại ở mart (ROAS = Σ GMV / Σ chi phí, không cộng ROAS từng ngày) |
| 8 | ads_daily_summary | Cùng cách làm sạch; dùng để **kiểm tổng**: Σ chi phí các chiến dịch = chi phí tổng ngày, từng shop × ngày (kỳ vọng 0 lệch) | Phát hiện thiếu chiến dịch khi crawl |
| 9 | reviews | Bỏ trùng `comment_id` (khách sửa đánh giá): giữ bản `mtime` mới nhất, gắn `is_edited` | 44.047 → 43.873 dòng, 174 đánh giá đã sửa |
| 10 | reviews | **Bỏ thông tin cá nhân**: `user_id`, `user_name`, ảnh đại diện, link ảnh (chỉ giữ `image_count`) | Không cần cho phân tích, tránh lưu PII |
| 11 | reviews | Lý do đánh giá thấp: mảng lồng 2 cấp → mảng tên lý do | Dễ đếm theo lý do |

Tất cả bảng < 250 nghìn dòng → ghi lại cả bảng mỗi lần chạy.

### 6.2 Bảng và số dòng mong đợi

| Bảng | Dòng | Ghi chú |
|---|---|---|
| `stg_shopee__product_performance` | **148.993** | Σ `placed_sales` = 11.650.501.700 (không gồm quà tặng) |
| `stg_shopee__product_performance_models` | **232.150** | |
| `stg_shopee__ads_campaign_daily` | **16.353** | 19/05 → 09/11/2026; Σ chi phí 248.260.654; Σ GMV 879.183.446 |
| `stg_shopee__ads_daily_summary` | **350** | 175 ngày × 2 shop; tổng chiến dịch lệch tổng ngày: 0 |
| `stg_shopee__reviews` | **43.873** | 174 đã sửa, 2.458 có lý do đánh giá thấp |

**Cách kiểm chứng số mong đợi ở mục 4–6:** tính bằng Python thuần đọc thẳng file dataset, và bằng PySpark chạy chính các hàm trong job (đọc landing thay cho Bronze) — 31/31 chỉ số khớp.

---

## 7. Chạy

Đứng ở `D:\TLCN\lakehouse` (Git Bash: `cd /d/TLCN/lakehouse`).

```bash
# Toàn bộ Silver, lần đầu hoặc sau khi nạp lại Bronze / đổi logic
bash scripts/run_silver.sh --full

# Chạy thường (orders 14 ngày, tồn kho 7 ngày, còn lại ghi lại cả bảng)
bash scripts/run_silver.sh
```

Chạy riêng một job (Git Bash cần `MSYS_NO_PATHCONV=1`, nếu không `/opt/spark/...` bị đổi thành `C:/Program Files/Git/opt/...`):

```bash
MSYS_NO_PATHCONV=1 docker compose exec -T spark-master /opt/spark/bin/spark-submit /opt/spark/jobs/silver_orders.py --full
MSYS_NO_PATHCONV=1 docker compose exec -T spark-master /opt/spark/bin/spark-submit /opt/spark/jobs/silver_orders.py --start 2026-11-01 --end 2026-11-08
MSYS_NO_PATHCONV=1 docker compose exec -T spark-master /opt/spark/bin/spark-submit /opt/spark/jobs/silver_inventory.py --full
MSYS_NO_PATHCONV=1 docker compose exec -T spark-master /opt/spark/bin/spark-submit /opt/spark/jobs/silver_catalog.py
MSYS_NO_PATHCONV=1 docker compose exec -T spark-master /opt/spark/bin/spark-submit /opt/spark/jobs/silver_shopee.py
```

Mỗi job in ra số dòng từng bảng và các kiểm tra (đối soát tồn, tổng quảng cáo) — so với mục 3.6, 4.3, 5.2, 6.2.

Chạy `silver_orders.py` lần 2 ngay sau lần đầu: "Đơn ghi mới/cập nhật lần này" và "Đơn được cập nhật lại cờ" đều phải là **0**, số dòng 3 bảng giữ nguyên và **không có snapshot mới** — đó là kiểm tra idempotent.

### Kiểm tra bằng Trino

```sql
-- đơn hàng: không trùng khoá
SELECT count(*), count(DISTINCT order_id) FROM lakehouse.silver.stg_nhanh__orders;
SELECT count(*), count(DISTINCT order_line_id) FROM lakehouse.silver.stg_nhanh__order_lines;

-- doanh thu dòng khớp Nhanh (phải ra 0)
SELECT count(*) FROM lakehouse.silver.stg_nhanh__order_lines
WHERE abs(revenue_amount - nhanh_total_amount) > 1;

-- dòng combo nào cũng tách được (phải ra 0)
SELECT count(*) FROM lakehouse.silver.stg_nhanh__order_lines l
WHERE l.is_combo AND NOT EXISTS (
  SELECT 1 FROM lakehouse.silver.stg_nhanh__order_line_combo_items c WHERE c.order_line_id = l.order_line_id);

-- cờ đơn hàng
SELECT count_if(is_wholesale), count_if(is_deleted), count_if(has_partial_return), count_if(is_negative_received)
FROM lakehouse.silver.stg_nhanh__orders;

-- tồn kho theo nhóm kho, ngày mới nhất
SELECT d.depot_group, sum(i.available_qty) AS co_the_ban, sum(i.remain_qty) AS ton
FROM lakehouse.silver.stg_nhanh__inventory i
JOIN lakehouse.silver.stg_nhanh__depots d USING (depot_id)
WHERE i.snapshot_date = (SELECT max(snapshot_date) FROM lakehouse.silver.stg_nhanh__inventory)
GROUP BY 1 ORDER BY 1;

-- quảng cáo: ROAS theo loại, tháng 10/2026 (tính từ tổng, không cộng ROAS từng ngày)
SELECT ad_type, sum(expense) AS chi_phi, sum(broad_gmv) AS gmv, round(sum(broad_gmv) / sum(expense), 2) AS roas
FROM lakehouse.silver.stg_shopee__ads_campaign_daily
WHERE ads_date BETWEEN DATE '2026-10-01' AND DATE '2026-10-31'
GROUP BY 1;
```

---

## 8. Bài học / lỗi đã gặp ở tầng Silver

| Lỗi | Nguyên nhân | Cách sửa |
|---|---|---|
| Doanh thu TikTok thừa ~49 triệu | `discount` của Nhanh là chiết khấu **trên 1 đơn vị** | `discount_amount = discount × quantity` |
| `500: Unknown failure` khi commit | SQLite catalog bị khoá (`SQLITE_BUSY`) | `CATALOG_CLIENTS: "1"` + `journal_mode=WAL&busy_timeout=30000`; job có `with_retry` |
| Bước làm mới cờ ghi lại cả bảng | MERGE copy-on-write ghi lại mọi file có dòng khớp `ON` | Lọc trước các đơn có cờ đổi |
| `OCI runtime exec failed: C:/Program Files/Git/opt/spark/...` | Git Bash tự đổi đường dẫn bắt đầu bằng `/` | `MSYS_NO_PATHCONV=1` (đã đặt sẵn trong `run_silver.sh`) |
| `AnalysisException: Invalid call to dataType on unresolved object` | `F.nullif` của PySpark 3.5 lỗi khi dùng với cột chưa resolve | Hàm `null_if` tự viết bằng `F.when` trong `silver_common.py` |
| Hiệu quả SP không có ngày/shop | Payload API không chứa | Lấy từ `_request` mà Bronze đã giữ |
| `silver_inventory --full`: `Lost executor ... exited with code 52` (hết RAM), Spark tự chạy lại nên job vẫn xong nhưng chậm | Bảng tồn kho có ~1.044 partition ngày; Iceberg mặc định mở **song song** 1 file Parquet cho mỗi ngày gặp trong task (fanout), mỗi file giữ bộ đệm nén riêng → 2 GB RAM executor không đủ | `cluster_by` trong `silver_common.py`: chia dữ liệu theo `snapshot_date` + sắp xếp trong task, tắt shuffle của Iceberg (`write.distribution-mode=none`) và tắt fanout → mỗi task ghi lần lượt từng ngày, chỉ 1 file mở tại một thời điểm |
| Màn hình đầy stack trace `S3FileIO.initialize ...` dù job OK | Iceberg in cảnh báo WARN "Unclosed S3FileIO" kèm stack trace; script cũ chỉ lọc dòng có chữ WARN, không lọc các dòng trace bên dưới | `run_silver.sh` ghi log đầy đủ vào `logs/silver/<thời điểm>/<job>.log` (đã có trong `.gitignore` qua `*.log`), màn hình chỉ hiện dòng job tự in; job lỗi thì in thêm 25 dòng lỗi cuối |

---

## 9. Việc tiếp theo

1. dbt: khai báo 22 bảng Silver làm `source` (`models/staging/_sources.yml`), viết test: khoá không trùng, `revenue_amount` khớp `nhanh_total_amount`, combo tách đủ, mã trạng thái / kiểu phiếu nằm trong seed, tổng quảng cáo = tổng ngày, tồn = Σ phiếu.
2. Seed: `seed_nhanh_order_status` (mã × cờ + ngưỡng kẹt), `seed_nhanh_bill_mode` (kiểu phiếu → nhóm), `seed_nhanh_sale_channel`, `seed_cost_assumptions` (phí TikTok 24% + 2.550đ/đơn + 7,5% affiliate, giá vốn 25%, quảng cáo TikTok 17%, chi phí khác 5% — ghi rõ là giả định), `seed_dq_product_exceptions`.
3. `int_*`: `int_order_platform_fee`, `int_product_activity` (ngưỡng hàng chết 45 ngày), `int_bill_mode_usage`.
4. Gold: tính lại walkthrough 20 đơn theo dữ liệu v2 và quy ước mới (doanh thu quà = 0, phí TikTok giả định, hai loại doanh thu).
