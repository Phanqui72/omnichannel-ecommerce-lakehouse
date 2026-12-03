# dbt — kiểm tra chất lượng tầng Silver

Cập nhật: 03/12/2026. Đây là cửa kiểm tra ② của pipeline: Silver (Spark ghi) phải qua các test này thì mới dựng Gold.

```
Bronze ──Spark──► Silver ──dbt test (file này)──► int_* ──► Gold (dbt)
                   24 bảng      129 test
```

## 1. Các file mới

| File | Ý nghĩa |
|---|---|
| `dbt/models/staging/_src_silver.yml` | Khai báo 24 bảng Silver làm **source** `silver` (dbt chỉ đọc, không ghi đè), kèm mô tả bảng và test ở mức cột / bảng. Model sau này đọc bằng `{{ source('silver', 'stg_nhanh__orders') }}` |
| `dbt/macros/tests/unique_combination_of_columns.sql` | Test tự viết: một **tổ hợp cột** là khoá (vd tồn kho: ngày × SP × kho). Cùng tên và tham số với `dbt_utils`, viết lại để không phải `dbt deps` (cần mạng) |
| `dbt/macros/tests/expression_is_true.sql` | Test tự viết: mọi dòng phải thoả một điều kiện SQL (vd `revenue_amount = gross_amount - discount_amount`) |
| `dbt/tests/silver/*.sql` | 7 test "singular" (một câu SQL riêng) cho các kiểm tra cần nối nhiều bảng — mục 3 |
| `dbt/models/staging/_sources.yml` | Giữ nguyên (source `airflow_smoke` của giai đoạn 0) |

Cách dbt đọc kết quả test: mỗi test là một câu `SELECT` trả về **các dòng sai**. 0 dòng → PASS; có dòng → FAIL (hoặc WARN nếu `severity: warn`).

## 2. Test trong `_src_silver.yml` (122 test)

| Loại test | Kiểm tra gì | Áp dụng cho |
|---|---|---|
| `not_null` | Cột bắt buộc không trống | Khoá, ngày, mã kênh, kho, cờ... |
| `unique` | Khoá 1 cột không trùng | `order_id`, `order_line_id`, `bill_line_id`, `product_id`, `comment_id`... |
| `unique_combination_of_columns` | Khoá nhiều cột không trùng — chứng minh bước **bỏ trùng** ở Silver đã đúng | tồn kho (ngày, SP, kho); hiệu quả SP (shop, listing, ngày); quảng cáo (chiến dịch, ngày); lịch sử SP / combo... |
| `accepted_values` | Giá trị nằm trong danh sách cho phép | kênh bán (1, 42, 48), mã trạng thái đơn, loại phiếu (1 nhập / 2 xuất), nhóm kho, loại quảng cáo, số sao 1–5, trạng thái PO |
| `relationships` | Khoá ngoại tồn tại ở bảng cha (giá trị NULL được bỏ qua) | dòng đơn → đơn; SP trong đơn / phiếu / combo → lịch sử SP; kho → `stg_nhanh__depots`; shop → `stg_manual__shop`; danh mục nhập tay → `stg_manual__category` |
| `expression_is_true` | Quy tắc nghiệp vụ trên từng dòng | xem bảng dưới |

Các quy tắc `expression_is_true`:

| Tên test | Điều kiện | Ý nghĩa |
|---|---|---|
| `orders__shop_only_null_for_admin` | `shop_id is not null or sale_channel_id = 1` | Chỉ đơn Admin được phép không có shop (1.866 đơn Admin) |
| `orders__negative_received_flag` | `is_negative_received = (seller_received_amount < 0)` | Cờ "nhận âm" khớp số tiền |
| `orders__deleted_flag` | `is_deleted = (deleted_at is not null)` | Cờ xoá khớp thời điểm xoá |
| `orders__partial_return_needs_return_bill` | `not has_partial_return or has_return_bill` | Trả một phần thì phải có phiếu nhập hoàn |
| `orders__wholesale_from_ops_depot` | `not is_wholesale or depot_id = 300001` | Đơn sỉ xuất từ kho vận hành |
| `order_lines__amounts_consistent` | `gross = giá × SL` và `revenue = gross − chiết khấu` | Công thức doanh thu dòng |
| `order_lines__revenue_matches_nhanh` | `|revenue_amount − nhanh_total_amount| ≤ 1` | Doanh thu tự tính khớp Nhanh (bắt lại lỗi chiết khấu trên 1 đơn vị) |
| `order_lines__positive_qty_revenue` | `quantity > 0 and revenue_amount >= 0` | Không có dòng SL ≤ 0 hoặc doanh thu âm |
| `order_combo_items__positive_qty` | `qty_per_combo > 0 and component_quantity > 0` | |
| `inventory__reserved_not_negative` | `reserved_qty >= 0` | "Tồn" luôn ≥ "Có thể bán" |
| `inventory_bills__signed_quantity` | `signed_quantity = +SL` (nhập) / `−SL` (xuất) | Dấu số lượng phiếu đúng |
| `inventory_bills__deleted_flag` | `is_deleted = (deleted_at is not null)` | |
| `gift_list__valid_period` | `end_date is null or end_date >= start_date` | Lỗi nhập tay ngày quà tặng |
| `purchase_orders__dates_in_order` | ngày dự kiến / ngày về ≥ ngày đặt | Lỗi nhập tay ngày PO |
| `product_performance__funnel` | `paid_units <= placed_units`, không âm | Phễu bán hàng hợp lý |
| `ads_campaign__clicks_le_impressions` | `clicks <= impressions and expense >= 0` | |

## 3. Test singular (`dbt/tests/silver/`)

| File | Kiểm tra | Kết quả mong đợi |
|---|---|---|
| `assert_order_header_matches_lines.sql` | Đơn nào cũng có dòng; `line_count`, `item_qty` của đầu đơn = số dòng, tổng SL | PASS |
| `assert_combo_lines_fully_split.sql` | Dòng combo nào cũng tách ra SKU con; dòng không phải combo thì không có SKU con | PASS |
| `assert_combo_component_quantity.sql` | SL SKU con = SL con / combo × SL combo | PASS |
| `assert_inventory_equals_bill_net.sql` | Tồn ngày mới nhất = Σ phiếu chưa xoá, từng kho × SP | PASS |
| `assert_ads_campaigns_sum_to_daily_summary.sql` | Σ chi phí và GMV các chiến dịch = bảng tổng ngày, từng shop × ngày (lệch ≤ 1đ) | PASS |
| `assert_every_active_product_has_category.sql` | SP không phải nội bộ phải có danh mục quản trị ở file nhập tay | PASS |
| `assert_inventory_negative_stock_today.sql` | **Cảnh báo**: ô SKU × kho đang tồn âm ở ngày mới nhất | **WARN 12** |

## 4. Test chỉ cảnh báo (severity: warn)

Đây là tình trạng nghiệp vụ cần người xử lý chứ không phải lỗi pipeline, nên không chặn Gold:

| Test | Kết quả hiện tại | Ai xử lý |
|---|---|---|
| `lead_time__missing_days` | WARN 10 SKU chưa có lead time (Gold dùng mặc định 14 ngày) | Người mua hàng bổ sung file |
| `assert_inventory_negative_stock_today` | WARN 12 ô tồn âm | Kho kiểm kê / nhập bù |
| freshness của source `silver` | WARN nếu Silver không chạy lại sau 2 ngày | Người vận hành pipeline |

## 5. Chạy

```bash
cd /d/TLCN/lakehouse
docker compose run --rm dbt debug                              # kiểm tra kết nối Trino (lần đầu)
docker compose run --rm dbt test --select source:silver        # cả 129 test (122 trong yml + 7 singular)
docker compose run --rm dbt test --select "path:tests/silver"  # chỉ 7 test singular
docker compose run --rm dbt source freshness --select source:silver
```

`--select source:silver` lấy luôn các test singular vì chúng chỉ đọc từ source `silver` (dbt tự chọn test có cha đã được chọn).

Kết quả mong đợi: `PASS=127 WARN=2 ERROR=0`. (Đã chạy thử từng câu SQL tương đương trực tiếp trên Trino trước khi đưa vào dự án.)

Khi một test FAIL, xem các dòng sai:
```bash
docker compose run --rm dbt test --select <tên_test> --store-failures
# dbt lưu các dòng sai vào bảng lakehouse.dbt_dev_dbt_test__audit.<tên_test>, mở bằng Trino để xem
```

## 6. Ghi chú thiết kế

- **Vì sao kiểm ở dbt dù Spark đã có bước kiểm?** Spark kiểm ngay lúc ghi (chặn dữ liệu hỏng). dbt kiểm lại **trước khi dựng Gold**, cùng chỗ với model, có lịch sử kết quả, và người viết SQL Gold đọc được ngay quy tắc dữ liệu đầu vào trong `_src_silver.yml`.
- **Không cài `dbt_utils`**: container dbt cần mạng để `dbt deps`; 2 test cần dùng tự viết trong `macros/tests/` (cùng tên, cùng tham số), khi nào cài package thì đổi sang `dbt_utils.` là xong.
- **Mã trạng thái đơn, kênh bán, kiểu phiếu** (cập nhật sau bước seed): kiểm bằng `relationships` tới seed và test `assert_bill_mode_in_seed.sql`, danh sách mã chỉ nằm trong `dbt/seeds/`. Từ đây Silver có **132 test**; cách chạy cùng seed xem `docs/DBT_SEEDS.md`.
- **`product_category` khoá theo `product_id`**: có 4 SP nội bộ (Giao bù, test...) không có mã SKU nhưng vẫn được gán danh mục, nên `sku_code` chỉ kiểm `unique` (bỏ qua NULL), không kiểm `not_null`.
