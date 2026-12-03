# dbt — các model trung gian (int_*)

Cập nhật: 03/12/2026.

```
Silver (Spark) ──► seeds ──► int_* (file này) ──► Gold (dim / fact / mart)
                             logic nghiệp vụ dùng chung        chỉ còn GROUP BY
```

**Vì sao cần tầng int_*:** các quy tắc như "quà tặng không tính doanh thu", "phí TikTok là giả định", "combo phải tách ra SKU con" được nhiều báo cáo Gold cùng dùng. Nếu viết lại trong từng mart thì sớm muộn sẽ lệch nhau. Tầng int_* viết mỗi quy tắc **một lần**, có test, và Gold chỉ việc cộng gộp.

Vị trí: `dbt/models/intermediate/`. Bảng được ghi vào `lakehouse.dbt_dev_intermediate.int_*` (materialized table).

## 1. Tổng quan

| Model | Hạt (1 dòng =) | Số dòng | Dùng cho |
|---|---|---|---|
| `int_order_lines_enriched` | dòng đơn | 235.330 | Mọi báo cáo doanh thu, giá vốn, trạng thái đơn |
| `int_order_platform_fee` | đơn Shopee / TikTok | 190.473 | Lợi nhuận theo kênh / shop |
| `int_order_line_sku_split` | dòng đơn × SKU thực xuất | 263.088 | Bán hàng theo SKU, tốc độ bán |
| `int_product_activity` | SKU thường | 195 | Hàng chết, hàng cần xả, số ngày đủ bán |
| `int_inventory_movements` | dòng phiếu kho chưa xoá | 261.134 | Nhập – xuất – tồn theo tháng |

Các con số trong file này được tính trên dữ liệu hiện tại (đơn mới nhất ngày 09/11/2026).

## 2. `int_order_lines_enriched`

Ghép dòng đơn với: đầu đơn, `seed_nhanh_order_status`, `seed_nhanh_sale_channel`, `stg_manual__shop`, `stg_manual__product_category`.

| Quy tắc | Cột | Kết quả trên dữ liệu |
|---|---|---|
| **Quà tặng doanh thu = 0**. Nhanh vẫn ghi giá cho quà; số đó được giữ ở cột riêng để đối chiếu | `revenue_amount`, `gift_nhanh_amount` | 1.952 dòng quà, 57.583.100đ được đưa ra khỏi doanh thu |
| **Giá vốn**: lấy `avg_cost × SL`. Dòng có doanh thu mà thiếu giá vốn thì giả định 25% doanh thu (`seed_cost_assumptions`) | `cost_amount`, `is_cost_assumed` | 0 dòng cần giả định. 633 dòng giá vốn 0 đều là SP nội bộ có doanh thu 0 |
| **Hai loại doanh thu** (theo seed): đặt hàng = trừ hủy và hoàn; chốt = chỉ Thành công. Đơn bị xoá không tính vào loại nào | `in_placed_revenue`, `in_net_revenue` | 196.071 / 194.882 dòng |
| **Chốt tháng**: tháng M chốt số vào ngày 15 tháng M+1 | `report_month`, `is_month_closed` | Tháng 10/2026 chưa chốt (dữ liệu mới tới 09/11) |
| **Đơn kẹt**: đang mở quá `stuck_after_days` ngày (theo seed) | `is_stuck` | 5 đơn sỉ "Đang chuyển" |
| Thiếu danh mục quản trị → `'Chưa phân loại'` | `category_name` | 0 |

`data_as_of` = ngày có đơn mới nhất, không dùng `current_date`, vì dữ liệu là bản replay. Nếu dùng ngày hôm nay thì mọi đơn đều thành "kẹt".

Doanh thu theo tháng (tháng đã chốt thì hai loại bằng nhau, vì mọi đơn đã kết thúc):

| Tháng | Đặt hàng | Chốt | Đã chốt sổ |
|---|---|---|---|
| 09/2026 | 488.587.300 | 488.587.300 | ✓ |
| 10/2026 | 548.402.000 | 548.402.000 | chưa (chốt 15/11) |
| 11/2026 (tới ngày 09) | 153.590.700 | 77.345.500 | chưa — một nửa đơn còn đang giao |

## 3. `int_order_platform_fee`

| Kênh | Nguồn phí (`platform_fee_source`) | Cách tính |
|---|---|---|
| Shopee | `nhanh_cod_fee` | Trường "Phí thu tiền hộ" của Nhanh |
| TikTok Shop | `assumption` | 24% doanh thu + 2.550đ / đơn; affiliate 7,5% doanh thu (seed, theo ngày hiệu lực) |

Chỉ đơn tính doanh thu đặt hàng mới có phí. Lý do: Nhanh vẫn ghi phí ước tính cho đơn hủy (17.335 đơn Shopee hủy, khoảng 283 triệu), nhưng thực tế sàn không thu khoản này.

| Kênh | Đơn | Đơn có phí | Doanh thu | Phí sàn | Affiliate | Phí / doanh thu |
|---|---|---|---|---|---|---|
| Shopee | 160.720 | 135.796 | 11,68 tỷ | 2,10 tỷ | — | 21,0% |
| TikTok | 29.753 | 23.782 | 2,14 tỷ | 470 triệu | 128 triệu | 28,0% (giả định) |

## 4. `int_order_line_sku_split` — tách combo

- **Dòng thường:** giữ nguyên.
- **Dòng combo:** tách ra SKU con theo **thành phần lúc bán** (`stg_nhanh__order_line_combo_items`). Doanh thu và giá vốn của dòng combo được chia theo trọng số:

```
trọng số SKU con = giá lẻ SKU con tại ngày bán × số lượng con trong 1 combo
doanh thu SKU con = doanh thu dòng combo × trọng số / Σ trọng số
```

- **Giá lẻ tại ngày bán:** lấy từ `stg_nhanh__products_history`, ảnh chụp gần nhất **trước hoặc bằng** ngày bán. Có 269 thành phần thuộc SP tạo sau ảnh chụp đầu tháng; với các SP này lấy ảnh chụp gần nhất **sau** ngày bán.
- **Làm tròn:** SKU con có trọng số lớn nhất nhận phần dư, nên Σ các SKU con = dòng combo, đúng tới từng đồng.

Ví dụ (đơn Shopee ngày 05/11/2026, combo `TMR-FDC-CTD3` bán 173.900đ):

| SKU con | Giá lẻ | Tỷ lệ | Doanh thu được chia |
|---|---|---|---|
| TMR-BRS6-PEFT | 62.900 | 27,62% | 48.038,25 |
| TMR-MUB-SDW4 | 59.900 | 26,31% | 45.747,08 |
| TMR-CKM-BF300B | 59.900 | 26,31% | 45.747,08 |
| TMR-TUI-BTM | 45.000 | 19,76% | 34.367,59 |
| **Tổng** | 227.700 | 100% | **173.900,00** |

Test `assert_sku_split_sums_to_line` kiểm cả 235.330 dòng đơn: doanh thu, giá vốn và tỷ lệ đều khớp, 0 dòng lệch.

## 5. `int_product_activity`

- **Đã bán** = SKU (sau khi tách combo) nằm trong đơn tính doanh thu đặt hàng, không tính quà.
- **Tồn bán được** = "Có thể bán" ngày mới nhất ở kho bán lẻ HCM, bán lẻ HN và kho sỉ / vận hành. Không tính kho nguyên liệu (59 nghìn sản phẩm chưa thành phẩm) và kho FBS.

| Trạng thái | Điều kiện | SKU | Tồn |
|---|---|---|---|
| `dang_ban` | còn lại | 119 | 12.016 |
| `ngung_con_ton` | đã ngừng kinh doanh nhưng kho bán vẫn còn hàng → **cần xả** | 70 | 3.725 |
| `het_hang` | tồn ≤ 0 | 3 | 0 |
| `qua_tang` | SKU trong danh sách quà tặng | 2 | 130 |
| `ngung_kinh_doanh` | ngừng kinh doanh, hết hàng | 1 | 0 |
| `moi` | tạo chưa đủ 45 ngày | 0 | |
| `hang_chet` | đang kinh doanh, còn tồn, không bán được quá 45 ngày (`var('dead_stock_days')`) | 0 | |

Phát hiện: **tồn của SP đã ngừng kinh doanh chiếm 24% tồn bán được**. Riêng `CR-BLM-VWK1` (Dưỡng da) còn 1.972 sản phẩm, lần bán cuối 29/06/2024.

Cột thêm: `units_sold_30d`, `units_sold_45d`, `revenue_30d`, `days_of_cover` (số ngày bán hết tồn với tốc độ 30 ngày gần nhất; 120 SKU có giá trị, trung vị 50,5 ngày, cao nhất 1.350 ngày).

## 6. `int_inventory_movements`

Dòng phiếu chưa xoá, gắn `bill_mode_group` (seed), `direction` (nhap / xuat), `depot_group`, `movement_value = signed_quantity × unit_cost`.

| Nhóm kiểu phiếu | Dòng | Số lượng | Giá trị |
|---|---|---|---|
| xuat_ban | 230.934 | 323.872 | −3,37 tỷ |
| nhap_hang_dieu_chinh | 1.231 | 380.795 | 4,00 tỷ |
| chuyen_kho_xuat / chuyen_kho_nhap | 6.419 / 6.415 | 305.458 / 305.308 | ±3,19 tỷ |
| nhap_hoan | 15.801 | 19.449 | 204 triệu |
| xuat_huy_dieu_chinh | 334 | 926 | −8,8 triệu |

Chuyển kho xuất nhiều hơn nhập 150 sản phẩm: đó là hàng **đang trên đường** giữa hai kho (đã xuất, chưa nhập).

## 7. Test

| File | Test |
|---|---|
| `models/intermediate/_int_models.yml` | 27 test: khoá duy nhất, không trống, quà = 0, doanh thu chốt ⊂ đặt hàng, đơn xoá không có doanh thu, phí ≥ 0, phí = 0 khi không tính doanh thu, tỷ lệ chia trong (0, 1], trạng thái hợp lệ |
| `tests/intermediate/assert_int_revenue_reconciles_with_silver.sql` | Số dòng và Σ doanh thu (cộng lại phần quà) = Silver |
| `tests/intermediate/assert_sku_split_sums_to_line.sql` | Tách combo không lệch tiền |
| `tests/intermediate/assert_combo_components_match_silver.sql` | Không mất thành phần combo khi tách |
| `tests/intermediate/assert_stuck_orders_report.sql` | **Cảnh báo**: đơn kẹt (WARN 5) |
| `tests/intermediate/assert_dead_stock_report.sql` | **Cảnh báo**: hàng chết + ngừng kinh doanh còn tồn (WARN 70) |

Chạy toàn bộ dự án (seed, test Silver, 5 model int_* và test của chúng):

```bash
cd /d/TLCN/lakehouse
docker compose run --rm dbt build --exclude source:airflow_smoke
```

Kết quả mong đợi: `PASS=187 WARN=4 ERROR=0 SKIP=0 TOTAL=191`. Trong đó:
- 4 seed + 18 test seed
- 132 test Silver
- 5 model + 32 test int

Bốn WARN là: lead time 10, tồn âm 12, đơn kẹt 5, hàng cần xả 70.

## 8. Bài học

| Vấn đề | Cách xử lý |
|---|---|
| Lọc `WHERE activity_status = 'hang_chet'` trên truy vấn lồng (chưa materialize) ra 75 dòng, trong khi `GROUP BY` cùng truy vấn ra 0. Trino 460 trả kết quả sai với CASE kiểu "nhánh sau ngầm hiểu các nhánh trước đã bị loại" | Viết các nhánh CASE **loại trừ nhau**: mỗi nhánh tự lặp lại điều kiện phủ định của nhánh trước. Kiểm lại: lọc theo từng trạng thái khớp đúng với `GROUP BY`. Bảng đã materialize không bị ảnh hưởng, nhưng vẫn viết an toàn vì Gold hoặc ad-hoc có thể dùng lại logic này |
| SKU quà tặng bị xếp là "hàng chết" vì quà không tính là bán | Thêm trạng thái `qua_tang` từ file nhập tay gift_list |
| SP ngừng kinh doanh vẫn còn tồn bị gộp chung với SP đã ngừng và hết hàng | Tách `ngung_con_ton`: đây là nhóm hàng thật sự cần xả |
| Nhanh ghi phí sàn cho cả đơn hủy | Phí chỉ tính cho đơn thuộc doanh thu đặt hàng |
| Ngày "hôm nay" với dữ liệu replay | `data_as_of` = ngày có đơn mới nhất |
| `dbt build` lỗi `DIVISION_BY_ZERO` ở `int_product_activity`, dù chạy thử trên Trino trước đó vẫn ổn | `units_sold_30d / 30.0` là bigint chia decimal(3,1) → Trino giữ 1 chữ số thập phân → 1/30 = 0,0 → `sellable_qty / 0,0`. Lúc chạy thử chỉ `count(*)` / `GROUP BY`, Trino bỏ qua cột không dùng tới nên không tính `days_of_cover` | Tính bằng `DOUBLE`. **Khi chạy thử một model phải `SELECT *` lấy đủ mọi cột**, không chỉ đếm dòng |
