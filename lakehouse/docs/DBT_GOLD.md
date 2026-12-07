# dbt — tầng Gold (dim / fact / mart)

Cập nhật: 03/12/2026.

```
Silver ─► seeds ─► int_* ─► Gold
                             ├── dim_*   bảng chiều: ngày, kênh, shop, kho, sản phẩm (SCD2)
                             ├── fct_*   bảng sự kiện: dòng đơn, đơn, tồn kho theo ngày
                             └── mart_*  bảng báo cáo: lợi nhuận, doanh số ngày, sức khoẻ tồn, quảng cáo, phễu listing
```

Nguyên tắc: Gold **không thêm logic nghiệp vụ mới**. Mọi quy tắc (quà = 0, phí sàn, tách combo, hai loại doanh thu, giả định chi phí) đã nằm ở `int_*` và seed; Gold chỉ ghép bảng chiều và cộng gộp. Vì vậy mỗi con số ở mart truy ngược được về đúng một chỗ định nghĩa.

Vị trí: `dbt/models/gold/{dims,facts,marts}/`. Bảng được ghi vào `lakehouse.dbt_dev_gold`. Test nằm trong `models/gold/_gold_models.yml` (38 test) và `tests/gold/` (4 test đối soát).

## 1. Tổng quan

| Bảng | 1 dòng = | Số dòng | Dùng cho |
|---|---|---|---|
| `dim_date` | ngày 2024–2026 | 1.096 | Lịch: tháng chốt sổ (ngày 15 tháng sau), ngày đôi, cuối tuần |
| `dim_channel` | kênh | 8 | Tên kênh, phí sàn lấy từ đâu |
| `dim_shop` | shop | 8 | Shop → kênh → kho mặc định |
| `dim_depot` | kho | 5 | Nhóm kho, kho tính tồn bán được, miền |
| `dim_product` | phiên bản SP (SCD2) | 454 | Giá, tên, trạng thái của SP **tại thời điểm bán** |
| `fct_order_lines` | dòng đơn × SKU | 263.088 | Phân tích theo SKU / danh mục |
| `fct_orders` | đơn | 192.339 | Doanh thu, chi phí, khách mới theo đơn |
| `fct_inventory_daily` | ngày × SKU × kho | 1.103.506 | Tồn kho và giá trị tồn theo thời gian |
| `mart_revenue_profit_monthly` | tháng × shop | 179 | **P1: doanh thu → lợi nhuận** |
| `mart_sales_daily` | ngày × kênh | 3.132 | Xu hướng, ngày đôi, khách mới |
| `mart_inventory_health` | SKU | 195 | **P1/P2: tồn kho, cần nhập, cần xả** |
| `mart_shopee_ads_monthly` | tháng × shop × loại QC | 42 | Hiệu quả quảng cáo Shopee |
| `mart_shopee_listing_funnel_monthly` | tháng × listing | 5.078 | Phễu xem → giỏ → mua của listing |

## 2. Bảng chiều

**`dim_product` — SCD2.** Mỗi khi một trong các thuộc tính sau đổi giữa hai lần chụp danh mục, một phiên bản mới bắt đầu: mã SKU, tên, giá lẻ, trạng thái, danh mục Nhanh, thương hiệu, cờ combo. Kết quả: 272 sản phẩm → 454 phiên bản.

- Khoảng hiệu lực `[valid_from, valid_to)`.
- **Phiên bản đầu tiên kéo về 1900-01-01**, vì có 742 dòng bán xảy ra trước lần chụp đầu tiên của sản phẩm. Nếu không kéo về, các dòng này sẽ không tìm được phiên bản nào.
- Phiên bản hiện tại có `valid_to = 9999-12-31` và `is_current = true`.
- Ảnh chụp trước 27/10/2026 là hằng tháng, nên thời điểm đổi chỉ chính xác tới tháng.
- Giá vốn bình quân **không** được theo dõi ở đây, vì nó đổi gần như mỗi ngày; giá vốn lấy từ fact.
- Danh mục quản trị (file nhập tay) là thuộc tính hiện tại, gắn cho mọi phiên bản.

Test `assert_dim_product_scd2_valid`: mỗi sản phẩm có đúng 1 phiên bản hiện tại, các phiên bản nối liền nhau, không chồng và không hở.

**`dim_shop`.** Kênh Admin có 2 shop: `admin` (bán trực tiếp) và `si_van_hanh` (bán sỉ từ kho vận hành). Fact gán đơn sỉ vào `si_van_hanh`, nhờ vậy báo cáo tách riêng được bán sỉ.

**`dim_depot`.** `is_sellable_stock` = kho bán lẻ HCM, bán lẻ HN và kho sỉ / vận hành. Kho nguyên liệu và kho FBS không tính vào tồn bán được.

## 3. Bảng sự kiện

| Bảng | Điểm chính |
|---|---|
| `fct_order_lines` | Từ `int_order_line_sku_split` (combo đã tách). `product_sk` nối SCD2 theo ngày bán; cả 263.088 dòng đều tìm được phiên bản. `gross_profit = revenue − cost` |
| `fct_orders` | Gộp theo đơn và ghép phí sàn / affiliate. `is_first_order`: đơn đầu tiên của khách, chỉ xét các đơn tính doanh thu đặt hàng (đơn hủy hoặc hoàn không tính là đã mua). Có 127.710 khách đã mua thành công ít nhất 1 lần |
| `fct_inventory_daily` | Từ Silver tồn kho, gắn nhóm kho. `stock_value = tồn × giá vốn bình quân` |

Mọi đơn đều có mặt trong fact, kể cả đơn hủy, hoàn hoặc bị xoá, để còn phân tích tỷ lệ hủy. Khi cần lọc thì dùng `in_placed_revenue` / `in_net_revenue`.

## 4. Mart

### 4.1 `mart_revenue_profit_monthly` — doanh thu → lợi nhuận (P1)

Lợi nhuận tính trên **doanh thu chốt** (đơn Thành công, không bị xoá, quà = 0). Doanh thu đặt hàng đi kèm để xem nhanh các tháng chưa chốt sổ (`is_month_closed = false`).

```
  revenue_net
− cogs                giá vốn × SL, KỂ CẢ giá vốn quà tặng (quà không có doanh thu nhưng vẫn tốn hàng)
= gross_profit
− platform_fee        Shopee: Nhanh (thực tế) | TikTok: 24% + 2.550đ/đơn (giả định) | Admin: 0
− affiliate_fee       TikTok 7,5% (giả định)
− ads_cost            Shopee: quảng cáo thật (từ 19/05/2026) | TikTok: 17% (giả định) | Admin: 0
− other_cost          5% (giả định)
= contribution_profit
```

- `ads_cost_source`: `shopee_ads_thuc_te`, `chua_co_du_lieu` (Shopee trước 05/2026 → `ads_cost` để NULL, không phải 0), `gia_dinh`, `khong_co`.
- `has_assumed_cost = true` khi dòng có dùng bất kỳ chi phí giả định nào. Mọi báo cáo dùng số này phải ghi chú.
- Mỗi khoản được làm tròn tới 2 chữ số **trước khi trừ**, nên `contribution_profit` bằng đúng phép trừ các cột hiển thị (test `mart_profit__waterfall`).

Tháng 09/2026 (tháng gần nhất đã chốt sổ):

| Kênh | Doanh thu chốt | Giá vốn | Phí sàn + affiliate | Quảng cáo | Chi phí khác | Lợi nhuận đóng góp | Biên |
|---|---|---|---|---|---|---|---|
| Shopee | 342,7 tr | 83,9 tr | 91,9 tr | 44,1 tr (thật) | 17,1 tr | 105,6 tr | 30,8% |
| TikTok Shop | 117,7 tr | 28,4 tr | 41,1 tr (giả định) | 20,0 tr (giả định) | 5,9 tr | 22,2 tr | 18,9% |
| Admin | 28,2 tr | 12,4 tr | — | — | 1,4 tr | 14,4 tr | 51,2% |

5 tháng 06–10/2026: biên lợi nhuận gộp của Shopee và TikTok tương đương nhau (khoảng 76%). Nhưng biên lợi nhuận đóng góp của TikTok chỉ 18,8%, so với 31,3% của Shopee. Lý do là phí sàn + affiliate giả định của TikTok chiếm 35,1% doanh thu, trong khi phí sàn thật của Shopee là 26,2%. Tỷ lệ hủy: TikTok 13,5%, Shopee 10,8%, Admin 2,1%.

### 4.2 `mart_sales_daily`

Ngày × kênh, **gồm cả ngày không có đơn** (lấy từ `dim_date`, tới ngày có dữ liệu mới nhất) để biểu đồ không bị hụt ngày. Có các cờ `is_weekend`, `is_double_day` (ngày đôi 9/9, 10/10, 11/11...) và cột giá trị đơn trung bình, khách mới.

### 4.3 `mart_inventory_health` — tồn kho, cần nhập, cần xả (P1/P2)

Ghép `int_product_activity` với: tồn theo 3 nhóm kho bán, giá trị tồn, lead time (file nhập tay; trống thì dùng `var('default_lead_time_days')` = 14) và hàng đang về (PO trạng thái "Đang về").

`days_of_cover_incl_incoming` = (tồn + đang về) / tốc độ bán 30 ngày.

| action | Điều kiện | SKU | Tồn | Giá trị tồn |
|---|---|---|---|---|
| `xa_hang` | ngừng kinh doanh còn tồn, hoặc hàng chết | 70 | 3.725 | 64,8 tr |
| `can_nhap` | đang bán, số ngày đủ bán (tính cả hàng đang về) ≤ lead time | 10 | 1.713 | 19,1 tr |
| `nhap_gap` | đang bán, đã hết hàng | 3 | 0 | 0 |
| `theo_doi` | còn lại | 112 | 10.433 | 115,9 tr |

Có **khoảng 32% giá trị tồn bán được** nằm ở nhóm cần xả.

### 4.4 `mart_shopee_ads_monthly`

Tháng × shop × loại quảng cáo. Mọi tỷ lệ tính **từ tổng**, không cộng hay trung bình tỷ lệ của từng ngày:
- `ctr = clicks / impressions`
- `cpc = expense / clicks`
- `roas = broad_gmv / expense`, `acos = expense / broad_gmv`
- `ads_to_revenue_pct` = chi phí quảng cáo / doanh thu đặt hàng của shop

`is_partial_month` đánh dấu tháng đầu và tháng cuối của **khoảng dữ liệu quảng cáo chung**: 05/2026 (dữ liệu bắt đầu từ ngày 19) và 11/2026 (tới ngày 09). Cờ này không xét ngày bắt đầu của từng loại quảng cáo.

| Tháng | Shop | Chi phí | GMV | ROAS | QC / doanh thu shop |
|---|---|---|---|---|---|
| 10/2026 | shopee_hcm | 31,3 tr | 134,8 tr | 4,31 | 10,9% |
| 10/2026 | shopee_hn | 15,2 tr | 37,2 tr | 2,44 | 16,1% |

Theo loại quảng cáo (các tháng đủ dữ liệu 06–10/2026): shop_ads có ROAS 4,72, product_ads 4,14, còn **live_ads chỉ 0,65 — chi nhiều hơn doanh số mang về** (39,4 tr chi phí cho 25,6 tr GMV).

### 4.5 `mart_shopee_listing_funnel_monthly`

Tháng × listing: hiển thị → click → giỏ hàng → đặt → xác nhận, kèm CTR, tỷ lệ thêm giỏ, tỷ lệ chuyển đổi, tỷ lệ xác nhận. Gắn `main_sku_code` và `sku_count` từ file map listing. Lưu ý: `visitor_days` cộng theo ngày nên là "lượt khách-ngày", không phải số khách duy nhất trong tháng.

## 5. Test

| File | Kiểm tra |
|---|---|
| `models/gold/_gold_models.yml` (38) | Khoá duy nhất của mọi bảng; `product_sk`, `shop_code`, `depot_id`, `created_date` nối được về bảng chiều; SCD2 `valid_to > valid_from`; thác lợi nhuận đúng phép trừ; đơn chốt ≤ đơn đặt; giá trị hợp lệ của `ads_cost_source`, `action` |
| `tests/gold/assert_gold_revenue_reconciles.sql` | Doanh thu chốt và đặt hàng bằng nhau qua 5 nơi: int → fct_order_lines → fct_orders → mart tháng → mart ngày |
| `tests/gold/assert_gold_costs_reconcile.sql` | Giá vốn, phí sàn, affiliate trong mart = fact; quảng cáo Shopee trong mart = Silver = mart quảng cáo |
| `tests/gold/assert_dim_product_scd2_valid.sql` | SCD2: 1 phiên bản hiện tại, liền mạch, từ 1900-01-01 tới 9999-12-31 |
| `tests/gold/assert_inventory_mart_matches_daily.sql` | Tồn bán được = tổng 3 nhóm kho (hai cách tính độc lập) |

Số liệu đối soát (toàn kỳ):
- Doanh thu chốt 12.171.824.505,82đ và doanh thu đặt hàng 12.252.024.105,84đ bằng nhau ở mọi tầng.
- Giá vốn 3,18 tỷ, phí sàn 2,55 tỷ, affiliate 126,7 tr: mart = fact.
- Quảng cáo Shopee 248.260.654đ: mart = Silver.

## 6. Chạy

```bash
cd /d/TLCN/lakehouse
# chỉ tầng Gold (int_* đã có)
docker compose run --rm dbt build --select path:models/gold path:tests/gold
# mong đợi: PASS=55 WARN=0 ERROR=0 SKIP=0 TOTAL=55  (13 model + 42 test)

# toàn bộ dự án
docker compose run --rm dbt build --exclude source:airflow_smoke
# mong đợi: PASS=242 WARN=4 ERROR=0 SKIP=0 TOTAL=246
```

Xem nhanh bằng Trino:

```sql
SELECT report_month, channel_code, revenue_net, gross_profit, contribution_profit, contribution_margin_pct, ads_cost_source
FROM lakehouse.dbt_dev_gold.mart_revenue_profit_monthly
WHERE report_month >= DATE '2026-06-01'
ORDER BY report_month, channel_code;

SELECT action, count(*), sum(sellable_qty), sum(sellable_stock_value)
FROM lakehouse.dbt_dev_gold.mart_inventory_health GROUP BY 1;
```

## 7. Bài học

| Vấn đề | Cách xử lý |
|---|---|
| 3 dòng mart có lợi nhuận đóng góp lệch vài xu so với phép trừ các cột hiển thị | Chi phí giả định (% doanh thu) có nhiều chữ số thập phân, mỗi cột được làm tròn riêng. Sửa: làm tròn từng khoản trước, rồi mới trừ |
| 742 dòng bán trước lần chụp đầu tiên của SP sẽ không tìm được phiên bản SCD2 | Phiên bản đầu kéo về 1900-01-01 |
| Quảng cáo Shopee chỉ có từ 19/05/2026 | Các tháng trước đó để `ads_cost` = NULL kèm `ads_cost_source = 'chua_co_du_lieu'`, không ghi 0, để không làm lợi nhuận trông cao giả tạo |
| `is_partial_month` ban đầu tính theo ngày bắt đầu của **từng loại** quảng cáo, nên các tháng đủ dữ liệu cũng bị đánh dấu thiếu (chiến dịch mở giữa tháng) | Tính theo khoảng dữ liệu quảng cáo chung (min / max ngày của cả bảng). Phát hiện khi dựng dashboard |
| Chạy thử model chỉ đếm dòng có thể bỏ sót lỗi tính toán (lỗi chia cho 0 ở bước int_*) | Chạy thử từng model Gold bằng cách ép tính **mọi cột trên mọi dòng** (`concat_ws` toàn bộ cột) trước khi đưa vào dự án |
