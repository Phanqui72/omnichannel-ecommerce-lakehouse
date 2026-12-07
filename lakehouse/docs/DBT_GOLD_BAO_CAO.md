# Gold mở rộng cho báo cáo Power BI (giai đoạn 8)

Cập nhật: 07/12/2026.

Tầng Gold ở giai đoạn 5 trả lời các câu hỏi P1 (doanh thu → lợi nhuận, tồn kho, quảng cáo theo tháng). Báo cáo Power BI 10 trang cần thêm:
- số liệu **theo ngày**, để lọc được mọi khoảng ngày;
- các **"lỗi" vận hành**: đơn lỗi, sản phẩm khai báo thiếu;
- **lịch sử thay đổi** sản phẩm;
- **vòng đời** sản phẩm;
- **dự báo** nhu cầu và tồn kho.

Tài liệu này giải thích từng bảng mới. Phần dự báo ở `docs/DU_BAO_NHU_CAU.md`; cách mở báo cáo ở `docs/POWERBI.md`.

## 1. Danh sách bảng mới

| Bảng | 1 dòng = | Dùng ở trang | Ghi chú |
|---|---|---|---|
| `dim_shopee_item` | listing Shopee × shop | 5, 7 | SKU chính của listing = SKU có mã nhỏ nhất (cùng quy ước với `mart_shopee_listing_funnel_monthly`) |
| `dim_product_current` | sản phẩm (phiên bản hiện tại) | mọi trang | Thêm `launch_status`, ngày bán đầu / cuối, lead time, hàng đang về, số lỗi, số lần đổi |
| `fct_inventory_movements` | dòng phiếu kho | 1, 4 | Gom kiểu phiếu Nhanh thành 5 nhóm vận hành; cờ `is_opening_balance` ("Tồn đầu kỳ") |
| `fct_purchase_orders` | đơn NCC × SKU | 1, 4, 8 | Lead time kế hoạch / thực tế, số ngày trễ, đơn quá hạn |
| `fct_shopee_ads_daily` | chiến dịch × ngày | 1, 5 | Gắn listing và SKU chính (chỉ có ở quảng cáo sản phẩm) |
| `fct_shopee_listing_daily` | listing × ngày | 1, 5 | Phễu hiển thị → click → giỏ → đặt → xác nhận |
| `fct_reviews` | đánh giá | 1, 7, 10 | Gắn SKU qua phân loại (model) và đơn Nhanh qua mã đơn sàn; `is_bad` = 1–3 sao; 4 cờ lý do chê |
| `fct_order_issues` | đơn × loại lỗi | 1, 3 | **Đơn lỗi** (mục 2) |
| `fct_product_issues` | sản phẩm × loại lỗi | 1, 2 | **Sản phẩm lỗi** (mục 3) |
| `fct_product_changes` | lần đổi thông tin SP | 1, 2, 10 | Từ SCD2 `dim_product`: thuộc tính nào đổi, giá cũ → mới |
| `fct_demand_daily` | SKU × ngày | 6, 8, 9, 10 | Nhu cầu theo quy ước doanh nghiệp + tồn cuối ngày (mục 4) |
| `mart_product_lifecycle_monthly` | SKU × tháng | 10 | Vòng đời: tốc độ bán, tăng trưởng 3 tháng, giai đoạn (mục 5) |
| `mart_forecast_accuracy`* | phương pháp × nhóm hàng | 9 | WAPE / bias / tỉ lệ thắng |
| `mart_inventory_projection_daily`* | SKU × phương pháp × ngày tới | 8 | Tồn dự phóng 60 ngày |
| `mart_inventory_projection`* | SKU × phương pháp | 1, 8 | K01–K14: còn bán bao lâu, ngày hết, thiếu trước khi hàng về, nên đặt bao nhiêu |
| `mart_product_scorecard`* | SKU | 2, 10 | Đề xuất nhập thêm / duy trì / theo dõi / ngừng bán / xả hàng, kèm lý do |

\* có tag `forecast`, đọc kết quả của `scripts/ml_forecast.py` → chạy sau bước dự báo (`dbt build --select tag:forecast source:ml`).

`dim_date` được kéo dài tới 31/12/2027 để chứa các ngày dự báo; các ngày này có `has_data = false`.

## 2. Đơn lỗi — `fct_order_issues`

"Đơn lỗi" là đơn mà **hệ thống ghi nhận sai hoặc chưa cập nhật**. Ví dụ: đơn đã giao xong nhưng 90 ngày sau Nhanh vẫn để "Đang chuyển". Mỗi loại lỗi có một mức độ:

| issue_code | Mức | Điều kiện |
|---|---|---|
| `ket_trang_thai` | loi | Đơn đang mở quá số ngày cho phép của trạng thái (cột `stuck_after_days` trong seed trạng thái) |
| `da_giao_chua_cap_nhat` | loi | Đã có ngày giao (`delivered_at`) nhưng trạng thái vẫn là đang xử lý / đang chuyển |
| `co_danh_gia_chua_thanh_cong` | loi | Khách đã đánh giá trên Shopee (tức đã nhận hàng) nhưng đơn Nhanh chưa "Thành công" |
| `tien_ve_am` | canh_bao | Tiền sàn trả về âm |
| `hoan_mot_phan_ghi_thanh_cong` | canh_bao | Có phiếu nhập hoàn một phần nhưng đơn vẫn "Thành công" đủ tiền (bài toán B3) |
| `qua_tang_co_gia` | da_xu_ly | Nhanh ghi giá cho dòng quà tặng (bài toán B1); Gold đã đưa doanh thu quà về 0 |

Ô "Số đơn lỗi" ở trang 1 chỉ đếm mức **loi** (cần người xử lý). Hai mức còn lại xem ở bảng của trang 3.

Kết quả chạy thử trên dữ liệu đề tài: 5 đơn `ket_trang_thai`, 2.444 `hoan_mot_phan_ghi_thanh_cong`, 1.019 `tien_ve_am`, 1.155 `qua_tang_co_gia`. Dữ liệu mô phỏng không có đơn rơi vào 2 luật còn lại; luật vẫn giữ để dùng với dữ liệu thật.

## 3. Sản phẩm lỗi — `fct_product_issues`

"Sản phẩm lỗi" là sản phẩm mà **bên tạo / nhập hàng khai báo thiếu** thông tin. Chỉ xét sản phẩm hiện tại, bỏ mã nội bộ. Mỗi lỗi có bộ phận chịu trách nhiệm (`owner`) để giao việc:

| issue_code | Mức | Bộ phận | Điều kiện |
|---|---|---|---|
| `thieu_ma_sku` | loi | nhập hàng | Mã SKU trống |
| `thieu_gia_ban` | loi | nhập hàng | Giá lẻ trống hoặc bằng 0 |
| `chua_phan_nhom` | loi | quản trị | Chưa có trong file nhóm sản phẩm |
| `thieu_lead_time` | loi | mua hàng | SKU đang bán chưa có lead time |
| `combo_thieu_thanh_phan` | loi | nhập hàng | Combo không có thành phần |
| `thieu_barcode`, `thieu_thuong_hieu`, `thieu_danh_muc_nhanh`, `thieu_khoi_luong`, `ten_dau_hieu_test` | canh_bao | nhập hàng | Thiếu barcode, thương hiệu, danh mục Nhanh, khối lượng; tên chứa "test" |
| `chua_gan_listing` | canh_bao | sàn TMĐT | Có bán trên Shopee trong 90 ngày nhưng SKU chưa có trong file map listing |

Bộ dữ liệu Nhanh của đề tài **không có trường mô tả sản phẩm**, nên chưa kiểm "thiếu mô tả". Khi nguồn có trường này, chỉ cần thêm một dòng vào danh sách `rules` trong file SQL.

> **Bài học (Trino):** bản đầu viết 11 nhánh `UNION ALL`, nhánh nào cũng đọc lại CTE `base`. Trino nhân bản CTE vào từng nhánh nên báo lỗi `Number of stages in the query (167) exceeds the allowed maximum (150)`. Đã sửa: mỗi luật thành một phần tử `ROW(mã, tên, mức, bộ phận, có_lỗi)` trong một mảng, rồi `CROSS JOIN UNNEST`. Như vậy `base` chỉ được đọc một lần.

## 4. Nhu cầu theo ngày — `fct_demand_daily`

**Phạm vi:** 1 dòng / SKU thường × ngày, từ ngày SKU có hoạt động đầu tiên (tạo, bán hoặc có tồn) tới ngày dữ liệu cuối. Kể cả ngày không bán được gì, vì dự báo cần biết những ngày bán 0.

**Nhu cầu theo quy ước "đơn tính nhu cầu" của doanh nghiệp:**
- tính đơn chưa huỷ, chưa xoá, **gồm đơn sỉ**, **không trừ đơn hoàn** (khách đã đặt là có nhu cầu);
- combo đã tách về SKU con;
- quà tặng đếm riêng ở `gift_units`.

**Tồn cuối ngày:** Σ "Có thể bán" ở 3 nhóm kho bán (HCM, HN, sỉ). Cờ `is_stockout` = tồn ≤ 0.

**Kiểm chứng:** test `assert_demand_daily_reconciles` so `fct_demand_daily` với `fct_order_lines` (chỉ SKU thường). Kết quả chạy thử:

| | fct_demand_daily | fct_order_lines |
|---|---|---|
| Doanh thu đặt (đ) | 12.252.024.105,84 | 12.252.024.105,84 |
| Doanh thu thực nhận (đ) | 12.171.824.505,82 | 12.171.824.505,82 |
| SL nhu cầu | 322.986 | 322.986 |

Bảng có 178.185 dòng (195 SKU), không trùng khoá.

## 5. Vòng đời sản phẩm — `mart_product_lifecycle_monthly`

**Cách so sánh tốc độ bán:** dùng "SL nhu cầu / ngày", không dùng tổng tháng, vì tháng hiện tại chưa hết. `growth_3m_pct` = tốc độ 3 tháng gần nhất so với 3 tháng liền trước.

**Giai đoạn `lifecycle_stage`** (xét theo thứ tự):

| Giai đoạn | Điều kiện |
|---|---|
| chua_ban | chưa có đơn nào |
| gioi_thieu | ≤ 2 tháng kể từ tháng bán đầu tiên |
| ngung_ban | 3 tháng gần nhất bán 0 |
| tang_truong | tăng ≥ 20% |
| suy_giam | giảm ≥ 20% |
| bao_hoa | còn lại |

**Thông tin kèm theo mỗi tháng:** số ngày hết hàng, tồn cuối tháng, giá bán trung bình, đánh giá (số lượng, % xấu, sao trung bình) và chi phí quảng cáo sản phẩm.

**Ví dụ:** SKU bán chạy nhất có `suy_giam` ở tháng 4–5/2026, `tang_truong` ở tháng 7–9 và `bao_hoa` ở tháng 10–11. Người xem thấy được SKU đã lên xuống thế nào từ lúc lên sàn.

## 6. Đề xuất theo sản phẩm — `mart_product_scorecard`

**Dữ liệu đầu vào (90 ngày gần nhất so với 90 ngày trước):**
- tăng trưởng, doanh thu thực nhận, biên lãi gộp (ước tính), tỉ lệ hoàn;
- số ngày hết hàng;
- đánh giá: % xấu, sao trung bình;
- quảng cáo: chi phí, ROAS;
- giai đoạn vòng đời;
- tồn dự phóng theo mô hình học máy.

**Đề xuất `recommendation`** (mỗi nhánh loại trừ các nhánh trước):

| Đề xuất | Khi nào |
|---|---|
| xa_hang | Hàng chết, hoặc đã ngừng kinh doanh mà kho còn tồn |
| da_ngung | Đã ngừng, hết tồn |
| qua_tang | SKU quà tặng |
| ngung_ban | Suy giảm mà tồn đủ bán > 120 ngày, hoặc bị chê nhiều (≥ 10 đánh giá / 90 ngày và ≥ 20% là 1–3 sao) |
| nhap_them | Đang giới thiệu / tăng trưởng / bão hoà **và** tồn sắp không đủ (hết hàng / đặt ngay / sắp đặt) |
| theo_doi | Suy giảm, hoặc bị chê 10–20%, hoặc tồn nhiều |
| duy_tri | Còn lại |

Cột `reasons` ghi rõ các lý do, để người xem tự kiểm chứng thay vì nhận một "hộp đen". Ví dụ: "Giai đoạn: tang_truong · Tồn: sap_dat_hang (còn 45 ngày, lead time 38)".

> **Bài học:** `cast(double as varchar)` trong Trino cho ra dạng khoa học (`3.71E1`). Văn bản hiển thị dùng `format('%.1f', x)`.

## 7. Cách đã kiểm thử trước khi bàn giao

1. Dịch (render) Jinja của từng model ra SQL. Chạy `CREATE TABLE … AS` trên Trino thật vào schema tạm `claude_scratch`, theo đúng thứ tự phụ thuộc.
2. Kiểm tra cho từng bảng:
   - số dòng;
   - không trùng khoá;
   - các đẳng thức của test;
   - phân bố các nhãn.
3. Với các model `tag:forecast`, tạo bảng dự báo giả (baseline tính bằng SQL) để chạy thử SQL.
4. Xoá schema tạm sau khi xong.
5. Số liệu thật của các model dự báo có sau lần chạy DAG đầu tiên với image Airflow mới.
