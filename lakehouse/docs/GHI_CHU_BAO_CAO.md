# Ghi chú để viết báo cáo đồ án

Cập nhật: 07/12/2026. File này gom những gì cần khi viết báo cáo và slide bảo vệ: mỗi dashboard trả lời câu hỏi gì, chỉ số tính thế nào, vì sao thiết kế như vậy, lỗi đã gặp, hạn chế, và danh sách hình cần chụp.

> **Quy ước bảo mật:** dữ liệu đề tài là dữ liệu thật của doanh nghiệp. File này **không ghi số doanh thu, đơn hàng, khách hàng thật**. Chỗ cần số được để dạng `[điền từ trang X]`: lấy số khi chụp hình, hoặc che bớt / đổi sang % trước khi đưa vào báo cáo nếu giảng viên yêu cầu ẩn. Chỉ ghi số kỹ thuật (thời gian chạy, số bảng, số test).

---

## 1. Tóm tắt để mở đầu chương "Kết quả"

- **Kiến trúc:** Landing (MinIO) → Bronze → Silver (Spark, Iceberg) → Gold (dbt trên Trino) → Parquet → Power BI. Điều phối bằng Airflow, catalog Iceberg REST.
- **Báo cáo Power BI:** 18 trang, khoảng 320 visual, khoảng 330 measure DAX, 55 bảng, 60 quan hệ.
  - Toàn bộ dự án Power BI **sinh bằng code** (`powerbi/build_pbip.py`, `pbip_model.py`), lưu dạng văn bản (PBIP / PBIR), commit được vào git.
- **Học máy:** 9 bài toán, mỗi bài so sánh 2–6 mô hình cổ điển, chia học / kiểm tra theo thời gian.
  - Kết quả ở trang 9 và 15–18; chi tiết trong `docs/ML_MO_HINH.md`, mục 13 của file này.
- **Chất lượng dữ liệu:** mỗi lần chạy có khoảng 255 test dbt (Silver, Intermediate, Gold).
  - Có test đối soát doanh thu, giá vốn, P&L, RFM với bảng gốc.
  - Kết quả test được lưu lại và hiển thị ở trang 14.

## 2. Bảng tổng hợp 18 trang

| Trang | Câu hỏi nghiệp vụ | Bảng Gold chính | Người dùng |
|---|---|---|---|
| 1. Tổng quan | Hôm nay / kỳ này vận hành thế nào? | nhiều bảng | Quản lý |
| 2. Sản phẩm | Bao nhiêu SKU đang bán, SP nào khai báo thiếu, SP nào mới đổi? | dim_product, fct_product_issues, fct_product_changes | Quản trị danh mục |
| 3. Đơn hàng | Đơn đang ở giai đoạn nào, đơn nào ghi sai / kẹt? | fct_orders, fct_order_issues | Vận hành |
| 4. Phiếu kho & nhập hàng | Nhập / xuất / hao hụt ra sao, NCC giao trễ không? | fct_inventory_movements, fct_purchase_orders | Kho, mua hàng |
| 5. Quảng cáo & marketing | Quảng cáo có lãi không (ROAS so với hoà vốn)? | fct_shopee_ads_daily, fct_shopee_listing_daily | Marketing |
| 6. Tốc độ bán | SP nào bán nhanh, bán lẻ hay nhờ combo? | fct_order_lines, fct_demand_daily | Mua hàng |
| 7. Đánh giá | Khách chê gì, SP nào bị chê nhiều? | fct_reviews | CSKH, sản phẩm |
| 8. Dự báo tồn kho | SKU nào sắp hết, khi nào cần đặt, đặt bao nhiêu? | mart_inventory_projection(_daily) | Mua hàng |
| 9. Dự báo nhu cầu | Học máy có tốt hơn quy tắc 10 ngày không? | mart_forecast_accuracy, ml_* | Mua hàng, đề tài |
| 10. Theo dõi 1 SP | SP đang ở giai đoạn nào, nên nhập thêm hay ngừng? | mart_product_lifecycle_monthly, mart_product_scorecard | Quản lý ngành hàng |
| **11. So sánh đa kênh** | Kênh nào đóng góp bao nhiêu, kênh nào hiệu quả hơn? | fct_orders | Quản lý |
| **12. Khách hàng** | Khách mới hay khách cũ, phân khúc nào đáng chăm sóc, giữ chân được bao lâu? | mart_customer_rfm, mart_customer_cohort_monthly | Marketing, CSKH |
| **13. Lãi lỗ (P&L)** | Từ doanh thu tới lãi, tiền "rơi" ở khoản nào? | mart_pnl_steps (từ mart_revenue_profit_monthly) | Quản lý, kế toán |
| **14. Sức khoẻ pipeline** | Pipeline chạy có ổn không, test có đạt, dữ liệu có mới không? | ops_* | Data Engineer |
| **15. Học máy: tổng hợp** | Mỗi bài toán dùng mô hình nào, tốt tới đâu? | ml_model_metrics | Đề tài, Data |
| **16. Học máy: đơn & khách** | Đơn nào sắp huỷ? Khách chia mấy nhóm? Ai sắp mua lại? | ml_m1_*, ml_m2_*, ml_m3_* | Vận hành, CSKH |
| **17. Học máy: đánh giá & combo** | Đánh giá nào lệch sao? Khách chê gì? Nên ghép combo nào? | ml_m4_*, ml_m5_rules | CSKH, sản phẩm |
| **18. Học máy: bất thường, SP, QC** | Ngày nào bán bất thường? SP nào có đường bán giống nhau? Tăng / giảm ngân sách QC listing nào? | ml_m7_*, ml_m8_*, ml_m9_* | Vận hành, marketing |

Trang 11–14 làm ngày 07/12/2026 (giai đoạn 9), trang 15–18 cùng ngày (giai đoạn 10). Trang 1–10 xem `docs/POWERBI.md`.

---

## 3. Trang 11 — So sánh đa kênh

**Mục đích:** đề tài là "thương mại điện tử **đa kênh**". Trang này cho thấy lakehouse gom được nhiều kênh về một mô hình chung và so sánh được với nhau.

**Chỉ số:**

| Chỉ số | Cách tính | Ghi chú |
|---|---|---|
| Doanh thu đặt | Tổng tiền đơn chưa huỷ / hoàn / xoá, theo ngày tạo đơn | Quy ước của doanh nghiệp (file PDF quy ước số liệu) |
| Tỉ trọng doanh thu | Doanh thu kênh / doanh thu mọi kênh cùng kỳ | DAX: `REMOVEFILTERS(dim_shop, dim_channel)` ở mẫu số |
| Giá trị đơn TB | Doanh thu đặt / số đơn tính doanh thu | |
| Tỉ lệ huỷ | Đơn huỷ / đơn tạo | |
| Tỉ lệ hoàn | Đơn hoàn / (đơn thành công + đơn hoàn) | Chỉ tính đơn đã kết thúc giao |
| Biên lãi gộp | Lãi gộp / doanh thu thực nhận | Giá vốn ước tính theo giá nhập |
| Phí sàn / doanh thu | (Phí sàn + affiliate) / doanh thu thực nhận | Shopee: phí thật từ Nhanh; TikTok: giả định |

**Visual:** 8 thẻ số; cột chồng doanh thu theo tháng × kênh; thanh tỉ trọng; ma trận kênh → shop có tô màu; cột tỉ lệ huỷ / hoàn và biên lãi theo kênh; đường giá trị đơn TB theo tuần.

**Gợi ý nhận xét:** kênh chiếm tỉ trọng lớn nhất `[điền từ trang 11]`; so sánh tỉ lệ huỷ / hoàn giữa sàn; kênh sỉ có giá trị đơn cao hơn nhiều nhưng biên thấp hơn (đúng bản chất bán sỉ).

**Thiết kế:**
- Lọc kênh qua `dim_shop` (cột tính "Kênh (shop)") chứ không qua `dim_channel`. Lý do: bảng lãi lỗ tháng chỉ nối với `dim_shop`, nên một slicer lọc được cả hai.
- Không nối `dim_shop` với `dim_channel`, để tránh hai đường lọc tới cùng một bảng.

## 4. Trang 12 — Khách hàng

**Mục đích:** phân tích khách hàng mới / quay lại, phân khúc RFM, và giữ chân theo cohort.

**Dữ liệu và quyền riêng tư:**
- `customer_key` là **mã băm SHA-256** tạo ở Silver, nên Gold không có số điện thoại / tên.
- File Parquet cho Power BI còn **không xuất mã băm**, chỉ xuất `customer_no` (số thứ tự).
- Hạn chế: mã khách tạo **theo từng sàn**, nên một người mua ở 2 sàn bị tính 2 khách. Số khách mua ở ≥ 2 kênh gần như bằng 0 là vì lý do này, không phải vì thật sự không ai mua 2 kênh. → Ghi vào phần hạn chế.

**RFM (`mart_customer_rfm`):** mốc = ngày dữ liệu cuối; chỉ tính đơn có doanh thu đặt.

| Thành phần | Ý nghĩa | Chấm điểm |
|---|---|---|
| R (Recency) | Số ngày từ lần mua cuối | Ngũ phân vị: 5 = mua gần nhất |
| F (Frequency) | Số đơn | **Ngưỡng cố định**: 1, 2, 3, 4–5, 6+ đơn = 1..5. Không dùng ngũ phân vị vì phần lớn khách chỉ mua 1 lần, chia 5 nhóm đều sẽ vô nghĩa |
| M (Monetary) | Tổng doanh thu đặt | Ngũ phân vị |

Phân khúc theo R và F (bảng RFM rút gọn hay dùng trong marketing):

| Phân khúc | Điều kiện | Hành động gợi ý (cột "Hành động gợi ý") |
|---|---|---|
| 1. VIP | R ≥ 4, F ≥ 4 | Ưu đãi riêng, mời dùng thử SP mới |
| 2. Trung thành | R ≥ 3, F ≥ 3 | Tích điểm, combo mua kèm |
| 3. Tiềm năng | R ≥ 4, F = 2 | Voucher đơn thứ 3 |
| 4. Khách mới | R ≥ 4, F = 1 | Chăm sóc sau mua |
| 5. Cần chăm sóc | R = 3, F ≤ 2 | Nhắc mua lại đúng chu kỳ dùng |
| 6. Nguy cơ mất | R ≤ 2, F ≥ 3 | Ưu đãi giữ chân ngay |
| 7. Ngủ đông | R = 2, F ≤ 2 | Kéo lại theo mùa / ngày đôi |
| 8. Đã mất | R = 1, F ≤ 2 | Không ưu tiên chi phí |

> RFM ở đây là **phân nhóm theo luật**. Nếu duyệt mô hình M2 (K-Means), có thể so sánh: luật RFM với K-Means trên (R, F, M) đã chuẩn hoá. Đây là đoạn hay để đưa vào chương học máy.

**Cohort (`mart_customer_cohort_monthly`):**
- Nhóm khách theo **tháng mua đầu**, đếm bao nhiêu % quay lại mua sau 1, 2, …, 12 tháng.
- Bảng nhiệt: dòng = tháng mua đầu, cột = tháng thứ N, màu đậm = giữ chân cao. Ẩn tháng 0 (luôn 100%) để màu không bị lệch.
- Measure "Giữ chân %" lấy mẫu số là số khách hoạt động ở tháng 0 của chính cohort đó, bằng `CALCULATE(..., months_since = 0)`.

**Các chỉ số theo kỳ (đọc từ fct_orders, theo khoảng ngày):**
- **Khách mua:** số khách có đơn trong kỳ.
- **Khách mới:** số đơn đầu tiên của khách rơi vào kỳ.
- **Khách quay lại** = khách mua − khách mới.
- **Tỉ trọng DT mua lại:** doanh thu từ đơn không phải đơn đầu.

**Cẩn thận khi đọc bảng cohort:** các cohort **đầu năm 2024 có tỉ lệ giữ chân cao bất thường**. Lý do: dữ liệu bắt đầu từ 01/2024, nên khách đã mua từ trước đó cũng bị xếp là "mua đầu" vào 01–03/2024 (hiện tượng *left-censoring*). Khi nhận xét, nên bỏ 3–6 cohort đầu, hoặc ghi chú hiện tượng này.

**Lưu ý khi trình bày:** RFM và cohort **không theo slicer ngày** (là ảnh chụp tại ngày dữ liệu cuối); chỉ lọc được theo kênh. Ghi rõ điều này trên trang và trong báo cáo.

**Test:**
- `customer_key` và `customer_no` không trùng.
- Phân khúc chỉ nhận 8 giá trị.
- `assert_rfm_reconciles_orders`: tổng đơn và doanh thu trong RFM khớp `fct_orders`.
- Cohort: số khách hoạt động ≤ số khách của cohort.

## 5. Trang 13 — Lãi lỗ (P&L)

**Mục đích:** trình bày báo cáo kết quả kinh doanh theo bước: doanh thu thực nhận → trừ giá vốn → trừ phí sàn → trừ affiliate → trừ quảng cáo → trừ chi phí khác = **lãi đóng góp**.

**Dữ liệu:**
- `mart_pnl_steps` xoay cột của `mart_revenue_profit_monthly` thành 6 dòng / tháng × shop.
- Chi phí mang dấu âm, nên cộng mọi bước ra đúng lãi đóng góp.
- Test `assert_pnl_steps_reconcile`: tổng các bước = `contribution_profit` của bảng gốc, lệch ≤ 1 đồng / dòng. Đã đạt trên toàn bộ 179 dòng tháng × kênh × shop.

**Visual:**
- **Biểu đồ thác nước (waterfall):** mỗi bước là một cột tăng / giảm; Power BI tự vẽ cột Tổng. Đây là hình nên đưa vào báo cáo.
- Biên lãi đóng góp theo shop.
- Doanh thu và lãi theo tháng; các tỉ lệ (biên gộp, biên đóng góp, phí sàn / DT, quảng cáo / DT) theo tháng.
- Ma trận lãi lỗ: dòng = khoản mục, cột = tháng, dòng Tổng = lãi đóng góp. Giống bảng P&L của kế toán.

**Quy ước:**
- Số theo **tháng**: tháng được tính khi ngày 1 của tháng nằm trong khoảng ngày. Slicer ngày trang này **không đồng bộ** với trang 1–7, mặc định 12 tháng trọn gần nhất (`PNL_RANGE` trong `build_pbip.py`).
- **Số giả định** (cột `is_assumed`):
  - Phí sàn và affiliate TikTok (chưa có file đối soát).
  - Quảng cáo TikTok theo % giả định.
  - Chi phí khác theo `seed_cost_assumptions`.
- Quảng cáo Shopee: chỉ dùng **số thật** (từ 19/05/2026). Tháng trước đó quảng cáo Shopee = 0 trong P&L, **không** dùng số mô phỏng của trang 5.
- **Cẩn thận khi nhận xét:** biểu đồ tỉ lệ theo tháng cho thấy biên lãi đóng góp **giảm rõ từ 05–06/2026** và quảng cáo / DT tăng vọt. Đây chủ yếu là do **từ tháng đó mới có số quảng cáo thật**, trước đó quảng cáo Shopee = 0. Không phải kinh doanh xấu đi. So sánh lãi đóng góp trước và sau 05/2026 là so sánh không cùng cơ sở → nêu trong phần hạn chế, hoặc chỉ so sánh từ 06/2026.

## 6. Trang 14 — Sức khoẻ dữ liệu và pipeline

**Mục đích:** cho thấy lakehouse **vận hành được và đo lường được**, không chỉ "chạy một lần ra số". Phần này thường được hỏi khi bảo vệ đề tài Data Engineering.

**Nguồn:**
- Task `record_run_stats` của DAG ghi sau mỗi lần chạy vào `lakehouse.ops`:
  - `pipeline_task_runs`: thời gian từng task.
  - `dbt_node_results`: kết quả từng model / test dbt.
  - `storage_stats`: dung lượng từng tầng trên MinIO.
- `export_powerbi.py` đếm thêm số dòng mọi bảng ở Bronze / Silver / Intermediate / Gold / ML → `ops_table_inventory`.

**Visual:**
- Thẻ số lần chạy gần nhất: thời gian, % task thành công, số model, số test, % test đạt, số cảnh báo / lỗi, dung lượng.
- Thời gian từng bước (Bronze, Silver, Gold, ML, xuất) mỗi lần chạy; thời gian từ đầu tới cuối.
- Kết quả dbt theo tầng; dung lượng theo tầng; bảng các model / test chậm nhất; kiểm kê bảng và số dòng mỗi tầng.

**Số kỹ thuật để ghi báo cáo** (không phải số kinh doanh, được phép ghi):

| Hạng mục | Kết quả |
|---|---|
| Chạy toàn bộ (full) | 21,4 phút: Bronze 14,0 · Silver 5,2 · dbt 1,4 phút |
| Chạy tăng dần (incremental) | 13,5 phút |
| Chạy tăng dần có ML | `ml_forecast` 207 giây, `dbt_forecast` 24,5 giây, `export_powerbi` 38 giây, `dbt_build` 129 giây |
| Một lần chạy dbt (manual 07/12 03:08 UTC) | 34 model, 4 seed, 260 test: 256 đạt, 4 cảnh báo (cảnh báo là báo cáo nghiệp vụ như đơn kẹt, hàng chết, tồn âm hôm nay, thiếu lead time; không phải lỗi dữ liệu) |
| Số bảng | Bronze 21, Silver 24, Intermediate 6, Gold 29 (+ 3 mart mới), ML 5 |
| Dung lượng | Bronze ~575 MB (gồm snapshot Iceberg cũ), Silver ~190 MB, Gold ~38 MB, Landing ~180 MB |

**Lưu ý:**
- Task `record_run_stats` chạy **sau** `export_powerbi`, nên trang 14 thấy tới lần chạy **trước** lần xuất gần nhất. Muốn thấy luôn lần hiện tại, đổi thứ tự trong DAG (`stats >> export_powerbi`); đánh đổi là thời gian của chính bước xuất không được ghi.
- Thời gian lưu UTC, trang hiển thị giờ Việt Nam (+7).

## 7. Trang 5 — vì sao có dữ liệu quảng cáo "mô phỏng"

- File quảng cáo Shopee thật chỉ có từ **19/05/2026**, còn đơn hàng / listing có từ 01/2024.
- Model `int_shopee_ads_simulated` sinh lịch sử 01/2024 → 18/05/2026 từ:
  - hồ sơ từng chiến dịch thật;
  - mùa vụ lấy từ lượt click listing thật (ngày đôi, Tết tự có);
  - nhiễu giả ngẫu nhiên `xxhash64`, nên chạy lại ra đúng số cũ.
- Cột `data_source` = "Thật" / "Mô phỏng". Lãi lỗ không dùng số mô phỏng.
- **Khi viết báo cáo phải nói rõ:** phân tích quảng cáo trước 19/05/2026 dùng số mô phỏng để minh hoạ dashboard, **không dùng để kết luận kinh doanh**.

---

## 8. Quyết định thiết kế (dùng cho chương "Thiết kế hệ thống")

| Quyết định | Lý do | Phương án bị loại |
|---|---|---|
| Power BI đọc **Parquet** xuất từ Gold, không nối thẳng Trino | Power BI chỉ nối Trino qua ODBC bên thứ ba (cài trên từng máy). Parquet có sẵn connector, giữ kiểu dữ liệu, chốt số theo lần chạy | DirectQuery qua ODBC |
| Dự án Power BI **sinh bằng code** (PBIP / PBIR) | Tái tạo được, xem được thay đổi trong git, sửa hàng loạt nhanh | Kéo thả tay trong Desktop |
| Mô hình **galaxy schema**, quan hệ một chiều, **không nối dim với dim** | Tránh đường lọc mơ hồ, DAX dễ đoán | Snowflake |
| Measure tiền có bản "(tr)" cho thẻ số | Power BI không thu nhỏ bằng định dạng `#,0,,` | Chuỗi định dạng |
| F của RFM dùng ngưỡng cố định | Phần lớn khách chỉ mua 1 lần → ngũ phân vị không chia được | Ngũ phân vị |
| P&L xoay thành từng bước + test đối soát | Vẽ được thác nước, chứng minh số khớp bảng gốc | Tính từng khoản bằng DAX |
| Quảng cáo mô phỏng là **model dbt có cờ**, không sửa dữ liệu gốc | Minh bạch, tái tạo được, tách khỏi lãi lỗ | Sinh file giả trong landing |
| Không xuất mã băm khách ra Power BI | Giảm rủi ro lộ dữ liệu cá nhân | Xuất `customer_key` |

## 9. Lỗi đã gặp và cách xử lý (dùng cho mục "Khó khăn")

| Vấn đề | Nguyên nhân | Cách xử lý |
|---|---|---|
| Power BI báo *Failed to load the report* | Sinh báo cáo ở định dạng cũ (1 file `report.json`) | Chuyển sang PBIR, kiểm từng file bằng JSON schema của Microsoft |
| Trino lỗi vượt 150 stage | CTE dùng 11 lần trong `UNION ALL` | Dùng `ROW` + `CROSS JOIN UNNEST` |
| Số trong lý do đề xuất bị dạng 1.2E1 | `cast(double as varchar)` | `format('%.1f', x)` |
| Thẻ số hiện đủ 12 chữ số | Định dạng `#,0.0,,` không thu nhỏ trong Power BI | Thêm measure "(tr)" = giá trị / 1.000.000 |
| Slicer chọn 1 tự chọn "(Blank)" → trang 10 trống | Slicer chọn đơn lấy giá trị đầu tiên | Đặt sản phẩm mặc định trong slicer |
| Cây trang 6 hiện cả SKU không bán | Bảng nhu cầu có đủ mọi ngày (giá trị 0) → TB 10 ngày = 0 thay vì trống | Measure cây trả trống khi SL nhu cầu trống; sắp theo SL giảm dần |
| Trang 5 trống | Khoảng ngày trước khi có dữ liệu quảng cáo | Sinh lịch sử quảng cáo mô phỏng có cờ |
| SQLite của catalog bị khoá khi Spark MERGE | SQLite chỉ cho 1 bên ghi | WAL + busy_timeout + 1 kết nối |
| M4: F1 phân loại đánh giá ≈ 0,99 "đẹp giả" | Dòng mẫu Shopee ("Chất liệu:kém") nói thẳng số sao | Bỏ các dòng "khoá:giá trị" trước khi học; bài toán thật là đoán lý do chê |
| M3: "61 nghìn khách sẽ mua lại" (vô lý, tỉ lệ thật 3%) | `class_weight='balanced'` thổi phồng xác suất | Hiệu chỉnh isotonic trên tập kiểm tra trước khi chấm điểm hiện tại |
| M9: độ co giãn β = 2,5 (> 1, vô lý) | Nội sinh: chi phí QC tăng theo lưu lượng | Báo cáo β là tương quan; mô phỏng dùng β giới hạn 0,2–0,8; đề xuất A/B test |
| Ghi bảng ml lỗi "mismatched column types" | `comment_id` là số trong dữ liệu thật, bảng khai báo chữ | Ép kiểu theo khai báo bảng trước khi INSERT |
| Không gõ được lệnh có "_" hoặc "." trong tab Exec của Docker Desktop | Công cụ điều khiển máy gõ ký tự đặc biệt qua clipboard | Đặt tên script không có ký tự đặc biệt (`runmlbg`, `runmlnext`) |
| Máy chậm khi bật đủ dịch vụ | Spark, Airflow, Grafana, Prometheus cùng chạy | Chỉ bật minio + iceberg-rest + trino khi xem báo cáo; bật Airflow khi cần chạy pipeline |

## 10. Hạn chế và hướng phát triển

- **Định danh khách theo sàn:** chưa gộp được 1 khách mua nhiều sàn.
  - Hướng: khớp theo SĐT băm thống nhất giữa các sàn, nếu nguồn cho phép.
- **Quảng cáo:** chỉ có Shopee thật, từ 05/2026; TikTok là tỉ lệ giả định.
- **Chi phí giả định:** phí TikTok, chi phí khác → biên lãi TikTok chỉ mang tính ước lượng.
- **Pipeline:**
  - Chạy theo lô (ngày), chưa realtime.
  - Power BI đọc file xuất (Import), chưa DirectQuery.
- **Dự báo:**
  - Chưa phục hồi nhu cầu bị chặn khi hết hàng.
  - Chưa có khoảng tin cậy (xem `docs/DU_BAO_NHU_CAU.md` mục 6).

## 11. Danh sách hình cần chụp cho báo cáo

1. Sơ đồ kiến trúc (đã có trong tài liệu kỹ thuật).
2. Airflow: DAG `lakehouse_pipeline` dạng Graph, một lần chạy thành công.
3. MinIO: các bucket / thư mục theo tầng.
4. dbt: lineage graph (`dbt docs generate` → `dbt docs serve`), một model Gold.
5. Power BI:
   - mô hình dữ liệu (Model view);
   - trang 1, 5, 6 (mở rộng cây), 8, 9, 10;
   - **11, 12 (bảng nhiệt cohort), 13 (thác nước), 14**.
6. Trang 9: bảng so sánh WAPE 3 phương pháp và biểu đồ tầm quan trọng đặc trưng.
7. Trang 14: thời gian từng bước và kết quả test, làm bằng chứng vận hành.

> Khi chụp: chọn khoảng ngày và bộ lọc giống nhau giữa các hình. Nếu phải ẩn số thật, chụp ở chế độ % (tỉ trọng, biên, tỉ lệ) hoặc làm mờ trục giá trị.

## 12. Số cần điền khi viết (lấy từ báo cáo, quyết định che hay không)

- [ ] Tỉ trọng doanh thu từng kênh, 12 tháng gần nhất — trang 11
- [ ] Tỉ lệ huỷ / hoàn từng kênh — trang 11
- [ ] Tỉ lệ khách mua ≥ 2 lần theo kênh mua đầu — trang 12
- [ ] Giữ chân tháng 1 / 3 / 6 / 12 — trang 12
- [ ] Phân bố khách theo 8 phân khúc RFM — trang 12
- [ ] Biên lãi gộp, biên lãi đóng góp 12 tháng — trang 13
- [ ] WAPE 30 ngày của 3 phương pháp dự báo — trang 9
- [ ] Thời gian chạy pipeline, số test — trang 14 (số kỹ thuật, ghi được)

---

## 13. Học máy (giai đoạn 10): ý chính để viết chương "Mô hình"

Chi tiết từng bài toán (dữ liệu, đặc trưng, nhãn, chia dữ liệu, mô hình, chỉ số, kết quả, hạn chế): `docs/ML_MO_HINH.md`. Phần này chỉ gom ý để viết.

**Cấu trúc chương gợi ý:**
1. Tổng quan 9 bài toán: bảng *bài toán → giá trị kinh doanh → loại học máy → mô hình so sánh → chỉ số*.
2. Phương pháp chung:
   - chia theo thời gian;
   - so sánh nhiều mô hình, chọn theo chỉ số chính;
   - chỉ số hợp với từng loại bài toán;
   - hiệu chỉnh xác suất;
   - ẩn danh.
3. Mỗi bài toán 1 mục: dữ liệu → đặc trưng → mô hình → kết quả (bảng + hình Power BI) → nhận xét → hạn chế.
4. Tích hợp vào lakehouse:
   - task `ml_models` trong DAG;
   - kết quả ghi vào Iceberg `lakehouse.ml`;
   - dbt khai báo source;
   - xuất Parquet sang Power BI.

   Đây là điểm khác so với làm ML rời rạc trên notebook.

**Kết quả** (chỉ số chất lượng mô hình, ghi được vào báo cáo):

| Bài toán | Kết quả chính | Thông điệp cho báo cáo |
|---|---|---|
| M1 đơn huỷ / hoàn | PR-AUC ≈ 0,21 (nền 0,17), ROC-AUC ≈ 0,56 | Khó dự đoán từ thông tin đơn; vẫn giúp ưu tiên 10% đơn rủi ro (lift ≈ 1,5). Nói thẳng là yếu, giải thích vì sao |
| M2 cụm khách | K-Means K = 3, silhouette 0,45; DBSCAN thất bại (0,08) | DBSCAN không hợp dữ liệu RFM liền khối; cụm K-Means khác RFM luật (ARI 0,16) |
| M3 mua lại 90 ngày | PR-AUC 0,068 (nền 0,030), lift top 10% = 2,5 | Logistic thắng mô hình cây: tín hiệu chủ yếu tuyến tính (recency, số đơn) |
| M4 nội dung đánh giá | F1 khen/chê 0,99; F1 lý do chê 0,41 | Khen / chê dễ; lý do chê khó. Đã bỏ dòng mẫu Shopee để tránh "học vẹt" số sao |
| M5 mua kèm | 187 luật, 120 gợi ý combo mới; confidence học 0,26 → kiểm tra 0,25 | Luật ổn định theo thời gian → đáng tin để làm combo |
| M6 dự báo | Gradient Boosting 0,196 < Ridge 0,202 < RF 0,212 < TB10 0,285 < Holt-Winters 0,309 | Học máy giảm 31% sai số so với cách đang làm; đặc trưng quan trọng hơn thuật toán |
| M7 bất thường | Isolation Forest ít cờ, tập trung; z-score cờ nhiều, 59–70% không giải thích được | Không có nhãn → đánh giá bằng sự kiện đã biết (ngày đôi). Kết hợp 2 cách là thực tế nhất |
| M8 cụm đường bán | Silhouette 0,15 | Kết quả "âm tính" cũng là kết quả: đường bán không chia nhóm rõ → luật vòng đời đơn giản là đủ |
| M9 quảng cáo | Random Forest R² 0,78; β quan sát 2,5 | **Điểm hay nhất để thảo luận:** tương quan ≠ nhân quả (nội sinh), nên giới hạn β khi mô phỏng, cần A/B test |

**Những điểm "ăn điểm" khi bảo vệ:**
- **Không rò rỉ tương lai.** Mọi bài toán chia theo thời gian. M1 tính lịch sử khách bằng cửa sổ "đến đơn trước"; M3 dùng ảnh chụp tại mốc; M6 dùng backtest rolling-origin.
- **Chọn chỉ số đúng.** PR-AUC cho lớp hiếm (huỷ 17%, mua lại 3%); không dùng accuracy (luôn đoán "không" đã đúng 97% ở M3).
- **Xác suất đã hiệu chỉnh** (isotonic): con số "38% khả năng huỷ" trên trang 16 là xác suất thật, không phải điểm thô.
- **Nói thẳng kết quả yếu** (M1, M8) và giải thích. Giảng viên đánh giá cao hơn khi số đẹp mà không ai giải thích được.
- **Phát hiện bẫy dữ liệu:**
  - M4: dòng mẫu Shopee làm F1 cao giả.
  - M9: β > 1 do nội sinh.
  - Cohort 2024 bị left-censoring (mục 4).
  - Biên lãi giảm từ 05/2026 do bắt đầu có số quảng cáo thật (mục 5).
- **Tích hợp vào pipeline**, không phải notebook rời: chạy lại hằng ngày cùng DAG, kết quả có lịch sử và lên dashboard.

**Hình nên chụp (thêm vào mục 11):**
- trang 15 (bảng tổng hợp + WAPE M6);
- trang 16 (ROC M1, thập phân vị M1 / M3, elbow M2);
- trang 17 (từ khoá chê / khen, bảng luật mua kèm);
- trang 18 (đường bán các cụm M8, mô phỏng ngân sách M9).

**Đem lên Colab:** `ml/colab/TLCN_ML_Colab.ipynb`, hướng dẫn ở `docs/ML_MO_HINH.md` mục 4. Dữ liệu đặc trưng ở `exports/ml_features/` (mã khách đã băm lại; vẫn là dữ liệu thật, không chia sẻ).

**Hạn chế chung để ghi:**
- Dữ liệu 1 doanh nghiệp, khoảng 3 năm.
- Thiếu biến khuyến mãi / giá đối thủ (phương thức thanh toán, tỉnh giao, hãng vận chuyển đã bổ sung ở giai đoạn 10b).
- Mã khách theo sàn.
- Quảng cáo thật chỉ khoảng 6 tháng.
- Tinh chỉnh tham số đã làm bằng Optuna (mục 15); chưa thử mô hình học sâu.
- Chưa có mô hình học sâu (PhoBERT cho M4 là hướng phát triển).

## 15. Nghiên cứu học máy có kiểm chứng (giai đoạn 10b) — ý chính cho chương "Thực nghiệm"

**Viết gì:**
- Bổ sung đặc trưng nghiệp vụ: phương thức thanh toán (COD / trả trước / kết hợp), tỉnh → miền giao, giao nội tỉnh / nội
  miền so với kho, hãng vận chuyển, phí ship, cho xem hàng, tỉ lệ huỷ lịch sử của sản phẩm. Giải thích vì sao các đặc
  trưng này hợp lý (COD dễ bị bom hàng; giao xa dễ hoàn).
- Giao thức đánh giá (vẽ sơ đồ dòng thời gian train | validation | test cho M1, M6): xem `docs/ML_MO_HINH.md` mục 5.
- Mỗi mô hình sâu (M1, M3, M4, M6) có 1 bảng: chỉ số test + CI 95% của mọi mô hình và baseline; 1 bảng kiểm định;
  1 hình ablation (đặc trưng mới đóng góp bao nhiêu); 1 hình SHAP.
- Tinh chỉnh: bảng "mặc định → tốt nhất" (cột `pr_auc_cv_mac_dinh` / `pr_auc_cv_tot_nhat` trong `report_m1.md`) và
  hình mức ảnh hưởng tham số (fANOVA).
- Bài toán nhẹ: 1 đoạn + 1 hình độ nhạy mỗi bài.

**Lấy số ở đâu:** `ml/research/outputs/ket_qua_ML.xlsx` (sheet `tong_hop`, `so_sanh_mo_hinh`, `kiem_dinh`, `ablation`),
hình ở `ml/research/outputs/figures/`.

**Câu trả lời sẵn cho hội đồng:**
- *Sao biết mô hình không "học vẹt"?* Test là giai đoạn sau, khoá đến cuối; có CI và kiểm định cặp với baseline.
- *Sao biết tinh chỉnh không overfit validation?* Tinh chỉnh bằng CV trên train; validation chỉ để chọn mô hình;
  test chưa từng dùng.
- *Đặc trưng thanh toán / vùng có ích thật không?* Ablation: bỏ nhóm đó → PR-AUC giảm bao nhiêu (sheet `ablation`).
- *Sao không dùng accuracy?* Lớp huỷ / hoàn và lớp mua lại là thiểu số → PR-AUC, lift.

## 14. Nhật ký thay đổi

| Ngày | Thay đổi |
|---|---|
| 07/12/2026 | Sửa cây trang 6 (chỉ SKU có bán, sắp theo SL). Thêm quảng cáo mô phỏng cho trang 5 |
| 07/12/2026 | Thêm trang 11 Đa kênh, 12 Khách hàng, 13 Lãi lỗ, 14 Sức khoẻ pipeline. Thêm 3 mart Gold, 2 test đối soát, 5 bảng ops xuất cho Power BI |
| 07/12/2026 | Giai đoạn 10: 9 bài toán học máy (M1–M9), task `ml_models` trong DAG, M6 thêm Holt-Winters / Ridge / Random Forest, trang 15–18, notebook Colab, `docs/ML_MO_HINH.md` |
| 07/12/2026 | Giai đoạn 10b: Silver thêm thanh toán / tỉnh giao / phí ship, seed tỉnh → miền, `fct_orders` thêm 13 cột; M1 / M3 thêm đặc trưng; gói `ml/research` (Optuna, CI, kiểm định, ablation, SHAP), container `research` + `start_research.bat`, `scripts/ml_best_params.json` |
