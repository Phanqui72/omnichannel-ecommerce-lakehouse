# BỐI CẢNH ĐỂ VIẾT BÁO CÁO TLCN — đưa file này cho Claude ở phiên khác

> **Dành cho Claude đọc file này:** bạn sẽ giúp sinh viên viết **báo cáo tiểu luận chuyên ngành (TLCN) / đồ án** bằng tiếng Việt.
> File này là bản tóm tắt đầy đủ về dự án đã làm xong. Đọc hết trước khi viết, rồi đọc các tài liệu đính kèm (mục 11)
> khi cần chi tiết. **Không bịa số liệu**: số nào không có trong file này hay tài liệu đính kèm thì để `[cần bổ sung]`.

Cập nhật: 07/12/2026.

---

## 1. Thông tin chung

| Mục | Nội dung |
|---|---|
| Tên đề tài | **Xây dựng Data Lakehouse cho bài toán quản lý thương mại điện tử đa kênh** |
| Loại | Tiểu luận chuyên ngành Kỹ thuật dữ liệu (dùng tiếp làm đồ án tốt nghiệp) |
| Trường / khoa | Trường ĐH Công nghệ Kỹ thuật TP.HCM (HCMUTE) — Khoa Công nghệ Thông tin |
| Sinh viên / MSSV / GVHD / mã lớp | `[cần bổ sung]` |
| Mã nguồn | Repo GitHub `omnichannel-ecommerce-lakehouse` (nhánh `qui-dev`), thư mục `lakehouse/` |
| Báo cáo mẫu về **hình thức** | `bao-cao-TLCN-Quoc-Son.docx` (nhóm khác, cùng khoa) — chỉ học **bố cục, văn phong, cách đánh số hình / bảng, trang bìa, phiếu nhận xét, mục lục, tài liệu tham khảo**; KHÔNG lấy nội dung |

## 2. Quy tắc khi viết (bắt buộc)

1. **Dữ liệu:** toàn bộ dữ liệu giao dịch trong lakehouse là **giả lập** (bộ `dataset/`), sinh từ khuôn một mẫu dữ liệu thật
   của doanh nghiệp (`du_lieu_mau`). Chỉ danh mục sản phẩm (tên, SKU, giá niêm yết, combo, danh mục) lấy từ mẫu thật.
   - Mọi con số mô hình / dashboard **đưa vào báo cáo được** (không phải số kinh doanh thật).
   - **Không** nêu tên doanh nghiệp thật, **không** trích dữ liệu trong `du_lieu_mau`.
   - Viết: "dữ liệu giả lập dựa trên cấu trúc dữ liệu thực tế của một doanh nghiệp bán lẻ đa kênh".
   - Lưu ý: `docs/GHI_CHU_BAO_CAO.md` còn câu "dữ liệu đề tài là dữ liệu thật…" — câu đó **đã lỗi thời**, làm theo quy tắc này.
2. Văn phong học thuật, ngôi "nhóm" / "đề tài"; mỗi hình / bảng có số thứ tự + chú thích + được nhắc trong đoạn văn.
3. Tài liệu tham khảo đánh số [1], [2]… (tài liệu chính thức của Apache Spark, Iceberg, Trino, dbt, Airflow, MinIO,
   Power BI, scikit-learn, Optuna, SHAP; bài báo Lakehouse của Armbrust và cộng sự, CIDR 2021; sách Kimball về mô hình chiều).
4. Thuật ngữ tiếng Anh giữ nguyên lần đầu kèm giải thích tiếng Việt (ví dụ "rò rỉ nhãn (data leakage)").
5. Hình: chỗ nào cần ảnh chụp màn hình thì ghi `[HÌNH: mô tả – nguồn]` để sinh viên tự chụp chèn vào (danh sách ở mục 10).

## 3. Bài toán và mục tiêu

**Bối cảnh:** doanh nghiệp bán lẻ mỹ phẩm / tiêu dùng bán trên **Shopee (2 shop HCM, Hà Nội), TikTok Shop (2 shop)** và
**kênh Admin** (bán sỉ B2B, Zalo/Facebook). Đơn và kho quản lý trên phần mềm **Nhanh.vn**; dữ liệu Shopee (hiệu quả sản
phẩm, đánh giá, quảng cáo) xuất riêng; một số bảng nhập tay (danh mục quản trị, combo, thời gian nhập hàng, kế hoạch nhập).
Dữ liệu phân tán, mỗi kênh một định dạng → khó trả lời câu hỏi vận hành xuyên kênh.

**Mục tiêu:**
1. Xây lakehouse theo kiến trúc **Medallion** (Landing → Bronze → Silver → Gold) trên định dạng bảng mở **Apache Iceberg**.
2. Chuẩn hoá quy ước tính số liệu (doanh thu đặt, doanh thu thực nhận, quà tặng, đơn sỉ, trả hàng một phần, phí sàn…).
3. Kiểm thử chất lượng dữ liệu tự động (dbt test, đối soát).
4. Điều phối tự động hằng ngày (Airflow) + giám sát (Prometheus / Grafana).
5. Báo cáo BI 18 trang (Power BI) cho các vai trò: quản lý, vận hành, kho, marketing, CSKH.
6. **9 bài toán học máy cổ điển** trên tầng Gold + nghiên cứu thực nghiệm có kiểm chứng.

**Phạm vi:** xử lý theo lô (batch, hằng ngày), không realtime; giai đoạn dữ liệu **01/01/2024 → 09/11/2026** (1.044 ngày).

## 4. Dữ liệu nguồn (bộ giả lập `dataset/`, phiên bản v2 — 03/12/2026)

- ~**1,3 triệu bản ghi**, **8.276 file** JSONL nén gzip (~183 MB), cấu trúc "phong bì" giống hệt dữ liệu trích từ API thật:
  `{"_source","_entity","_batch_id","_extracted_at","_request","data":{…}}`.
- Phân vùng: `source=<nhanh|shopee|manual>/entity=<bảng>/dt=YYYY-MM-DD/…jsonl.gz` (dt = ngày landing).
- Nguồn **Nhanh**: orders (~192 nghìn đơn, ~504 nghìn phiên bản đơn), orders_deleted, products, inventory (tồn theo ngày),
  inventory_bills (phiếu kho), inventory_bills_deleted, combos, categories, brands, depots (5 kho).
- Nguồn **Shopee**: product_performance (theo listing × ngày), reviews, ads_campaign_daily, ads_daily_summary.
- Nguồn **manual**: category, product_category, shopee_listing_map, shop, gift_list, lead_time, purchase_orders.
- Tên / SĐT / địa chỉ khách là **giả nhưng trông như thật** → để chứng minh bước che / loại PII ở Silver.
- Bộ sinh dữ liệu: `dataset/_generator/` (generate.py, validate.py — kiểm tra không trùng id với mẫu thật).
- Chi tiết: `dataset/README.md`.

## 5. Kiến trúc và công nghệ (chạy hoàn toàn bằng Docker Compose trên 1 laptop)

```
Nguồn (Nhanh, Shopee, file tay) → Landing (MinIO, JSONL.gz)
  → Bronze (Spark → Iceberg, giữ nguyên bản gốc + cột truy vết)
  → Silver (Spark: parse JSON, chuẩn hoá kiểu, khử trùng phiên bản, MERGE gia tăng, loại PII)
  → Gold (dbt-trino: staging → intermediate → dim / fact / mart, 200+ test)
  → Học máy (Python/scikit-learn đọc Gold, ghi schema ml)
  → Xuất Parquet → Power BI (18 trang)
Điều phối: Airflow · Catalog: Iceberg REST (SQLite) · Giám sát: Prometheus + statsd-exporter + Grafana
```

| Thành phần | Phiên bản / vai trò |
|---|---|
| MinIO | Object storage (S3) cho landing + warehouse Iceberg |
| Apache Iceberg + REST Catalog | Định dạng bảng mở: ACID, MERGE, time travel, đổi schema không ghi lại dữ liệu |
| Apache Spark 3.5.3 | Job Bronze / Silver (`jobs/bronze_ingest.py`, `silver_orders.py`, `silver_inventory.py`, `silver_shopee.py`, `silver_catalog.py`) |
| Trino 460 | Engine SQL cho Gold, truy vấn ad-hoc |
| dbt-trino | Mô hình hoá Gold + kiểm thử chất lượng (sources, models, seeds, tests) |
| Apache Airflow 2.10.3 | DAG `lakehouse_pipeline` chạy hằng ngày (image tự build có dbt + docker SDK) |
| Prometheus, statsd-exporter, Grafana | Thu thập số liệu vận hành Airflow, dashboard giám sát |
| Power BI Desktop (PBIP / PBIR) | Báo cáo **sinh bằng code** (`powerbi/build_pbip.py`, `pbip_model.py`) |
| Python: scikit-learn 1.5.2, pandas, Optuna, SHAP | Học máy và nghiên cứu thực nghiệm |
| Docker Compose | Toàn bộ hạ tầng; profile `research` cho Jupyter |

**Quyết định thiết kế quan trọng** (đủ để viết mục "Lựa chọn công nghệ / thiết kế"): xem `docs/GHI_CHU_BAO_CAO.md` mục 8.
Ví dụ: Iceberg thay Delta (catalog REST mở, Trino đọc / ghi tốt); Spark cho Bronze / Silver (parse JSON lồng, MERGE),
dbt-trino cho Gold (SQL, test, lineage); Power BI đọc Parquet thay vì DirectQuery qua ODBC; galaxy schema, quan hệ một chiều.

## 6. Từng tầng (nội dung chương triển khai)

### 6.1 Landing → Bronze
- Job Spark đọc file theo phân vùng `dt`, ghi bảng Iceberg `bronze.<nguồn>_<bảng>` giữ nguyên cột `data` (JSON) + cột truy vết
  (`_batch_id`, `_extracted_at`…). Nạp **gia tăng** theo ngày landing; chạy lại được (idempotent).
- Chi tiết: `docs/PIPELINE_BRONZE_SILVER.md`.

### 6.2 Silver
- Parse JSON theo schema khai báo, ép kiểu, quy đổi múi giờ Việt Nam, **lấy phiên bản mới nhất** của mỗi đơn
  (window theo updatedAt), MERGE INTO (UPDATE / INSERT) chỉ những đơn thay đổi.
- Tách đơn → dòng hàng, combo → SKU thành phần; đánh dấu quà tặng, đơn sỉ, đơn xoá, phiếu trả hàng một phần.
- **Bỏ PII**: không lưu tên, SĐT, địa chỉ khách; chỉ giữ **tỉnh** giao hàng; khách được định danh bằng khoá băm.
- **Giai đoạn 10b (mới):** thêm thông tin **thanh toán, tỉnh giao, phí ship** lấy ở **phiên bản ĐẦU TIÊN** của đơn
  (lúc đặt) — xem mục 8.4 về rò rỉ nhãn; `ALTER TABLE ADD COLUMN` + backfill `--full --backfill-orders`.
- dbt test trên Silver (not_null, unique, accepted_values, relationships): `docs/DBT_KIEM_TRA_SILVER.md`.

### 6.3 Gold (dbt-trino) — `docs/DBT_GOLD.md`, `docs/DBT_GOLD_BAO_CAO.md`, `docs/DBT_INTERMEDIATE.md`, `docs/DBT_SEEDS.md`
- **Intermediate (6):** int_order_lines_enriched, int_order_line_sku_split, int_order_platform_fee,
  int_inventory_movements, int_product_activity, int_shopee_ads_simulated.
- **Dimension (7):** dim_date, dim_channel, dim_shop, dim_depot, dim_product, dim_product_current, dim_shopee_item.
- **Fact (12):** fct_orders, fct_order_lines, fct_order_issues, fct_demand_daily, fct_inventory_daily,
  fct_inventory_movements, fct_purchase_orders, fct_reviews, fct_product_changes, fct_product_issues,
  fct_shopee_ads_daily, fct_shopee_listing_daily.
- **Mart (9 + 4 dự báo):** mart_sales_daily, mart_revenue_profit_monthly, mart_pnl_steps, mart_customer_rfm,
  mart_customer_cohort_monthly, mart_inventory_health, mart_product_lifecycle_monthly, mart_shopee_ads_monthly,
  mart_shopee_listing_funnel_monthly; mart_forecast_accuracy, mart_inventory_projection(_daily), mart_product_scorecard.
- **Seeds:** quy ước trạng thái, phí sàn, tỉnh → miền (34 tỉnh sau sáp nhập 07/2025)…
- **Kiểm thử:** ~**255 test dbt mỗi lần chạy** (Silver + Intermediate + Gold), gồm test **đối soát** doanh thu, giá vốn,
  P&L (`assert_pnl_steps_reconcile`), RFM (`assert_rfm_reconciles_orders`). Kết quả test lưu bảng `ops_dbt_results`, hiện ở trang 14.
- Quảng cáo trước giai đoạn có dữ liệu thật được **mô phỏng có cờ** (`is_simulated`, `data_source`) trong một model dbt,
  không sửa dữ liệu gốc.

### 6.4 Điều phối và giám sát — `docs/AIRFLOW_PIPELINE.md`
- DAG `lakehouse_pipeline`: landing/bronze → silver → `dbt_build` → `ml_forecast` → `dbt_forecast` → `ml_models`
  → `export_powerbi` (+ dashboard HTML). Spark được gọi qua docker socket (`docker exec spark-master spark-submit …`).
- Bảng vận hành: `ops_task_runs` (thời gian từng bước), `ops_dbt_results`, `ops_storage`, `ops_table_inventory`.
- Prometheus + Grafana theo dõi Airflow (statsd).

### 6.5 Power BI (18 trang) — `docs/POWERBI.md`, `docs/GHI_CHU_BAO_CAO.md` mục 2–7
~320 visual, ~330 measure DAX, 55 bảng, 60 quan hệ; dự án lưu dạng văn bản (PBIP/PBIR), sinh bằng code, commit vào git.
Trang: 1 Tổng quan · 2 Sản phẩm · 3 Đơn hàng · 4 Phiếu kho & nhập hàng · 5 Quảng cáo & marketing · 6 Tốc độ bán ·
7 Đánh giá · 8 Dự báo tồn kho · 9 Dự báo nhu cầu · 10 Theo dõi 1 SP · 11 So sánh đa kênh · 12 Khách hàng (RFM, cohort) ·
13 Lãi lỗ (thác nước) · 14 Sức khoẻ pipeline · 15–18 Học máy.

## 7. Học máy — 9 bài toán (`docs/ML_MO_HINH.md`, `docs/DU_BAO_NHU_CAU.md`)

| | Bài toán | Mô hình so sánh | Chỉ số chính |
|---|---|---|---|
| M1 | Dự đoán đơn huỷ / hoàn lúc đặt | Logistic Regression, Random Forest, Gradient Boosting (HistGB) | PR-AUC |
| M2 | Phân cụm khách hàng (R, F, M) | K-Means, DBSCAN, GMM | Silhouette |
| M3 | Khách mua lại trong 90 ngày | Logistic, RF, GBM | PR-AUC |
| M4 | Phân loại đánh giá xấu + lý do chê (văn bản) | TF-IDF + Naive Bayes / Logistic / Linear SVM | F1 lớp xấu |
| M5 | Luật mua kèm (gợi ý combo) | Apriori (cặp, bộ ba) | Confidence ngoài mẫu |
| M6 | Dự báo nhu cầu SKU × ngày, 30 ngày | TB / Trung vị 10 ngày, Holt-Winters, Ridge, RF, GBM Poisson | WAPE 30 ngày |
| M7 | Ngày bán bất thường | Robust z-score, Isolation Forest | Tỉ lệ bắt ngày đôi |
| M8 | Phân cụm đường bán sản phẩm | K-Means, Agglomerative | Silhouette |
| M9 | Hiệu quả chi phí quảng cáo | Hồi quy log-log, Random Forest | R² (CV thời gian) |

Pipeline học máy: `scripts/ml_models.py`, `scripts/ml_forecast.py` (chạy trong Airflow, ghi schema `ml`, Power BI đọc).

## 8. Nghiên cứu thực nghiệm (gói `ml/research`) — trọng tâm chương "Thực nghiệm"

### 8.1 Giao thức
1. Chia **train / validation / test theo thời gian**; test **khoá**, chấm một lần.
   - M1: train → validation 90 ngày → test **120 ngày cuối** đã có kết quả (bỏ 21 ngày cuối chưa biết kết quả).
     Cỡ mẫu: train 137.709 · val 19.900 · test 29.230 đơn.
   - M3: ảnh chụp khách tại (cuối − 180 ngày) chia 80/20 train/val (78.962 / 19.741 khách); test = ảnh chụp tại
     (cuối − 90 ngày), 112.258 khách → kiểm tra ngoài thời gian.
   - M4: 70% / 10% / 20% theo ngày đánh giá (17.531 / 2.192 / 4.376).
   - M6: rolling-origin — 4 ngày gốc validation, **12 ngày gốc test** cách nhau 7 ngày; 119 SKU.
2. **Optuna** (TPE sampler, seed 42, Median pruner) tinh chỉnh trên train (TimeSeriesSplit 3 fold) hoặc validation;
   **trial 0 = tham số mặc định** để đo mức cải thiện. Số thử nghiệm: Logistic 25, RF 15, GBM 40, NB/SVM 20, M6 GBM 20.
3. Test: **CI 95% bootstrap 1.000 lần** (phân tầng theo lớp; M6 theo SKU); **5 seed** cho RF / GBM.
4. So sánh: **paired bootstrap** (M1, M3), **McNemar** (M4), **Diebold–Mariano bản HLN** (M6), hiệu chỉnh **Holm**.
5. Baseline không học: tỉ lệ huỷ lịch sử của khách / sản phẩm (M1); mua gần đây, số đơn 365 ngày (M3);
   từ điển từ chê (M4); trung bình / trung vị 10 ngày (M6).
6. Validation: ablation nhóm đặc trưng, learning curve, hiệu chỉnh xác suất (isotonic / Platt, ECE), chọn ngưỡng F1.
7. Giải thích: SHAP (TreeExplainer / LinearExplainer), permutation importance; hiệu năng theo phân khúc.
8. Tái lập: seed cố định, phiên bản thư viện, mã băm dữ liệu (sheet `moi_truong`). Profile full chạy ≈ 34 phút trên laptop.

### 8.2 Kết quả trên tập test (chạy 07/12/2026, profile full)

| | Mô hình chọn (theo validation) | Chỉ số test | CI 95% | Ghi chú |
|---|---|---|---|---|
| M1 | Gradient Boosting | PR-AUC **0,2113** | 0,2052–0,2185 | tỉ lệ nền 0,1668 → gấp 1,27 lần; ROC-AUC 0,571 |
| M3 | Logistic Regression | PR-AUC **0,0686** | 0,0630–0,0748 | tỉ lệ nền 0,0301 → gấp 2,28 lần; ROC-AUC 0,626 |
| M4 | Linear SVM (TF-IDF ký tự 2–5) | F1 lớp xấu **0,9902** | 0,9854–0,9946 | tỉ lệ xấu 21%; dữ liệu đánh giá giả lập tách bạch |
| M6 | Random Forest | WAPE 30 ngày **0,2088** | 0,1794–0,2466 | TB 10 ngày ≈ 0,285 |
| M2 | K-Means K = 4 | Silhouette 0,4565 | 0,4536–0,4594 | ARI ổn định 0,849; ARI với phân khúc RFM theo luật 0,158 |
| M5 | Apriori (≥ 25 giỏ, lift > 1,2) | Confidence test 0,2466 | 0,2157–0,2791 | 187 luật |
| M7 | Isolation Forest 1% + robust z (\|z\| > 3,5), cửa sổ 28 | Bắt 30,6% ngày đôi | – | Jaccard IF với z = 0,208 |
| M8 | K-Means K = 4 | Silhouette 0,1465 | – | ARI bootstrap 0,612 |
| M9 | Random Forest | R² 0,79 (CV thời gian) | 0,76–0,82 | β = 2,52 (CI 2,07–3,02) — tương quan, không nhân quả |

**Kiểm định nổi bật:**
- M1: GBM hơn RF có ý nghĩa (ΔPR-AUC 0,006, p_Holm 0,004); **không khác biệt có ý nghĩa với Logistic** (p 0,38);
  hơn cả 2 baseline có ý nghĩa (Δ 0,044 và 0,030).
- M3: Logistic hơn RF, GBM và 2 baseline đều có ý nghĩa (p_Holm ≤ 0,004).
- M4: SVM vs NB / Logistic chưa khác biệt có ý nghĩa; hơn baseline từ điển rất xa (ΔF1 0,27, McNemar p < 0,001).
- M6: RF hơn TB 10 ngày (ΔWAPE −0,076; DM = −9,07, p < 0,001), trung vị 10 ngày, Holt-Winters mặc định có ý nghĩa;
  **RF, Ridge, GBM, Holt-Winters tinh chỉnh tương đương nhau** (không khác biệt có ý nghĩa).

**Tinh chỉnh mang lại gì:** M1 GBM PR-AUC CV 0,2090 → 0,2173; M3 RF 0,0624 → 0,0687, GBM 0,0642 → 0,0719;
M6 GBM WAPE val 0,2068 → 0,1875, RF 0,2182 → 0,1831. Trong pipeline (Airflow) sau khi dùng tham số tốt nhất:
GBM WAPE 30 ngày 0,196 → **0,192**, Holt-Winters 0,309 → **0,222**.

**Ablation M1 (validation):** nhóm đóng góp nhiều nhất là **Sản phẩm** (danh mục, tỉ lệ huỷ lịch sử), **Kênh / shop**,
**Thời gian đặt**, **Vận chuyển**; nhóm thanh toán gần như không đóng góp (dữ liệu giả lập phần lớn là COD).
**SHAP M3:** số đơn đã mua, % giảm giá trung bình, tenure, doanh thu, số lần huỷ / hoàn là các đặc trưng ảnh hưởng nhất.

### 8.3 Đầu ra để chèn vào báo cáo
`ml/research/outputs/`: `BAO_CAO_NGHIEN_CUU_ML.md`, `report_m1.md … report_m9.md`, **31 hình** trong `figures/`
(ví dụ `m1_01_optuna.png`, `m1_03_so_sanh_ci.png`, `m1_06_ablation.png`, `m1_08_giai_thich.png`, `m6_01_so_sanh_tam_du_bao.png`,
`m6_04_theo_ngay_goc.png`, `m2_01_chon_k_on_dinh.png`…), `ket_qua_ML.xlsx` (16 sheet: tong_hop, so_sanh_mo_hinh,
kiem_dinh, trials, do_nhay_tham_so, best_params, ablation, learning_curve, calibration, phan_khuc, giai_thich, nguong,
do_nhay_bai_toan_nhe, chia_du_lieu, kiem_tra_ro_ri, moi_truong). Notebook trình bày: `ml/colab/TLCN_ML_BaoCao.ipynb`.

### 8.4 Hai lần phát hiện rò rỉ nhãn — **nên kể trong báo cáo** (thể hiện quy trình kiểm soát chất lượng)
1. Thêm "phương thức thanh toán" lấy ở bản **mới nhất** của đơn → PR-AUC M1 nhảy từ 0,21 lên **0,986**. Điều tra: hệ thống
   bán hàng đưa `codAmount` về 0 khi đơn **bị hoàn** → 99% đơn "trả trước" là đơn hoàn. Sửa: Silver lấy thanh toán / phí ship
   ở **phiên bản đầu tiên** của đơn; chạy tăng dần thì giữ giá trị đã lưu.
2. "Hãng vận chuyển": đơn sàn chỉ được gán hãng khi **sẵn sàng giao**; đơn huỷ sớm giữ giá trị chờ "Tự Vận Chuyển"
   (Shopee: 21% huỷ / hoàn so với 6% của SPX) → thông tin sau thời điểm dự đoán → **loại khỏi đặc trưng**.
- Phòng ngừa: mỗi lần chạy đo **AUC của từng đặc trưng một mình**, > 0,85 bị gắn cờ (hiện tại cao nhất ≈ 0,52 → sạch).
- Các lỗi khác của ML: M4 F1 ≈ 0,99 "đẹp giả" do dòng mẫu Shopee → làm sạch; M3 xác suất bị thổi phồng do `class_weight`
  → hiệu chỉnh isotonic; M9 β > 1 → nội sinh, mô phỏng dùng β 0,2–0,8.

## 9. Khó khăn, hạn chế, hướng phát triển
- Khó khăn kỹ thuật và cách xử lý: bảng ở `docs/GHI_CHU_BAO_CAO.md` mục 9 (Power BI PBIR, Trino vượt 150 stage,
  SQLite catalog bị khoá khi MERGE, máy chậm khi bật đủ dịch vụ…).
- Hạn chế: dữ liệu giả lập; chưa gộp được 1 khách mua nhiều sàn; chỉ có quảng cáo Shopee; chạy theo lô, chưa realtime;
  Power BI đọc file xuất (Import); dự báo chưa phục hồi nhu cầu bị chặn khi hết hàng; ML chỉ dùng mô hình cổ điển;
  M9 chỉ đo tương quan.
- Hướng phát triển: CDC / streaming (Kafka), khớp khách đa sàn bằng SĐT băm, A/B test ngân sách quảng cáo,
  PhoBERT cho M4, dự báo phân phối (quantile) để tính tồn kho an toàn, giám sát trôi dữ liệu và học lại định kỳ,
  hạ tầng IaC (Terraform), triển khai cloud.

## 10. Hình cần chụp / chèn (sinh viên tự chụp)
1. Sơ đồ kiến trúc: `D:\TLCN\docs\kien truc\*.drawio` (v3 / v4) → xuất PNG.
2. MinIO: bucket landing / warehouse theo tầng.
3. Airflow: DAG `lakehouse_pipeline` dạng Graph + một lần chạy thành công.
4. dbt: lineage graph (`dbt docs generate` → `dbt docs serve`), kết quả `dbt build` (PASS = …).
5. Grafana: dashboard giám sát.
6. Power BI: Model view; trang 1, 5, 6, 8, 9, 11, 12 (cohort), 13 (thác nước), 14, 15–18.
7. Hình học máy: lấy từ `ml/research/outputs/figures/` (đã có sẵn, không cần chụp).

## 11. Tài liệu đính kèm theo file này (thứ tự ưu tiên đọc)
1. `BOI_CANH_VIET_BAO_CAO.md` (file này).
2. `bao-cao-TLCN-Quoc-Son.docx` — mẫu **hình thức**.
3. `lakehouse/docs/GHI_CHU_BAO_CAO.md` — ghi chú viết báo cáo (dashboard, chỉ số, quyết định, lỗi, hạn chế).
4. `lakehouse/docs/ML_MO_HINH.md`, `DU_BAO_NHU_CAU.md` — học máy.
5. `lakehouse/ml/research/outputs/BAO_CAO_NGHIEN_CUU_ML.md` + `report_m1…m9.md` + `ket_qua_ML.xlsx` + `figures/`.
6. `lakehouse/docs/PIPELINE_BRONZE_SILVER.md`, `DBT_GOLD.md`, `DBT_GOLD_BAO_CAO.md`, `DBT_INTERMEDIATE.md`,
   `DBT_KIEM_TRA_SILVER.md`, `DBT_SEEDS.md`, `AIRFLOW_PIPELINE.md`, `POWERBI.md`.
7. `dataset/README.md` — mô tả dữ liệu giả lập.
8. `lakehouse/docs/Bao_cao_tien_do_TLCN_Lakehouse.pdf` — báo cáo tiến độ đã nộp (giữ thống nhất cách gọi tên).
9. (Nếu có) yêu cầu định dạng của khoa / GVHD, số trang tối đa, mẫu bìa.

## 12. Dàn ý đề xuất (bám bố cục báo cáo mẫu, mở rộng thêm BI và học máy)
- **Chương 1 – Tổng quan:** lý do chọn đề tài · mục tiêu · phạm vi, đối tượng · nguồn dữ liệu (giả lập) · bố cục báo cáo.
- **Chương 2 – Cơ sở lý thuyết và công nghệ:** Data Warehouse / Data Lake / Lakehouse · kiến trúc Medallion ·
  định dạng bảng mở (Iceberg) · mô hình chiều (Kimball: fact, dim, galaxy) · kiểm thử chất lượng dữ liệu ·
  công nghệ (MinIO, Spark, Iceberg, Trino, dbt, Airflow, Prometheus/Grafana, Docker, Power BI) ·
  cơ sở học máy (phân loại mất cân bằng & PR-AUC, phân cụm, luật kết hợp, chuỗi thời gian, bất thường, đánh giá theo thời gian,
  bootstrap, kiểm định, SHAP).
- **Chương 3 – Thiết kế và triển khai hệ thống:** kiến trúc dữ liệu & vận hành · dữ liệu nguồn và bộ sinh giả lập ·
  Landing/Bronze · Silver (làm sạch, PII, MERGE gia tăng) · Gold (dim / fact / mart, quy ước số liệu) · kiểm thử dbt ·
  điều phối Airflow · giám sát · báo cáo Power BI (18 trang).
- **Chương 4 – Học máy và thực nghiệm:** 9 bài toán · đặc trưng · giao thức đánh giá · kết quả M1, M3, M4, M6 (sâu) ·
  M2, M5, M7, M8, M9 (nhẹ) · rò rỉ nhãn và bài học · tích hợp vào pipeline (best_params, Power BI 15–18).
- **Chương 5 – Kết luận:** kết quả đạt được · hạn chế · hướng phát triển.
- Tài liệu tham khảo · Phụ lục (cấu trúc thư mục mã nguồn, lệnh chạy, danh sách test dbt, tham số tốt nhất).
