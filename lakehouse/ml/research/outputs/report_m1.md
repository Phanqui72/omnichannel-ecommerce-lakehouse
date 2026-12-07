# M1 — Dự đoán đơn huỷ / hoàn ngay lúc đặt


## Bài toán và dữ liệu

Nhãn = 1 nếu đơn kết thúc ở trạng thái **huỷ** hoặc **hoàn**, 0 nếu **thành công**; đơn đang xử lý / đang giao chưa có nhãn (dùng để chấm điểm, không dùng để học). Mọi đặc trưng chỉ dùng thông tin có tại lúc đặt đơn; đặc trưng lịch sử (khách, sản phẩm) chỉ đếm các đơn TRƯỚC đó — tỉ lệ huỷ lịch sử của sản phẩm còn lùi 21 ngày để chỉ dùng đơn đã biết kết quả (tránh rò rỉ nhãn).

Đặc trưng: 6 cột phân loại, 28 cột số. Chia dữ liệu theo thời gian:

| tap | tu_ngay | den_ngay | so_dong | ti_le_duong |
|---|---|---|---|---|
| train | 2024-01-01 | 2026-03-23 | 137,709 | 0.1592 |
| validation | 2026-03-24 | 2026-06-21 | 19,900 | 0.1663 |
| test | 2026-06-22 | 2026-10-19 | 29,230 | 0.1668 |
| bỏ (chưa đủ 21 ngày để biết kết quả) | 2026-10-20 | 2026-11-09 | 5,481 | – |


### Kiểm tra rò rỉ nhãn

AUC khi dùng từng đặc trưng một mình (trên train). Hai lần rò rỉ đã phát hiện và loại bỏ trong quá trình làm: (1) thông tin thanh toán lấy ở bản MỚI NHẤT của đơn — hệ thống đưa COD về 0 khi đơn hoàn → PR-AUC giả 0,986; nay lấy ở phiên bản ĐẦU (lúc đặt). (2) hãng vận chuyển — với đơn sàn chỉ được gán khi đơn sẵn sàng giao, đơn huỷ sớm giữ giá trị chờ "Tự Vận Chuyển" → không dùng làm đặc trưng.

| dac_trung | loai | auc_mot_minh | canh_bao |
|---|---|---|---|
| shop_code | phân loại | 0.5245 |  |
| main_category | phân loại | 0.5222 |  |
| channel_code | phân loại | 0.5220 |  |
| product_prior_fail_rate | số | 0.5206 |  |
| n_products | số | 0.5204 |  |
| line_count | số | 0.5193 |  |
| item_qty | số | 0.5172 |  |
| discount_pct | số | 0.5145 |  |
| revenue | số | 0.5135 |  |
| ship_province | phân loại | 0.5101 |  |
| gift_line_count | số | 0.5092 |  |
| has_gift | số | 0.5092 |  |


## Kết quả chính

Mô hình được chọn (theo PR-AUC trên **validation**): **Gradient Boosting (HistGB)**. Trên tập **test** (mở một lần): PR-AUC = **0.2113** (CI 95%: 0.2052 – 0.2185), gấp **1.27 lần** tỉ lệ nền 0.1668; ROC-AUC = 0.5705.


### 1. Tinh chỉnh tham số (Optuna, CV trên train)

TPE sampler (seed 42), Median pruner; trial đầu tiên = tham số mặc định của pipeline để đo mức cải thiện. CV: TimeSeriesSplit 3 fold trên 137,709 dòng train.

| mo_hinh | so_thu_nghiem | pr_auc_cv_mac_dinh | pr_auc_cv_tot_nhat | pr_auc_val |
|---|---|---|---|---|
| Logistic Regression | 25 | 0.2124 | 0.2132 | 0.2089 |
| Random Forest | 15 | 0.2119 | 0.2136 | 0.2030 |
| Gradient Boosting (HistGB) | 40 | 0.2090 | 0.2173 | 0.2121 |

Tham số tốt nhất:

| mo_hinh | tham_so |
|---|---|
| Logistic Regression | C=0.02669, class_weight=none |
| Random Forest | n_estimators=150, max_depth=4, min_samples_leaf=14, max_features=0.5, class_weight=balanced_subsample |
| Gradient Boosting (HistGB) | learning_rate=0.01925, max_iter=350, max_leaf_nodes=8, min_samples_leaf=27, l2_regularization=0.01478, max_features=0.4117 |


![Lịch sử tối ưu và mức ảnh hưởng của tham số](figures/m1_01_optuna.png)

*Hình: Lịch sử tối ưu và mức ảnh hưởng của tham số*


### 2. So sánh mô hình trên test (CI 95% bootstrap)

| ten_mo_hinh | brier | lift_top10 | pr_auc | roc_auc | pr_auc_CI95 |
|---|---|---|---|---|---|
| Gradient Boosting (HistGB) | 0.1435 | 1.5094 | 0.2113 | 0.5705 | 0.2052 – 0.2185 |
| Logistic Regression | 0.1446 | 1.4807 | 0.2096 | 0.5642 | 0.2031 – 0.2172 |
| Random Forest | 0.2627 | 1.4151 | 0.2054 | 0.5644 | 0.1990 – 0.2122 |
| Baseline: tỉ lệ huỷ lịch sử của sản phẩm | 0.1388 | 1.1874 | 0.1809 | 0.5291 | 0.1760 – 0.1860 |
| Baseline: tỉ lệ huỷ lịch sử của khách | 0.1846 | 1.0439 | 0.1673 | 0.5015 | 0.1662 – 0.1687 |
| Ngẫu nhiên (tỉ lệ nền) | – | – | 0.1668 | – | 0.1668 – 0.1668 |

Độ ổn định theo seed (học lại với nhiều seed, PR-AUC test):

| model | pr_auc_mean | pr_auc_sd | n_seeds |
|---|---|---|---|
| Random Forest | 0.2063 | 0.0004 | 5 |
| Gradient Boosting (HistGB) | 0.2111 | 0.0009 | 5 |
| Logistic Regression | 0.2096 | 0.0000 | 1 |


![PR-AUC trên test kèm khoảng tin cậy 95%](figures/m1_03_so_sanh_ci.png)

*Hình: PR-AUC trên test kèm khoảng tin cậy 95%*


![Đường ROC và Precision–Recall trên test](figures/m1_02_roc_pr.png)

*Hình: Đường ROC và Precision–Recall trên test*


### 3. Kiểm định thống kê

Paired bootstrap trên cùng tập test (lấy mẫu lại phân tầng theo lớp), p-value hiệu chỉnh Holm cho nhiều so sánh.

| so_sanh | metric | delta | ci_low | ci_high | p_value | kiem_dinh | p_holm | ket_luan |
|---|---|---|---|---|---|---|---|---|
| gbm − logreg | pr_auc | 0.0018 | -0.0021 | 0.0055 | 0.3820 | paired bootstrap (phân tầng theo lớp) | 0.3820 | chưa đủ bằng chứng khác biệt |
| gbm − rf | pr_auc | 0.0060 | 0.0032 | 0.0087 | 0.0010 | paired bootstrap (phân tầng theo lớp) | 0.0040 | khác biệt có ý nghĩa (α=0,05) |
| gbm − Baseline: tỉ lệ huỷ lịch sử của khách | pr_auc | 0.0440 | 0.0379 | 0.0511 | 0.0010 | paired bootstrap (phân tầng theo lớp) | 0.0040 | khác biệt có ý nghĩa (α=0,05) |
| gbm − Baseline: tỉ lệ huỷ lịch sử của sản phẩm | pr_auc | 0.0304 | 0.0231 | 0.0379 | 0.0010 | paired bootstrap (phân tầng theo lớp) | 0.0040 | khác biệt có ý nghĩa (α=0,05) |


### 4. Hiệu chỉnh xác suất và chọn ngưỡng

Bộ hiệu chỉnh học trên validation, đánh giá trên test. ECE = sai số hiệu chỉnh kỳ vọng (càng nhỏ càng tốt).

| model | cach | brier | ece | pr_auc | tb_du_doan | ti_le_thuc |
|---|---|---|---|---|---|---|
| gbm | chua_hieu_chinh | 0.1435 | 0.0169 | 0.2113 | 0.1804 | 0.1668 |
| gbm | isotonic | 0.1380 | 0.0066 | 0.2056 | 0.1716 | 0.1668 |
| gbm | platt | 0.1388 | 0.0140 | 0.2113 | 0.1714 | 0.1668 |


![Biểu đồ độ tin cậy trước / sau hiệu chỉnh](figures/m1_04_calibration.png)

*Hình: Biểu đồ độ tin cậy trước / sau hiệu chỉnh*

Ngưỡng chọn trên validation (F1 lớn nhất): **0.1532**.


![Precision / Recall / F1 theo ngưỡng và ma trận nhầm lẫn](figures/m1_05_nguong.png)

*Hình: Precision / Recall / F1 theo ngưỡng và ma trận nhầm lẫn*


### 5. Ablation nhóm đặc trưng (validation)

| nhom_bo_di | so_cot | pr_auc_val | delta_vs_day_du |
|---|---|---|---|
| Sản phẩm (danh mục, tỉ lệ huỷ lịch sử) | 7 | 0.2068 | -0.0053 |
| Kênh / shop | 3 | 0.2091 | -0.0030 |
| Thời gian đặt (giờ, thứ, ngày đôi) | 4 | 0.2093 | -0.0028 |
| Vận chuyển (phí ship, cho xem hàng) | 3 | 0.2099 | -0.0022 |
| Vùng giao (tỉnh, miền, nội tỉnh kho) | 5 | 0.2114 | -0.0007 |
| Lịch sử khách | 5 | 0.2120 | -0.0001 |
| Thanh toán (COD / trả trước, giảm giá) | 3 | 0.2129 | 0.0009 |


![Mức giảm PR-AUC khi bỏ từng nhóm đặc trưng](figures/m1_06_ablation.png)

*Hình: Mức giảm PR-AUC khi bỏ từng nhóm đặc trưng*


### 6. Learning curve

| ti_le_train | so_dong | pr_auc_train | pr_auc_val |
|---|---|---|---|
| 0.1000 | 13,770 | 0.3076 | 0.2011 |
| 0.2000 | 27,541 | 0.2641 | 0.2050 |
| 0.4000 | 55,083 | 0.2618 | 0.2095 |
| 0.6000 | 82,625 | 0.2475 | 0.2116 |
| 0.8000 | 110,167 | 0.2476 | 0.2143 |
| 1.0000 | 137,709 | 0.2261 | 0.2111 |


![Learning curve](figures/m1_07_learning_curve.png)

*Hình: Learning curve*


### 7. Giải thích mô hình

| dac_trung | shap_tb_tuyet_doi |
|---|---|
| gift_line_count | 0.0427 |
| shop_code | 0.0412 |
| product_prior_fail_rate | 0.0392 |
| has_gift | 0.0385 |
| line_count | 0.0352 |
| n_products | 0.0348 |
| channel_code | 0.0284 |
| revenue | 0.0228 |
| discount_pct | 0.0223 |
| allow_check_goods | 0.0154 |
| product_prior_orders | 0.0145 |
| unit_value | 0.0135 |
| dow | 0.0038 |
| item_qty | 0.0037 |
| cod_share | 0.0025 |
| days_since_prev | 0.0021 |
| dom | 0.0019 |
| is_double_day | 0.0017 |
| payment_method | 0.0015 |
| prev_fail_rate | 0.0015 |


![Đặc trưng ảnh hưởng nhiều nhất](figures/m1_08_giai_thich.png)

*Hình: Đặc trưng ảnh hưởng nhiều nhất*


### 8. Hiệu năng theo phân khúc (test)

| phan_khuc | gia_tri | so_dong | ti_le_nen | pr_auc | roc_auc | lift_top10 |
|---|---|---|---|---|---|---|
| channel_code | admin | 210 | 0.0238 | 0.2022 | 0.9093 | 6.0000 |
| channel_code | shopee | 21,351 | 0.1547 | 0.1880 | 0.5478 | 1.4503 |
| channel_code | tiktok | 7,669 | 0.2045 | 0.2404 | 0.5454 | 1.3327 |
| payment_method | cod | 29,075 | 0.1677 | 0.2114 | 0.5679 | 1.5074 |
| ship_region | bac | 11,568 | 0.1668 | 0.2108 | 0.5668 | 1.5231 |
| ship_region | nam | 12,665 | 0.1666 | 0.2105 | 0.5718 | 1.4556 |
| ship_region | trung | 4,997 | 0.1673 | 0.2166 | 0.5746 | 1.6019 |
| is_new_customer | 0 | 6,516 | 0.1668 | 0.2134 | 0.5707 | 1.5078 |
| is_new_customer | 1 | 22,714 | 0.1668 | 0.2111 | 0.5707 | 1.5020 |


![PR-AUC chia tỉ lệ nền theo phân khúc](figures/m1_09_phan_khuc.png)

*Hình: PR-AUC chia tỉ lệ nền theo phân khúc*


### Ghi chú phương pháp

- PR-AUC là chỉ số chính vì lớp dương (huỷ / hoàn) là thiểu số; ROC-AUC dễ cho ấn tượng tốt giả.
- Tập test là 120 ngày cuối đã có kết quả, không tham gia vào bất kỳ bước chọn lựa nào.
- Mô hình dùng trong pipeline (scripts/ml_models.py) đọc tham số tốt nhất từ scripts/ml_best_params.json.
