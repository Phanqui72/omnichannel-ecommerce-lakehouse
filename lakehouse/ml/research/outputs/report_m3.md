# M3 — Dự đoán khách mua lại trong 90 ngày


## Bài toán và dữ liệu

Tại mỗi mốc, mỗi khách đã từng mua là 1 dòng: đặc trưng tính từ lịch sử TỚI mốc, nhãn = 1 nếu khách có đơn trong 90 ngày SAU mốc. Test là mốc muộn hơn 90 ngày → đánh giá khả năng tổng quát ra giai đoạn tương lai.

| tap | moc | so_khach | ti_le_duong |
|---|---|---|---|
| train (80% khách) | 2026-05-13 | 78,962 | 0.0319 |
| validation (20% khách) | 2026-05-13 | 19,741 | 0.0319 |
| test (mốc sau 90 ngày) | 2026-08-11 | 112,258 | 0.0301 |


## Kết quả chính

Mô hình được chọn (theo PR-AUC trên **validation**): **Logistic Regression**. Trên tập **test** (mở một lần): PR-AUC = **0.0686** (CI 95%: 0.0630 – 0.0748), gấp **2.28 lần** tỉ lệ nền 0.0301; ROC-AUC = 0.6264.


### 1. Tinh chỉnh tham số (Optuna, CV trên train)

TPE sampler (seed 42), Median pruner; trial đầu tiên = tham số mặc định của pipeline để đo mức cải thiện. CV: StratifiedKFold 3 fold trên 78,962 dòng train.

| mo_hinh | so_thu_nghiem | pr_auc_cv_mac_dinh | pr_auc_cv_tot_nhat | pr_auc_val |
|---|---|---|---|---|
| Logistic Regression | 25 | 0.0706 | 0.0721 | 0.0606 |
| Random Forest | 15 | 0.0624 | 0.0687 | 0.0581 |
| Gradient Boosting (HistGB) | 40 | 0.0642 | 0.0719 | 0.0591 |

Tham số tốt nhất:

| mo_hinh | tham_so |
|---|---|
| Logistic Regression | C=0.001127, class_weight=none |
| Random Forest | n_estimators=350, max_depth=10, min_samples_leaf=9, max_features=0.3, class_weight=none |
| Gradient Boosting (HistGB) | learning_rate=0.03925, max_iter=200, max_leaf_nodes=14, min_samples_leaf=137, l2_regularization=8.219, max_features=0.9531 |


![Lịch sử tối ưu và mức ảnh hưởng của tham số](figures/m3_01_optuna.png)

*Hình: Lịch sử tối ưu và mức ảnh hưởng của tham số*


### 2. So sánh mô hình trên test (CI 95% bootstrap)

| ten_mo_hinh | brier | lift_top10 | pr_auc | roc_auc | pr_auc_CI95 |
|---|---|---|---|---|---|
| Logistic Regression | 0.0288 | 2.5392 | 0.0686 | 0.6264 | 0.0630 – 0.0748 |
| Gradient Boosting (HistGB) | 0.0288 | 2.4563 | 0.0651 | 0.6236 | 0.0601 – 0.0712 |
| Random Forest | 0.0289 | 2.2577 | 0.0606 | 0.6149 | 0.0558 – 0.0661 |
| Baseline: số đơn 365 ngày | – | 1.5378 | 0.0375 | 0.5254 | 0.0352 – 0.0400 |
| Baseline: mua gần đây (−recency) | – | 1.1792 | 0.0322 | 0.5186 | 0.0311 – 0.0334 |
| Ngẫu nhiên (tỉ lệ nền) | – | – | 0.0301 | – | 0.0301 – 0.0301 |

Độ ổn định theo seed (học lại với nhiều seed, PR-AUC test):

| model | pr_auc_mean | pr_auc_sd | n_seeds |
|---|---|---|---|
| Random Forest | 0.0604 | 0.0002 | 5 |
| Gradient Boosting (HistGB) | 0.0644 | 0.0008 | 5 |
| Logistic Regression | 0.0686 | 0.0000 | 1 |


![PR-AUC trên test kèm khoảng tin cậy 95%](figures/m3_03_so_sanh_ci.png)

*Hình: PR-AUC trên test kèm khoảng tin cậy 95%*


![Đường ROC và Precision–Recall trên test](figures/m3_02_roc_pr.png)

*Hình: Đường ROC và Precision–Recall trên test*


### 3. Kiểm định thống kê

Paired bootstrap trên cùng tập test (lấy mẫu lại phân tầng theo lớp), p-value hiệu chỉnh Holm cho nhiều so sánh.

| so_sanh | metric | delta | ci_low | ci_high | p_value | kiem_dinh | p_holm | ket_luan |
|---|---|---|---|---|---|---|---|---|
| logreg − rf | pr_auc | 0.0081 | 0.0058 | 0.0105 | 0.0010 | paired bootstrap (phân tầng theo lớp) | 0.0040 | khác biệt có ý nghĩa (α=0,05) |
| logreg − gbm | pr_auc | 0.0036 | 0.0012 | 0.0056 | 0.0040 | paired bootstrap (phân tầng theo lớp) | 0.0040 | khác biệt có ý nghĩa (α=0,05) |
| logreg − Baseline: mua gần đây (−recency) | pr_auc | 0.0364 | 0.0309 | 0.0426 | 0.0010 | paired bootstrap (phân tầng theo lớp) | 0.0040 | khác biệt có ý nghĩa (α=0,05) |
| logreg − Baseline: số đơn 365 ngày | pr_auc | 0.0311 | 0.0265 | 0.0366 | 0.0010 | paired bootstrap (phân tầng theo lớp) | 0.0040 | khác biệt có ý nghĩa (α=0,05) |


### 4. Hiệu chỉnh xác suất và chọn ngưỡng

Bộ hiệu chỉnh học trên validation, đánh giá trên test. ECE = sai số hiệu chỉnh kỳ vọng (càng nhỏ càng tốt).

| model | cach | brier | ece | pr_auc | tb_du_doan | ti_le_thuc |
|---|---|---|---|---|---|---|
| logreg | chua_hieu_chinh | 0.0288 | 0.0038 | 0.0686 | 0.0321 | 0.0301 |
| logreg | isotonic | 0.0288 | 0.0020 | 0.0593 | 0.0321 | 0.0301 |
| logreg | platt | 0.0290 | 0.0112 | 0.0686 | 0.0319 | 0.0301 |


![Biểu đồ độ tin cậy trước / sau hiệu chỉnh](figures/m3_04_calibration.png)

*Hình: Biểu đồ độ tin cậy trước / sau hiệu chỉnh*

Ngưỡng chọn trên validation (F1 lớn nhất): **0.0621**.


![Precision / Recall / F1 theo ngưỡng và ma trận nhầm lẫn](figures/m3_05_nguong.png)

*Hình: Precision / Recall / F1 theo ngưỡng và ma trận nhầm lẫn*


### 5. Ablation nhóm đặc trưng (validation)

| nhom_bo_di | so_cot | pr_auc_val | delta_vs_day_du |
|---|---|---|---|
| Huỷ / hoàn | 2 | 0.0568 | -0.0038 |
| Recency / tần suất | 7 | 0.0574 | -0.0032 |
| Thanh toán / vùng (mới) | 5 | 0.0605 | -0.0002 |
| Kênh | 2 | 0.0605 | -0.0001 |
| Giá trị | 3 | 0.0607 | 0.0001 |


![Mức giảm PR-AUC khi bỏ từng nhóm đặc trưng](figures/m3_06_ablation.png)

*Hình: Mức giảm PR-AUC khi bỏ từng nhóm đặc trưng*


### 6. Learning curve

| ti_le_train | so_dong | pr_auc_train | pr_auc_val |
|---|---|---|---|
| 0.1000 | 7,896 | 0.1042 | 0.0602 |
| 0.2000 | 15,792 | 0.0810 | 0.0602 |
| 0.4000 | 31,585 | 0.0820 | 0.0611 |
| 0.6000 | 47,377 | 0.0754 | 0.0605 |
| 0.8000 | 63,170 | 0.0729 | 0.0607 |
| 1.0000 | 78,962 | 0.0733 | 0.0606 |


![Learning curve](figures/m3_07_learning_curve.png)

*Hình: Learning curve*


### 7. Giải thích mô hình

| dac_trung | shap_tb_tuyet_doi |
|---|---|
| orders | 0.1442 |
| avg_discount_pct | 0.0548 |
| tenure | 0.0454 |
| revenue | 0.0436 |
| cancels | 0.0430 |
| returns | 0.0239 |
| orders_365d | 0.0190 |
| orders_90d | 0.0158 |
| last_value | 0.0158 |
| recency | 0.0155 |
| overdue_ratio | 0.0146 |
| first_channel_shopee | 0.0143 |
| metro_share | 0.0139 |
| first_channel_tiktok | 0.0112 |
| avg_value | 0.0092 |
| prepaid_share | 0.0070 |
| last_region_bac | 0.0062 |
| last_region_trung | 0.0055 |
| last_region_nam | 0.0016 |
| avg_gap | 0.0002 |


![Đặc trưng ảnh hưởng nhiều nhất](figures/m3_08_giai_thich.png)

*Hình: Đặc trưng ảnh hưởng nhiều nhất*


### 8. Hiệu năng theo phân khúc (test)

| phan_khuc | gia_tri | so_dong | ti_le_nen | pr_auc | roc_auc | lift_top10 |
|---|---|---|---|---|---|---|
| first_channel | admin | 788 | 0.0888 | 0.3208 | 0.7205 | 3.4199 |
| first_channel | shopee | 95,226 | 0.0287 | 0.0623 | 0.6192 | 2.5026 |
| first_channel | tiktok | 16,244 | 0.0352 | 0.0605 | 0.5734 | 2.1159 |
| last_region | bac | 44,338 | 0.0305 | 0.0669 | 0.6290 | 2.4906 |
| last_region | nam | 48,395 | 0.0297 | 0.0727 | 0.6278 | 2.6042 |
| last_region | trung | 19,525 | 0.0300 | 0.0656 | 0.6186 | 2.3385 |
| last_payment | cod | 111,693 | 0.0297 | 0.0638 | 0.6227 | 2.4594 |
| last_payment | tra_truoc | 565 | 0.1009 | 0.3200 | 0.7013 | 3.1861 |
| nhom_so_don | 1 đơn | 93,125 | 0.0237 | 0.0311 | 0.5510 | 1.5207 |
| nhom_so_don | 2 đơn | 13,474 | 0.0479 | 0.0665 | 0.5561 | 1.7962 |
| nhom_so_don | 3–4 đơn | 4,606 | 0.0784 | 0.1007 | 0.5552 | 1.3562 |
| nhom_so_don | 5+ đơn | 1,053 | 0.1567 | 0.2750 | 0.6424 | 2.0665 |


![PR-AUC chia tỉ lệ nền theo phân khúc](figures/m3_09_phan_khuc.png)

*Hình: PR-AUC chia tỉ lệ nền theo phân khúc*
