# M4 — Phân loại đánh giá xấu từ nội dung


## Bài toán và dữ liệu

Nhãn = đánh giá xấu (từ số sao). Đầu vào CHỈ là phần chữ khách tự viết: đã bỏ các dòng mẫu Shopee ("Chất liệu: …", "Đúng với mô tả: …") vì chúng gần như nói thẳng số sao (rò rỉ nhãn) — xem ablation.

| tap | tu_ngay | den_ngay | so_dong | ti_le_xau |
|---|---|---|---|---|
| train | 2024-01-03 | 2026-02-03 | 15,339 | 0.2348 |
| validation | 2026-02-04 | 2026-05-12 | 2,192 | 0.2172 |
| test | 2026-05-13 | 2026-11-08 | 4,376 | 0.2121 |


## Kết quả chính

Mô hình chọn theo validation: **Linear SVM** (TF-IDF char_wb 2-5, min_df=1). Test: F1 lớp xấu = **0.9902** (CI 95% 0.9854 – 0.9946).


### 1. Tinh chỉnh (Optuna: biểu diễn văn bản + mô hình, train → validation)

| mo_hinh | f1_val_mac_dinh | f1_val_tot_nhat | tfidf | tham_so |
|---|---|---|---|---|
| Naive Bayes (Complement) | 0.9855 | 0.9855 | word 1-2 min_df=3 | {'alpha': 0.5} |
| Logistic Regression | 0.9855 | 0.9865 | word 1 min_df=6 | {'C': 0.053080466307759436, 'class_weight': 'none'} |
| Linear SVM | 0.9855 | 0.9906 | char_wb 2-5 min_df=1 | {'C': 0.44369124423312867, 'class_weight': 'none'} |


![Lịch sử tối ưu và mức ảnh hưởng của tham số](figures/m4_01_optuna.png)

*Hình: Lịch sử tối ưu và mức ảnh hưởng của tham số*


### 2. So sánh trên test

| model | ten_mo_hinh | f1_bad | f1_ci_low | f1_ci_high | precision_bad | recall_bad | f1_macro | pr_auc | f1_val |
|---|---|---|---|---|---|---|---|---|---|
| logreg | Logistic Regression | 0.9957 | 0.9925 | 0.9984 | 0.9915 | 1.0000 | 0.9973 | 0.9996 | 0.9865 |
| svm | Linear SVM | 0.9902 | 0.9854 | 0.9946 | 0.9956 | 0.9849 | 0.9938 | 0.9999 | 0.9906 |
| nb | Naive Bayes (Complement) | 0.9899 | 0.9846 | 0.9941 | 0.9799 | 1.0000 | 0.9936 | 0.9967 | 0.9855 |
| lexicon | Baseline: từ điển từ chê | 0.7210 | 0.6963 | 0.7473 | 0.9906 | 0.5668 | 0.8326 | 0.6533 | – |


![F1 trên test kèm CI 95% và ma trận nhầm lẫn](figures/m4_02_so_sanh.png)

*Hình: F1 trên test kèm CI 95% và ma trận nhầm lẫn*


### 3. Kiểm định thống kê

| so_sanh | metric | delta | ci_low | ci_high | p_value | mcnemar_chi2 | mcnemar_p | chi_A_dung | chi_B_dung | kiem_dinh | p_holm | ket_luan |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| svm − nb | f1_bad | 0.0004 | -0.0050 | 0.0063 | 0.9360 | 0.0000 | 1.0000 | 15 | 14 | paired bootstrap + McNemar | 0.9360 | chưa đủ bằng chứng khác biệt |
| svm − logreg | f1_bad | -0.0055 | -0.0104 | -0.0006 | 0.0360 | 3.6818 | 0.0550 | 6 | 16 | paired bootstrap + McNemar | 0.0720 | chưa đủ bằng chứng khác biệt |
| svm − lexicon | f1_bad | 0.2692 | 0.2427 | 0.2936 | 0.0010 | 361.0168 | 0.0000 | 403 | 14 | paired bootstrap + McNemar | 0.0030 | khác biệt có ý nghĩa (α=0,05) |


### 4. Ablation biểu diễn văn bản & learning curve

Dòng "GIỮ dòng mẫu Shopee" cho thấy nếu không làm sạch, F1 bị thổi phồng do mẫu chọn sẵn chứa thông tin số sao — đây là lý do bước làm sạch là bắt buộc.

| bien_the | f1_val | delta_vs_tot_nhat |
|---|---|---|
| Cấu hình tốt nhất | 0.9906 | 0.0000 |
| Chỉ unigram (từ đơn) | 0.9906 | 0.0000 |
| Từ, n-gram 1–2 | 0.9937 | 0.0031 |
| Ký tự 2–5 (char_wb) | 0.9906 | 0.0000 |
| GIỮ dòng mẫu Shopee (rò rỉ nhãn) | 0.9927 | 0.0021 |

| ti_le_train | so_dong | f1_train | f1_val |
|---|---|---|---|
| 0.1000 | 1,533 | 0.9955 | 0.9937 |
| 0.2000 | 3,067 | 0.9972 | 0.9926 |
| 0.4000 | 6,135 | 0.9965 | 0.9947 |
| 0.6000 | 9,203 | 0.9961 | 0.9947 |
| 0.8000 | 12,271 | 0.9967 | 0.9927 |
| 1.0000 | 15,339 | 0.9943 | 0.9906 |


![Ablation, learning curve và từ khoá đặc trưng](figures/m4_03_ablation_lc_tu_khoa.png)

*Hình: Ablation, learning curve và từ khoá đặc trưng*


### 5. Phân khúc và bài toán phụ: lý do chê

| phan_khuc | gia_tri | so_dong | ti_le_nen | f1_bad | recall_bad |
|---|---|---|---|---|---|
| do_dai | 1–5 từ | 566 | 0.0336 | 1.0000 | 1.0000 |
| do_dai | 6–15 từ | 3,779 | 0.2347 | 0.9966 | 0.9932 |
| shop_code | shopee_hcm | 3,308 | 0.2071 | 0.9919 | 0.9883 |
| shop_code | shopee_hn | 1,068 | 0.2275 | 0.9854 | 0.9753 |

| ly_do | ti_le_test | f1 | f1_baseline_doan_tat_ca | prior_train |
|---|---|---|---|---|
| Hàng lỗi | 0.5152 | 0.5054 | 0.6800 | 0.4459 |
| Chất lượng kém | 0.3918 | 0.4303 | 0.5630 | 0.4564 |
| Không như mô tả | 0.4286 | 0.4662 | 0.6000 | 0.4389 |
| Giao chậm | 0.1494 | 0.2053 | 0.2599 | 0.1688 |
| micro-F1 (cả 4) | – | 0.4141 | 0.5414 | – |
