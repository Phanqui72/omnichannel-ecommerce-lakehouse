# Báo cáo nghiên cứu học máy — TLCN Data Lakehouse thương mại điện tử đa kênh

_Sinh tự động bởi `ml/research/run_research.py` · profile **full** (Optuna: {'logreg': 25, 'rf': 15, 'gbm': 40, 'nb': 20, 'svm': 20}, CV 3 fold, bootstrap 1000 lần, seed [0, 1, 2, 3, 4])._

## Giao thức đánh giá (áp dụng cho mọi bài toán)

1. Chia **train / validation / test theo thời gian**; ngày cắt ghi trong từng báo cáo và sheet `chia_du_lieu`.
2. Tinh chỉnh tham số bằng **Optuna** chỉ trên train (kiểm định chéo chuỗi thời gian) hoặc validation.
3. **Tập test bị khoá**, chỉ chấm một lần cho cấu hình cuối cùng của mỗi mô hình.
4. Chỉ số test kèm **khoảng tin cậy 95% (bootstrap)**; so sánh mô hình bằng **kiểm định cặp** (paired bootstrap / McNemar / Diebold–Mariano) với hiệu chỉnh Holm.
5. Luôn có **mô hình nền (baseline)** đơn giản để biết mô hình học được bao nhiêu.
6. Phân tích thêm trên validation: **ablation** nhóm đặc trưng, **learning curve**; giải thích bằng **SHAP**; hiệu năng theo **phân khúc**.
7. Tái lập: seed cố định, phiên bản thư viện và mã băm dữ liệu ở sheet `moi_truong`.

## Trạng thái chạy

| bai_toan | ten | muc_do | trang_thai | giay | loi | bao_cao |
|---|---|---|---|---|---|---|
| M1 | Dự đoán đơn huỷ / hoàn | sâu | xong | 467 |  | [report_m1.md](report_m1.md) |
| M3 | Dự đoán khách mua lại 90 ngày | sâu | xong | 636 |  | [report_m3.md](report_m3.md) |
| M4 | Phân loại nội dung đánh giá | sâu | xong | 120 |  | [report_m4.md](report_m4.md) |
| M6 | Dự báo nhu cầu SKU × ngày | sâu | xong | 628 |  | [report_m6.md](report_m6.md) |
| M2 | Phân cụm khách hàng | nhẹ | xong | 173 |  | [report_m2.md](report_m2.md) |
| M5 | Luật mua kèm | nhẹ | xong | 4 |  | [report_m5.md](report_m5.md) |
| M7 | Phát hiện bất thường | nhẹ | xong | 3 |  | [report_m7.md](report_m7.md) |
| M8 | Phân cụm đường bán | nhẹ | xong | 1 |  | [report_m8.md](report_m8.md) |
| M9 | Hiệu quả quảng cáo | nhẹ | xong | 11 |  | [report_m9.md](report_m9.md) |


## Tổng hợp kết quả test

| task | mo_hinh_chon | chi_so_chinh | test | ci_low | ci_high | ti_le_nen | bo_so_lan_ngau_nhien | roc_auc | val_best | gbm_mac_dinh_val | n_train | n_val | n_test | ghi_chu |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| m1 | Gradient Boosting (HistGB) | pr_auc | 0.2113 | 0.2052 | 0.2185 | 0.1668 | 1.2669 | 0.5705 | 0.2121 | 0.2093 | 137,709 | 19,900 | 29,230 | – |
| m3 | Logistic Regression | pr_auc | 0.0686 | 0.0630 | 0.0748 | 0.0301 | 2.2830 | 0.6264 | 0.0606 | 0.0570 | 78,962 | 19,741 | 112,258 | – |
| m4 | Linear SVM | f1_bad | 0.9902 | 0.9854 | 0.9946 | 0.2121 | – | – | 0.9906 | – | 17,531 | 2,192 | 4,376 | – |
| m6 | Random Forest (tinh chỉnh) | wape30 (thấp = tốt) | 0.2088 | 0.1794 | 0.2466 | – | – | – | 0.1831 | – | 313,574 | 4.0000 | 12.0000 | – |
| m2 | K-Means K=4 | silhouette | 0.4565 | 0.4536 | 0.4594 | – | – | – | – | – | 127,710 | – | – | ARI ổn định 0.849; ARI với phân khúc RFM luật 0.158 |
| m5 | Apriori (min 25 giỏ, lift>1,2) | confidence trên test | 0.2466 | 0.2157 | 0.2791 | – | – | – | – | – | 17,308 | – | 4,298 | 187 luật |
| m7 | Isolation Forest (1%) + robust z (\|z\|>3,5), cửa sổ 28 | tỉ lệ bắt ngày đôi | 0.3056 | – | – | – | – | – | – | – | – | – | – | Jaccard với z = 0.208 |
| m8 | K-Means K=4 | silhouette | 0.1465 | – | – | – | – | – | – | – | 103 | – | – | ARI bootstrap 0.612 |
| m9 | Random Forest | R² (CV thời gian) | 0.7917 | 0.7601 | 0.8233 | – | – | – | – | – | 15,853 | – | – | β = 2.52 (CI 2.07–3.02), quan sát, không nhân quả |


## Kiểm định thống kê

| task | so_sanh | metric | delta | ci_low | ci_high | p_value | kiem_dinh | p_holm | ket_luan | mcnemar_chi2 | mcnemar_p | chi_A_dung | chi_B_dung | dm_stat | dm_p |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| m1 | gbm − logreg | pr_auc | 0.0018 | -0.0021 | 0.0055 | 0.3820 | paired bootstrap (phân tầng theo lớp) | 0.3820 | chưa đủ bằng chứng khác biệt | – | – | – | – | – | – |
| m1 | gbm − rf | pr_auc | 0.0060 | 0.0032 | 0.0087 | 0.0010 | paired bootstrap (phân tầng theo lớp) | 0.0040 | khác biệt có ý nghĩa (α=0,05) | – | – | – | – | – | – |
| m1 | gbm − Baseline: tỉ lệ huỷ lịch sử của khách | pr_auc | 0.0440 | 0.0379 | 0.0511 | 0.0010 | paired bootstrap (phân tầng theo lớp) | 0.0040 | khác biệt có ý nghĩa (α=0,05) | – | – | – | – | – | – |
| m1 | gbm − Baseline: tỉ lệ huỷ lịch sử của sản phẩm | pr_auc | 0.0304 | 0.0231 | 0.0379 | 0.0010 | paired bootstrap (phân tầng theo lớp) | 0.0040 | khác biệt có ý nghĩa (α=0,05) | – | – | – | – | – | – |
| m3 | logreg − rf | pr_auc | 0.0081 | 0.0058 | 0.0105 | 0.0010 | paired bootstrap (phân tầng theo lớp) | 0.0040 | khác biệt có ý nghĩa (α=0,05) | – | – | – | – | – | – |
| m3 | logreg − gbm | pr_auc | 0.0036 | 0.0012 | 0.0056 | 0.0040 | paired bootstrap (phân tầng theo lớp) | 0.0040 | khác biệt có ý nghĩa (α=0,05) | – | – | – | – | – | – |
| m3 | logreg − Baseline: mua gần đây (−recency) | pr_auc | 0.0364 | 0.0309 | 0.0426 | 0.0010 | paired bootstrap (phân tầng theo lớp) | 0.0040 | khác biệt có ý nghĩa (α=0,05) | – | – | – | – | – | – |
| m3 | logreg − Baseline: số đơn 365 ngày | pr_auc | 0.0311 | 0.0265 | 0.0366 | 0.0010 | paired bootstrap (phân tầng theo lớp) | 0.0040 | khác biệt có ý nghĩa (α=0,05) | – | – | – | – | – | – |
| m4 | svm − nb | f1_bad | 0.0004 | -0.0050 | 0.0063 | 0.9360 | paired bootstrap + McNemar | 0.9360 | chưa đủ bằng chứng khác biệt | 0.0000 | 1.0000 | 15.0000 | 14.0000 | – | – |
| m4 | svm − logreg | f1_bad | -0.0055 | -0.0104 | -0.0006 | 0.0360 | paired bootstrap + McNemar | 0.0720 | chưa đủ bằng chứng khác biệt | 3.6818 | 0.0550 | 6.0000 | 16.0000 | – | – |
| m4 | svm − lexicon | f1_bad | 0.2692 | 0.2427 | 0.2936 | 0.0010 | paired bootstrap + McNemar | 0.0030 | khác biệt có ý nghĩa (α=0,05) | 361.0168 | 0.0000 | 403 | 14.0000 | – | – |
| m6 | rf − tb10 | wape30 | -0.0763 | -0.1123 | -0.0459 | 0.0010 | bootstrap theo SKU + Diebold–Mariano (HLN, h=5) | 0.0070 | tốt hơn có ý nghĩa | – | – | – | – | -9.0724 | 0.0000 |
| m6 | rf − tv10 | wape30 | -0.1246 | -0.1642 | -0.0953 | 0.0010 | bootstrap theo SKU + Diebold–Mariano (HLN, h=5) | 0.0070 | tốt hơn có ý nghĩa | – | – | – | – | -5.3129 | 0.0002 |
| m6 | rf − hw_default | wape30 | -0.1003 | -0.1384 | -0.0640 | 0.0010 | bootstrap theo SKU + Diebold–Mariano (HLN, h=5) | 0.0070 | tốt hơn có ý nghĩa | – | – | – | – | – | – |
| m6 | rf − hw | wape30 | -0.0130 | -0.0361 | 0.0091 | 0.2200 | bootstrap theo SKU + Diebold–Mariano (HLN, h=5) | 0.4400 | chưa đủ bằng chứng khác biệt | – | – | – | – | -1.4129 | 0.1854 |
| m6 | rf − ridge | wape30 | 0.0042 | -0.0168 | 0.0259 | 0.7780 | bootstrap theo SKU + Diebold–Mariano (HLN, h=5) | 0.7780 | chưa đủ bằng chứng khác biệt | – | – | – | – | 0.8076 | 0.4364 |
| m6 | rf − gbm_default | wape30 | 0.0130 | -0.0022 | 0.0300 | 0.1060 | bootstrap theo SKU + Diebold–Mariano (HLN, h=5) | 0.3180 | chưa đủ bằng chứng khác biệt | – | – | – | – | 1.4923 | 0.1637 |
| m6 | rf − gbm | wape30 | 0.0140 | 0.0000 | 0.0290 | 0.0500 | bootstrap theo SKU + Diebold–Mariano (HLN, h=5) | 0.2000 | chưa đủ bằng chứng khác biệt | – | – | – | – | 0.7570 | 0.4649 |


Chi tiết từng bài toán: các file `report_mX.md`; mọi bảng số: `ket_qua_ML.xlsx`.
