# M6 — Dự báo nhu cầu SKU × ngày


## Bài toán và thiết kế đánh giá

119 SKU đang bán; dự báo số lượng bán từng ngày cho 30 ngày tới. Rolling-origin backtest — mỗi ngày gốc chỉ dùng dữ liệu tới ngày đó.

| tap | tu | den | ghi_chu |
|---|---|---|---|
| train (ngày gốc học) | 2024-03-31 | 2026-06-03 | bước 7 ngày, mục tiêu ≤ gốc validation đầu |
| validation (4 ngày gốc) | 2026-06-04 | 2026-06-25 | chấm 30 ngày sau mỗi gốc |
| test (12 ngày gốc) | 2026-07-25 | 2026-10-10 | giống pipeline; học lại theo nhóm 4 gốc |


## Kết quả chính

Chọn theo validation: **Random Forest (tinh chỉnh)**. Test (12 ngày gốc): WAPE 30 ngày = **0.2088** (CI 95% 0.1794 – 0.2466). GBM với 5 seed trên validation: 0.2093 ± 0.0253.

| model | ten_mo_hinh | wape30 | ci_low | ci_high | wape_ngay | bias30 | wape30_val |
|---|---|---|---|---|---|---|---|
| gbm | GBM Poisson (tinh chỉnh) | 0.1948 | 0.1714 | 0.2269 | 0.5232 | -0.0827 | 0.1875 |
| gbm_default | GBM Poisson (mặc định pipeline) | 0.1958 | 0.1746 | 0.2271 | 0.5159 | -0.0705 | 0.2068 |
| ridge | Ridge (tinh chỉnh) | 0.2046 | 0.1807 | 0.2444 | 0.5502 | -0.0472 | 0.2007 |
| rf | Random Forest (tinh chỉnh) | 0.2088 | 0.1794 | 0.2466 | 0.5349 | -0.0763 | 0.1831 |
| hw | Holt-Winters (tinh chỉnh) | 0.2218 | 0.1962 | 0.2617 | 0.5700 | -0.0691 | 0.1932 |
| tb10 | Trung bình 10 ngày | 0.2851 | 0.2515 | 0.3408 | 0.5916 | -0.0471 | 0.2356 |
| hw_default | Holt-Winters (mặc định) | 0.3091 | 0.2747 | 0.3654 | 0.6159 | -0.0278 | 0.2430 |
| tv10 | Trung vị 10 ngày | 0.3334 | 0.3008 | 0.3880 | 0.5586 | -0.2277 | 0.2938 |


![WAPE test kèm CI 95% và sai số theo tầm dự báo](figures/m6_01_so_sanh_tam_du_bao.png)

*Hình: WAPE test kèm CI 95% và sai số theo tầm dự báo*


### Kiểm định thống kê

| so_sanh | metric | delta | ci_low | ci_high | p_value | dm_stat | dm_p | kiem_dinh | p_holm | ket_luan |
|---|---|---|---|---|---|---|---|---|---|---|
| rf − tb10 | wape30 | -0.0763 | -0.1123 | -0.0459 | 0.0010 | -9.0724 | 0.0000 | bootstrap theo SKU + Diebold–Mariano (HLN, h=5) | 0.0070 | tốt hơn có ý nghĩa |
| rf − tv10 | wape30 | -0.1246 | -0.1642 | -0.0953 | 0.0010 | -5.3129 | 0.0002 | bootstrap theo SKU + Diebold–Mariano (HLN, h=5) | 0.0070 | tốt hơn có ý nghĩa |
| rf − hw_default | wape30 | -0.1003 | -0.1384 | -0.0640 | 0.0010 | – | – | bootstrap theo SKU + Diebold–Mariano (HLN, h=5) | 0.0070 | tốt hơn có ý nghĩa |
| rf − hw | wape30 | -0.0130 | -0.0361 | 0.0091 | 0.2200 | -1.4129 | 0.1854 | bootstrap theo SKU + Diebold–Mariano (HLN, h=5) | 0.4400 | chưa đủ bằng chứng khác biệt |
| rf − ridge | wape30 | 0.0042 | -0.0168 | 0.0259 | 0.7780 | 0.8076 | 0.4364 | bootstrap theo SKU + Diebold–Mariano (HLN, h=5) | 0.7780 | chưa đủ bằng chứng khác biệt |
| rf − gbm_default | wape30 | 0.0130 | -0.0022 | 0.0300 | 0.1060 | 1.4923 | 0.1637 | bootstrap theo SKU + Diebold–Mariano (HLN, h=5) | 0.3180 | chưa đủ bằng chứng khác biệt |
| rf − gbm | wape30 | 0.0140 | 0.0000 | 0.0290 | 0.0500 | 0.7570 | 0.4649 | bootstrap theo SKU + Diebold–Mariano (HLN, h=5) | 0.2000 | chưa đủ bằng chứng khác biệt |


![WAPE theo từng ngày gốc test](figures/m6_04_theo_ngay_goc.png)

*Hình: WAPE theo từng ngày gốc test*


### Tinh chỉnh, ablation, learning curve

| mo_hinh | tham_so_tot_nhat |
|---|---|
| gbm | {'learning_rate': 0.0893176994534923, 'max_iter': 500, 'max_leaf_nodes': 42, 'min_samples_leaf': 40, 'l2_regularization': 0.008235514958809895, 'max_features': 0.785252765909164} |
| rf | {'n_estimators': 60, 'max_depth': 14, 'min_samples_leaf': 166, 'max_features': 0.6391963650868431} |
| ridge | {'alpha': 1000.0} |
| hw | {'alpha': 0.05, 'beta': 0.0, 'gamma': 0.05, 'phi': 0.9} |

| nhom_bo_di | so_cot | wape30_val | delta_vs_day_du |
|---|---|---|---|
| Sản phẩm (tuổi, danh mục) | 2 | 0.2415 | 0.0540 |
| Lịch (thứ, ngày, tháng, ngày đôi) | 5 | 0.2343 | 0.0468 |
| Mức bán trượt (7–90 ngày) | 9 | 0.2163 | 0.0288 |
| Cùng kỳ năm trước | 2 | 0.2084 | 0.0209 |
| Mùa vụ theo thứ (dow_ratio) | 1 | 0.1938 | 0.0063 |
| Giá | 2 | 0.1886 | 0.0010 |
| Tồn kho / hết hàng | 3 | 0.1825 | -0.0050 |


![Optuna, quét Ridge và ablation nhóm đặc trưng](figures/m6_02_tinh_chinh_ablation.png)

*Hình: Optuna, quét Ridge và ablation nhóm đặc trưng*


### Phân khúc SKU và đặc trưng quan trọng

| phan_khuc | gia_tri | model | so_sku | wape30 |
|---|---|---|---|---|
| gian_doan | Gián đoạn (>50% ngày 0) | hw | 50 | 0.3653 |
| gian_doan | Gián đoạn (>50% ngày 0) | rf | 50 | 0.3326 |
| gian_doan | Gián đoạn (>50% ngày 0) | tb10 | 50 | 0.5071 |
| gian_doan | Đều | hw | 67 | 0.2093 |
| gian_doan | Đều | rf | 67 | 0.1981 |
| gian_doan | Đều | tb10 | 67 | 0.2658 |
| toc_do | Chậm (Q1) | hw | 29 | 0.4584 |
| toc_do | Chậm (Q1) | rf | 29 | 0.4293 |
| toc_do | Chậm (Q1) | tb10 | 29 | 0.6120 |
| toc_do | Nhanh (Q4) | hw | 28 | 0.1988 |
| toc_do | Nhanh (Q4) | rf | 28 | 0.1891 |
| toc_do | Nhanh (Q4) | tb10 | 28 | 0.2496 |
| toc_do | TB cao (Q3) | hw | 28 | 0.2636 |
| toc_do | TB cao (Q3) | rf | 28 | 0.2537 |
| toc_do | TB cao (Q3) | tb10 | 28 | 0.3572 |
| toc_do | TB thấp (Q2) | hw | 28 | 0.2904 |
| toc_do | TB thấp (Q2) | rf | 28 | 0.2491 |
| toc_do | TB thấp (Q2) | tb10 | 28 | 0.4055 |


![WAPE theo tốc độ bán, learning curve, đặc trưng quan trọng](figures/m6_03_phan_khuc_lc_dac_trung.png)

*Hình: WAPE theo tốc độ bán, learning curve, đặc trưng quan trọng*
