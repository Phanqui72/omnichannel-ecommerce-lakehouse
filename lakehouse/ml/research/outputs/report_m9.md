# M9 — Hiệu quả chi phí quảng cáo — kiểm định chéo thời gian và khoảng tin cậy độ co giãn


## Kết quả

Độ co giãn quan sát β = **2.522** (CI 95% bootstrap theo listing: 2.066 – 3.019). β > 1 không hợp lý về kinh tế → phản ánh nội sinh (chi phí QC tăng theo lưu lượng) chứ không phải tác động nhân quả; mô phỏng ngân sách chỉ dùng β trong 0,2–0,8. Muốn β nhân quả cần thử nghiệm A/B ngân sách.

| fold | tu_ngay | so_dong_test | r2_loglog | r2_rf | beta_fold |
|---|---|---|---|---|---|
| 1 | 2026-09-01 | 1,284 | 0.6671 | 0.8187 | 2.4711 |
| 2 | 2026-09-15 | 1,216 | 0.6412 | 0.7819 | 2.4948 |
| 3 | 2026-09-29 | 1,244 | 0.6503 | 0.7782 | 2.4932 |
| 4 | 2026-10-13 | 1,308 | 0.6521 | 0.7862 | 2.5147 |
| 5 | 2026-10-27 | 1,247 | 0.6667 | 0.7934 | 2.5090 |

| beta_mo_phong | roas_bien_he_so | gmv_khi_tang_ngan_sach_25pct | gmv_khi_giam_ngan_sach_25pct |
|---|---|---|---|
| 0.2000 | 0.2000 | 0.0456 | -0.0559 |
| 0.3000 | 0.3000 | 0.0692 | -0.0827 |
| 0.4000 | 0.4000 | 0.0934 | -0.1087 |
| 0.5000 | 0.5000 | 0.1180 | -0.1340 |
| 0.6000 | 0.6000 | 0.1433 | -0.1585 |
| 0.7000 | 0.7000 | 0.1691 | -0.1824 |
| 0.8000 | 0.8000 | 0.1954 | -0.2056 |


![R² theo fold thời gian và phân phối bootstrap của β](figures/m9_01_cv_beta.png)

*Hình: R² theo fold thời gian và phân phối bootstrap của β*
