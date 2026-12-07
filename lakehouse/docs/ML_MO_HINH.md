# Học máy trong đề tài: 9 bài toán, mô hình cổ điển (giai đoạn 10)

Cập nhật: 07/12/2026.

**Mã nguồn:**
- `scripts/ml_forecast.py`: M6 dự báo nhu cầu.
- `scripts/ml_models.py`: M1–M5, M7–M9.
- Task Airflow `ml_forecast` → `dbt_forecast` → **`ml_models`** → `export_powerbi`.

**Kết quả hiển thị:** Power BI trang 9 và 15–18.

**Chạy lại không cần cả DAG** (trong container `airflow-scheduler`, thư mục `/opt/airflow/scripts`):

| Lệnh | Việc |
|---|---|
| `bash runmlbg` | Chạy nền toàn bộ: M6 → dbt forecast → 8 bài toán → xuất Parquet. Log ở `exports/mllogs/` |
| `bash runmlnext` | Chỉ chạy các bài toán ghi trong `exports/mllogs/tasks.txt` (vd `m1,m4`), rồi xuất Parquet |

## 1. Nguyên tắc chung (ghi vào chương phương pháp)

1. **Chia học / kiểm tra theo thời gian**, không xáo trộn ngẫu nhiên. Mô hình chỉ học dữ liệu quá khứ và được chấm trên giai đoạn sau. Như vậy không rò rỉ tương lai, và đánh giá giống cách dùng thật.
2. **Mỗi bài toán so sánh ≥ 2 mô hình**, từ đơn giản (tuyến tính, quy tắc) tới phức tạp (cây, boosting). Mô hình được chọn (★) là mô hình có **chỉ số chính** tốt nhất trên tập kiểm tra.
3. **Chỉ số phù hợp với bài toán:**

| Loại bài toán | Chỉ số chính | Lý do |
|---|---|---|
| Phân loại, lớp hiếm (M1, M3) | PR-AUC | Lớp hiếm khiến accuracy và ROC-AUC dễ đẹp giả |
| Phân loại văn bản (M4) | F1 lớp "xấu" | |
| Phân cụm (M2, M8) | Silhouette | |
| Luật kết hợp (M5) | Confidence trên giai đoạn kiểm tra | |
| Dự báo (M6) | WAPE 30 ngày | |
| Hồi quy (M9) | R² | |
| Phát hiện bất thường (M7) | Tỉ lệ bắt được sự kiện đã biết (ngày đôi) | Không có nhãn đúng / sai |

4. **Kết quả ghi vào lakehouse:**
   - Bảng chung `ml.model_metrics`, `ml.model_curves`, `ml.model_feature_importance`.
   - Bảng riêng `ml.m1_*` … `ml.m9_*`.
   - dbt khai báo chúng là source `ml`; `export_powerbi.py` xuất ra Parquet.
5. **Xác suất đã hiệu chỉnh** (M1, M3):
   - Mô hình học với `class_weight='balanced'` xếp hạng tốt nhưng xác suất bị thổi phồng, vd 40% trong khi tỉ lệ thật 3%.
   - Khi chấm điểm hiện tại, điểm được quy đổi bằng **hồi quy isotonic** fit trên tập kiểm tra.
6. **Ẩn danh:**
   - Không đưa mã khách ra Power BI.
   - Dữ liệu lưu cho Colab (`exports/ml_features/`) có mã khách đã băm lại bằng muối riêng.
   - Thư mục này đã nằm trong `.gitignore`.

## 2. Kết quả trên dữ liệu đề tài (chạy 07/12/2026)

> Đây là chỉ số chất lượng mô hình, không phải số kinh doanh, nên ghi được vào báo cáo.

| Bài toán | Mô hình (★ = chọn) | Chỉ số chính | Ghi chú |
|---|---|---|---|
| **M1** Đơn huỷ / hoàn | Logistic 0,208 · Gradient Boosting 0,205–0,211 · Random Forest 0,204 (★ thay đổi giữa các lần chạy) | PR-AUC (tỉ lệ nền 0,167) | ROC-AUC ≈ 0,56; lift top 10% ≈ 1,5. Ba mô hình chênh < 0,01, nằm trong dao động giữa các lần chạy → kết luận "ngang nhau", ưu tiên Logistic vì dễ giải thích |
| **M2** Cụm khách | ★ K-Means K = 3 (silhouette 0,450) · DBSCAN 0,079 | Silhouette | ARI so với RFM luật 0,156 |
| **M3** Mua lại 90 ngày | ★ Logistic 0,068 · Gradient Boosting 0,061 · Random Forest 0,048 | PR-AUC (tỉ lệ nền 0,030) | ROC-AUC 0,62; lift top 10% = 2,54 |
| **M4** Nội dung đánh giá | ★ Logistic 0,995 · Linear SVM 0,994 · Naive Bayes 0,990 | F1 lớp xấu | Đoán **lý do chê**: F1 micro 0,41 |
| **M5** Mua kèm | Apriori: 187 luật, 120 gợi ý combo mới | Confidence kiểm tra 0,247 (lúc học 0,263) | Lift TB 5,7 |
| **M6** Dự báo nhu cầu | ★ Gradient Boosting 0,196 · Ridge 0,202 · Random Forest 0,212 · TB10 0,285 · Holt-Winters 0,309 · TV10 0,333 | WAPE 30 ngày | Xem `docs/DU_BAO_NHU_CAU.md` |
| **M7** Bất thường | Isolation Forest vs robust z-score | % ngày đôi bắt được: kênh 31% / 61%, SKU 25% / 20% | z-score cờ nhiều hơn nhưng 59–70% không giải thích được; Isolation Forest 0–18% |
| **M8** Cụm đường bán | K-Means K = 4 (0,147) ≈ ★ Agglomerative Ward (0,147) | Silhouette | Cụm không tách bạch; ARI với vòng đời luật 0,09 |
| **M9** Hiệu quả QC | ★ Random Forest R² 0,78 · Log-log R² 0,66 | R² (30 ngày cuối) | β quan sát 2,5 (không hợp lý, mục M9) |

## 3. Từng bài toán

### M1 — Dự đoán đơn bị huỷ / hoàn ngay lúc đặt

- **Vì sao cần:**
  - Đơn huỷ / hoàn tốn phí vận chuyển 2 chiều và chiếm hàng.
  - Biết sớm đơn rủi ro thì gọi xác nhận, ưu tiên kiểm hàng, hoặc không đẩy đơn COD giá trị cao.
- **Dữ liệu:**
  - 192 nghìn đơn.
  - **Nhãn:** 1 = huỷ hoặc hoàn, 0 = thành công. Đơn đang xử lý / đang giao không có nhãn, chỉ được chấm điểm.
- **Đặc trưng (21):**
  - Kênh, shop, nhóm hàng chính.
  - Giá trị đơn, số SP, số dòng, quà, combo, đơn sỉ.
  - Giờ, thứ, ngày trong tháng, ngày đôi.
  - **Lịch sử khách trước đơn đó:** số đơn trước, số đơn huỷ / hoàn trước và tỉ lệ, số ngày từ đơn trước, khách mới hay cũ.
  - Lịch sử khách tính bằng hàm cửa sổ `ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING`, nên không nhìn thấy chính đơn đó.
- **Chia dữ liệu:**
  - Bỏ 21 ngày cuối vì đơn chưa kết thúc.
  - Kiểm tra = 120 ngày trước đó; học = phần còn lại.
- **Mô hình:**
  - Logistic Regression: one-hot, log, chuẩn hoá, `class_weight='balanced'`.
  - Random Forest: 200 cây.
  - HistGradientBoosting.
- **Kết quả:**
  - **Yếu** (ROC-AUC 0,57) nhưng có ích: 10% đơn điểm cao nhất có tỉ lệ huỷ/hoàn gấp 1,5 lần trung bình.
  - Đặc trưng quan trọng nhất: kênh, số quà, số dòng, giá trị đơn.
  - Đây là kết quả **trung thực**. Huỷ / hoàn phụ thuộc nhiều vào yếu tố không có trong dữ liệu: khách đổi ý, giao thất bại, đối thủ rẻ hơn.
- **Cải thiện (Colab):**
  - Thêm tỉ lệ huỷ theo SP / shop 30 ngày trước, phương thức thanh toán (COD hay trả trước, nếu nguồn có), khu vực giao.
  - Tune Gradient Boosting.
- **Hạn chế:** "số đơn huỷ trước" dùng trạng thái cuối cùng của đơn trước. Nếu đơn trước kết thúc sau khi đơn hiện tại được đặt thì có rò rỉ nhỏ. Cách sửa chính xác là lấy trạng thái tại thời điểm đặt (cần lịch sử trạng thái).
- **Power BI trang 16:** đường ROC 3 mô hình, tỉ lệ huỷ/hoàn thật theo 10 nhóm điểm, đặc trưng quan trọng, danh sách đơn đang chờ xếp theo rủi ro (xác suất đã hiệu chỉnh).

### M2 — Phân cụm khách hàng (so với RFM theo luật)

- **Dữ liệu:**
  - 127 nghìn khách từ `mart_customer_rfm`.
  - Đặc trưng: log(R), log(F), log(M), chuẩn hoá.
- **Mô hình:**
  - K-Means với K = 2…8; chọn K ∈ [3, 6] theo silhouette cao nhất (K = 2 quá thô cho kinh doanh).
  - DBSCAN trên mẫu 15.000 khách (bộ nhớ O(n²)); `eps` = phân vị 90% khoảng cách tới láng giềng thứ 10.
- **Kết quả:**
  - K = 3, silhouette 0,45.
  - DBSCAN tạo 15 cụm vụn, silhouette 0,08. Lý do: dữ liệu RFM là một đám liền, không có vùng mật độ tách biệt.
  - ARI với 8 phân khúc RFM theo luật = 0,16: hai cách chia khác nhau nhiều. Luật RFM chia theo ngưỡng nghiệp vụ, K-Means chia theo hình dạng dữ liệu.
- **Tên cụm** đặt theo tâm cụm, với ngưỡng tuyệt đối:
  - mua gần đây ≤ 180 ngày;
  - mua nhiều ≥ 1,8 đơn;
  - giá trị cao ≥ trung vị doanh thu / khách.
- **Power BI trang 16:** elbow, silhouette theo K, hồ sơ cụm, ma trận cụm × phân khúc RFM.

### M3 — Dự đoán khách có mua lại trong 90 ngày

- **Thiết kế "ảnh chụp tại mốc":**
  - Tại mốc C, tính đặc trưng từ đơn ≤ C. Nhãn = có đơn trong (C, C + 90 ngày].
  - Học: C = ngày cuối − 180. Kiểm tra: C = ngày cuối − 90. Chấm điểm: C = ngày cuối.
- **Đặc trưng:**
  - Recency, tenure, số đơn, doanh thu, số đơn 90 / 365 ngày, huỷ, hoàn, số kênh.
  - Giá trị đơn cuối, giá trị TB.
  - Khoảng cách TB giữa 2 đơn, tỉ lệ "quá hạn" = recency / khoảng cách TB.
  - Kênh mua đầu.
- **Kết quả:**
  - Tỉ lệ mua lại rất thấp (3%), nên PR-AUC chỉ 0,07.
  - Lift top 10% = 2,5: chăm sóc đúng 10% khách điểm cao nhất thì gặp người mua lại nhiều gấp 2,5 lần chăm sóc ngẫu nhiên.
  - Logistic thắng: tín hiệu chủ yếu tuyến tính (recency, số đơn).
- **Power BI:** số khách dự kiến mua lại theo phân khúc (tổng xác suất đã hiệu chỉnh), tỉ lệ mua lại thật theo 10 nhóm điểm, danh sách 1.000 khách nên chăm sóc (chỉ có số thứ tự khách).

### M4 — Phân loại nội dung đánh giá

- **Dữ liệu:**
  - 21,9 nghìn đánh giá có nội dung. Nhãn "xấu" = 1–3 sao.
  - Học 80% cũ, kiểm tra 20% mới nhất.
- **Tiền xử lý:**
  - Chữ thường, bỏ dấu câu và số.
  - **Bỏ các dòng mẫu Shopee** (vd "Chất liệu:kém", "Đúng với mô tả:không"). Khách chọn sẵn các dòng này, chúng gần như nói thẳng số sao.
  - TF-IDF từ và cặp từ.
- **Mô hình:**
  - Complement Naive Bayes, Logistic Regression, Linear SVM.
  - Bài toán phụ: đoán **lý do chê** (4 nhãn, OneVsRest Logistic).
- **Kết quả:**
  - Phân biệt khen / chê rất dễ (F1 0,99): nội dung ngắn, từ ngữ rõ ("thất vọng", "không giống mô tả" so với "đẹp", "giao nhanh").
  - **Bài toán khó thật là lý do chê** (F1 micro 0,41; giao chậm chỉ 0,21). Lý do: nhãn lý do là các ô khách tự tích, thường không khớp nội dung viết.
- **Ứng dụng:**
  - Tìm đánh giá 4–5 sao nhưng nội dung chê (bỏ sót nếu chỉ lọc theo sao).
  - Danh sách từ khoá chê / khen từ hệ số Logistic.
- **Cải thiện:** char n-gram, tách từ tiếng Việt (`pyvi`), PhoBERT (cần GPU, trên Colab).

### M5 — Luật mua kèm → gợi ý combo mới

- **Dữ liệu:**
  - Đơn có ≥ 2 SP khác nhau, không tính quà và hàng nằm trong combo có sẵn. Mục tiêu là mua kèm **tự nhiên**.
  - Học 80% đơn cũ (17,3 nghìn giỏ), kiểm tra 20% đơn mới.
- **Thuật toán:**
  - Apriori tự viết (cặp và bộ ba, chỉ ghép bộ ba từ các cặp phổ biến), ngưỡng 25 giỏ.
  - Luật A → B với support, confidence, lift; giữ luật có lift > 1,2.
- **Kiểm tra:**
  - Tính lại confidence trên giai đoạn kiểm tra: 0,247, so với 0,263 lúc học. Luật **ổn định theo thời gian**.
  - "Gợi ý combo mới" = chưa có combo chứa cặp đó, lift ≥ 2, và confidence kiểm tra ≥ 50% confidence học.
- **Ghi chú:** luật A → B và B → A cùng xuất hiện (cùng support, khác confidence), đúng định nghĩa.

### M6 — Dự báo nhu cầu: 6 phương pháp

Xem `docs/DU_BAO_NHU_CAU.md`. Giai đoạn 10 thêm:
- **Holt-Winters:** tự viết, cộng tính, xu hướng tắt dần φ = 0,9, mùa vụ 7 ngày, chạy song song mọi SKU; α = 0,15, β = 0,03, γ = 0,1.
- **Hồi quy Ridge** và **Random Forest** trên cùng 25 đặc trưng với Gradient Boosting.

Thứ hạng WAPE 30 ngày: Gradient Boosting 0,196 < Ridge 0,202 < Random Forest 0,212 < TB10 0,285 < Holt-Winters 0,309 < TV10 0,333.

**Nhận xét cho báo cáo:**
- Phần lớn lợi ích đến từ **đặc trưng** (mức bán nhiều cửa sổ, ngày đôi…), nên Ridge tuyến tính đã gần bằng Gradient Boosting.
- Holt-Winters từng SKU riêng thua quy tắc TB10. Chuỗi bán lẻ ngắn, nhiều ngày 0 và đột biến ngày đôi; mô hình toàn cục học chung mọi SKU thì xử lý tốt hơn.

### M7 — Phát hiện ngày bán bất thường

- **Phạm vi:** 365 ngày gần nhất, 2 cấp:
  - kênh: số đơn / ngày;
  - SKU: SL nhu cầu / ngày, các SKU bán ≥ 60 SP / 400 ngày.
- **Mức thường ngày:** trung vị 28 ngày **trước đó** (không gồm ngày đang xét).
- **Phương pháp:**
  - Robust z = (x − trung vị) / (1,4826 · MAD), ngưỡng |z| > 3,5.
  - Isolation Forest (contamination 1%) trên: log tỉ số với mức thường ngày, z, thứ, ngày trong tháng, ngày đôi, hết hàng.
- **Đánh giá khi không có nhãn:**
  - Dùng sự kiện đã biết: ngày đôi phải hiện là "tăng đột biến".
  - Tỉ lệ cờ chưa giải thích được (không phải ngày đôi, không phải hết hàng).
  - Độ trùng giữa 2 phương pháp (Jaccard).
- **Kết quả:**
  - z-score bắt ngày đôi ở cấp kênh tốt hơn (61% so với 31%), nhưng cờ quá nhiều: 59–70% không giải thích được.
  - Isolation Forest ít cờ hơn và tập trung hơn.
  - **Kết hợp 2 cách** ("Cả hai", 344 ngày) là danh sách đáng kiểm tra nhất.

### M8 — Phân cụm sản phẩm theo đường bán 12 tháng

- **Dữ liệu:**
  - 103 SP đủ 12 tháng trọn, bán ≥ 10 SP / tháng.
  - Mỗi SP = vector 12 tháng chia cho trung bình của chính nó, để so **hình dạng**, không so độ lớn.
- **Mô hình:**
  - K-Means với K = 2…7, chọn K ∈ [3, 6] theo silhouette.
  - Agglomerative (Ward) cùng K để đối chứng.
- **Tên cụm theo tâm:**
  - độ dốc ≥ +0,5 → Tăng trưởng;
  - độ dốc ≤ −0,5 → Suy giảm;
  - độ lệch ≥ 0,35 → Dao động / theo mùa;
  - còn lại → Ổn định.
- **Kết quả:**
  - Silhouette chỉ 0,15: đường bán **không chia thành nhóm rõ ràng**, phần lớn SP "ổn định" với nhiễu.
  - ARI với giai đoạn vòng đời theo luật (±20%) = 0,09.
  - Kết luận cho báo cáo: với dữ liệu này, **luật vòng đời đơn giản dễ dùng hơn** phân cụm. Phân cụm chủ yếu giúp phát hiện vài SP có hình dạng khác thường (cụm nhỏ).
- **Cải thiện:** khoảng cách DTW (`tslearn`), 18–24 tháng.

### M9 — Hiệu quả chi phí quảng cáo

- **Dữ liệu:**
  - **Chỉ quảng cáo thật** (từ 19/05/2026), quảng cáo sản phẩm, listing × ngày.
  - Kiểm tra trên 30 ngày cuối.
- **Mô hình:** log(doanh số QC) ~ log(chi phí so với mức thường ngày của listing) + mức chi TB + mức doanh số TB của listing (mã hoá trung bình, tính trên tập học) + ngày đôi + thứ.
  - Hồi quy tuyến tính: hệ số = độ co giãn β.
  - Random Forest: dự đoán tốt hơn (R² 0,78 so với 0,66).
- **Phát hiện quan trọng (nên viết vào báo cáo):**
  - **β quan sát = 2,5 > 1**, nghĩa là "tăng 1% chi phí → doanh số tăng 2,5%". Điều này không hợp lý về kinh tế.
  - Lý do là **nội sinh (endogeneity)**: Shopee tự tiêu nhiều tiền hơn vào ngày đông khách (trả theo click). Chi phí đi theo lưu lượng, không chỉ lưu lượng đi theo chi phí.
  - Vì vậy β từ dữ liệu quan sát **không phải tác động nhân quả**.
  - Khi mô phỏng ngân sách, đề tài dùng β giới hạn trong [0,2; 0,8] (lợi suất giảm dần). Muốn có β thật cần **thử nghiệm A/B ngân sách**.
- **Đề xuất theo listing:**
  - ROAS < ROAS hoà vốn → giảm / dừng.
  - ROAS biên = β · ROAS ≥ hoà vốn → tăng ngân sách (thử A/B).
  - ROAS hoà vốn = 1 / (1 − phí sàn % thật của shop − giá vốn 25% − chi phí khác 5%).

## 4. Đặc trưng thanh toán / vùng giao / vận chuyển (giai đoạn 10b)

Trước đây Silver chỉ giữ một phần dữ liệu đơn Nhanh. Giờ `jobs/silver_orders.py` lấy thêm từ JSON Bronze:

| Cột Silver / `fct_orders` | Nguồn | Ý nghĩa |
|---|---|---|
| `payment_method` | `payment.codAmount` + chuyển khoản / cọc / thẻ | `cod` / `tra_truoc` / `ket_hop` |
| `cod_amount`, `prepaid_amount`, `order_discount_amount`, `used_points_amount` | `payment.*` | tiền thu hộ, đã trả trước, giảm giá đơn, điểm |
| `allow_check_goods`, `ship_fee`, `customer_ship_fee` | `carrier.*` | cho xem hàng, phí ship |
| `ship_province` | phần cuối `shippingAddress.location` | chỉ TỈNH, không lưu phường / địa chỉ (PII) |
| `ship_region`, `is_metro_ship`, `is_same_province_as_depot`, `is_same_region_as_depot` | seed `seed_province_region` (34 tỉnh) + tỉnh của kho | chỉ có ở `fct_orders` |

Bảng Silver cũ được thêm cột bằng `ALTER TABLE ADD COLUMN` (Iceberg đổi schema không ghi lại dữ liệu), rồi
`silver_orders.py --full --backfill-orders` ghi lại mọi đơn (chỉ bảng orders). Chạy tất cả: `scripts/runsilverpay`.

Đặc trưng mới của mô hình:
- **M1**: `payment_method`, `ship_region`, `ship_province`, `is_metro_ship`, `same_province_depot`,
  `same_region_depot`, `allow_check_goods`, `discount_pct`, `cod_share`, `ship_fee`, `customer_ship_fee`,
  `product_prior_fail_rate` (tỉ lệ huỷ / hoàn lịch sử của sản phẩm chính, chỉ tính đơn đặt trước ≥ 21 ngày để chắc
  đã biết kết quả, làm mượt Bayes với m = 20 → không rò rỉ nhãn), `product_prior_orders`.
- **M3**: `prepaid_share`, `metro_share`, `avg_discount_pct`, `last_region`, `last_payment`.

**Hai lần rò rỉ nhãn đã bắt được (nên kể trong báo cáo — cho thấy quy trình kiểm soát chất lượng):**
1. Lấy thanh toán ở bản MỚI NHẤT của đơn: Nhanh đưa `codAmount` về 0 khi đơn hoàn → 99% đơn "trả trước" là đơn hoàn,
   PR-AUC M1 nhảy lên 0,986. Sửa: Silver lấy thanh toán / phí ship ở **phiên bản đầu** của đơn (`first_version_fields`);
   chạy tăng dần thì giữ giá trị đã lưu.
2. Hãng vận chuyển: đơn sàn chỉ được gán hãng khi sẵn sàng giao; đơn huỷ sớm giữ giá trị chờ "Tự Vận Chuyển"
   (Shopee: 21% huỷ/hoàn so với 6% của SPX) → thông tin sau thời điểm dự đoán, **không dùng** cho M1.
Gói nghiên cứu in bảng "kiểm tra rò rỉ" (AUC từng đặc trưng một mình) để phát hiện sớm trường hợp tương tự.

## 5. Nghiên cứu có kiểm chứng (ml/research)

Gói `ml/research` (xem `ml/research/README.md`) chạy trên máy qua container `research` (Jupyter; Colab kết nối dạng
local runtime). Giao thức:

1. Train / validation / test **theo thời gian**, test khoá và chấm một lần.
   - M1: train → validation 90 ngày → test 120 ngày cuối đã có kết quả (bỏ 21 ngày cuối).
   - M3: ảnh chụp tại (cuối − 180 ngày) chia 80/20 thành train / validation; test là ảnh chụp (cuối − 90 ngày).
   - M4: 70% / 10% / 20% theo ngày đánh giá. M6: train → 4 ngày gốc validation → 12 ngày gốc test (như pipeline).
2. Optuna (TPE, seed 42, Median pruner), trial đầu = tham số mặc định → đo được mức cải thiện nhờ tinh chỉnh.
3. Kiểm định: paired bootstrap phân tầng (PR-AUC), McNemar (M4), Diebold–Mariano bản HLN (M6), hiệu chỉnh Holm.
4. Ablation nhóm đặc trưng, learning curve, hiệu chỉnh xác suất (isotonic / Platt, ECE), chọn ngưỡng, SHAP, phân khúc.
5. Bài toán nhẹ (M2, M5, M7, M8, M9): quét tham số, độ ổn định bootstrap / nhiều seed, kiểm tra ngoài thời gian.

Kết quả: `ml/research/outputs/` (báo cáo Markdown, hình, `ket_qua_ML.xlsx`). Tham số tốt nhất →
`scripts/ml_best_params.json` → pipeline tự dùng ở lần chạy sau.

## 6. Notebook cũ

`ml/colab/TLCN_ML_Colab.ipynb` (chạy lại pipeline trên Parquet) vẫn dùng được; notebook chính bây giờ là
`ml/colab/TLCN_ML_Research.ipynb`.
