# Dự báo nhu cầu: quy tắc 10 ngày so với học máy (giai đoạn 8)

Cập nhật: 07/12/2026 (giai đoạn 10: thêm Holt-Winters, Ridge, Random Forest). Mã nguồn: `scripts/ml_forecast.py` (task `ml_forecast` của DAG). Bảng dbt dùng kết quả: `dbt/models/gold/forecast/`.

## 1. Bài toán

Team mua hàng cần biết:
- mỗi SKU sẽ bán bao nhiêu trong 30–60 ngày tới;
- khi nào hết hàng;
- có nên đặt thêm không, và đặt bao nhiêu.

Hiện team làm bằng Excel: lấy **trung bình 10 ngày gần nhất** (chỉ số K03) nhân với số ngày. Đề tài làm **hai cách** để so sánh:

| Mã | Cách | Mô tả |
|---|---|---|
| `tb10` | Quy tắc vận hành | Trung bình SL nhu cầu 10 ngày gần nhất (tính cả ngày lễ) → dự báo mỗi ngày tới bằng con số đó |
| `tv10` | Quy tắc vận hành | Trung vị 10 ngày, ít bị kéo lệch bởi một ngày sale lớn |
| `hw` | Chuỗi thời gian cổ điển | Holt-Winters cộng tính (xu hướng tắt dần, mùa vụ 7 ngày), từng SKU riêng |
| `ridge` | Học máy tuyến tính | Hồi quy Ridge trên cùng 25 đặc trưng với `ml_gbm` |
| `rf` | Học máy | Random Forest (60 cây, sâu tối đa 16) trên cùng 25 đặc trưng |
| `ml_gbm` | Học máy | Gradient Boosting (scikit-learn `HistGradientBoostingRegressor`, hàm mất mát Poisson cho dữ liệu đếm) |

Biến mục tiêu là `demand_units` trong `fct_demand_daily`: đơn chưa huỷ / xoá, gồm sỉ, không trừ hoàn, combo đã tách về SKU con.

**SKU được dự báo:** SKU đang kinh doanh, không phải quà tặng, có bán trong 365 ngày gần nhất.

## 2. Mô hình học máy

**Thiết kế:**
- **Một mô hình chung cho mọi SKU** (global model). Từng SKU có ít dữ liệu, nhưng gộp lại thì mô hình học được quy luật chung: ngày đôi, thứ trong tuần, hết hàng…
- **Dự báo trực tiếp nhiều bước** (direct multi-horizon): mỗi dòng học là (SKU, ngày gốc t, h). Đặc trưng là thông tin biết được tại t cộng lịch của ngày t+h; mục tiêu là SL nhu cầu ngày t+h, với h = 1..60.
- **Không đệ quy**, nên sai số không cộng dồn theo h.

**Đặc trưng (25):**

| Nhóm | Đặc trưng |
|---|---|
| Mức bán gần đây | TB 7 / 10 / 28 / 56 / 90 ngày, trung vị 10 ngày, độ lệch chuẩn và max 28 ngày, % ngày bán 0 trong 28 ngày |
| Tồn kho | Số ngày hết hàng trong 10 ngày, tồn hiện tại. Ngày hết hàng làm SL bán thấp hơn nhu cầu thật |
| Vòng đời | Số ngày từ lần bán cuối, tuổi SKU |
| Giá | Giá lẻ, % đổi giá so với 28 ngày trước |
| Nhóm hàng | Mã nhóm (đặc trưng phân loại) |
| Mùa vụ | Hệ số thứ trong tuần của riêng SKU (TB cùng thứ 8 tuần / TB 56 ngày); mức bán quanh cùng ngày năm trước; tăng trưởng so với năm trước |
| Lịch của ngày dự báo | h, thứ, ngày trong tháng, tháng, ngày đôi (9/9, 11/11…), ngày trước ngày đôi |

**Tham số:**
- `learning_rate` 0,05; `max_iter` 400; `max_leaf_nodes` 31; `min_samples_leaf` 40; `l2_regularization` 1.
- Ngày gốc để học cách nhau 7 ngày (`--train-step`). Bỏ SKU chưa đủ 28 ngày lịch sử tại ngày gốc.

## 3. Đánh giá: backtest rolling-origin

**Ngày gốc thử:** 12 ngày, cách nhau 7 ngày. Ngày gốc cuối = ngày dữ liệu cuối − 30.

**Chống rò rỉ tương lai:** chia 12 ngày gốc thành 3 nhóm 4 ngày. Với mỗi nhóm, mô hình **chỉ học các dòng có ngày mục tiêu ≤ ngày gốc nhỏ nhất của nhóm**. Như vậy không dòng học nào nhìn thấy tương lai của ngày đang thử.

**Thước đo:** tính trên 30 ngày sau mỗi ngày gốc, cho cả 3 phương pháp.

| Thước đo | Công thức | Ý nghĩa |
|---|---|---|
| WAPE ngày | Σ\|dự báo − thực tế\| / Σ thực tế (theo SKU-ngày) | Sai số từng ngày |
| **WAPE 30 ngày** | Σ\|tổng dự báo 30 ngày − tổng thực tế\| / Σ thực tế (theo SKU) | **Sát quyết định nhập hàng nhất** |
| Bias | Σ(dự báo − thực tế) / Σ thực tế | > 0 dự báo dư (tồn nhiều), < 0 dự báo thiếu (đứt hàng) |
| Tỉ lệ thắng | % (SKU × ngày gốc) mà phương pháp có sai số 30 ngày nhỏ nhất | |

WAPE được chọn thay vì MAPE vì nhiều SKU có ngày bán 0, khi đó MAPE chia cho 0.

**Kết quả chạy thử trên dữ liệu mô phỏng có mùa vụ** (120 SKU, 1.044 ngày; dùng để kiểm tra mã nguồn, chưa phải số của dữ liệu đề tài):

| Phương pháp | WAPE ngày | WAPE 30 ngày | Bias |
|---|---|---|---|
| tb10 | 0,640 | 0,383 | +0,013 |
| tv10 | 0,630 | 0,378 | −0,105 |
| ml_gbm | **0,502** | **0,223** | −0,073 |

- Thời gian: mỗi lần học ≈ 18 giây (≈ 0,8–0,9 triệu dòng); toàn bộ script ≈ 85 giây.
- Đặc trưng quan trọng nhất: TB 90 ngày, ngày đôi, TB 28 ngày, độ lệch 28 ngày, h.
**Kết quả trên dữ liệu đề tài** (07/12/2026; 119 SKU; 12 ngày gốc; học khoảng 0,66–0,77 triệu dòng mỗi lần):

| Phương pháp | WAPE ngày | WAPE 30 ngày | Bias 30 ngày |
|---|---|---|---|
| Gradient Boosting (`ml_gbm`) | 0,518 | **0,196** | −0,072 |
| Hồi quy Ridge | 0,552 | 0,202 | −0,037 |
| Random Forest | 0,528 | 0,212 | −0,074 |
| Trung bình 10 ngày (cách hiện tại) | 0,592 | 0,285 | −0,047 |
| Holt-Winters | 0,616 | 0,309 | −0,028 |
| Trung vị 10 ngày | 0,559 | 0,333 | −0,228 |

- Gradient Boosting giảm sai số 30 ngày khoảng 31% so với cách team đang làm (0,285 → 0,196).
- Ridge gần bằng Gradient Boosting. Phần lớn lợi ích đến từ đặc trưng (mức bán nhiều cửa sổ, ngày đôi, mùa vụ), mô hình phức tạp chỉ thêm một chút.
- Holt-Winters từng SKU riêng thua quy tắc TB10: chuỗi ngắn, nhiều ngày 0, đột biến ngày đôi. Mô hình toàn cục học chung nhiều SKU tốt hơn.
- Đặc trưng quan trọng nhất: TB 90 ngày, TB 56 ngày, nhóm hàng, TB 28 ngày, ngày trong tháng (ngày đôi), thứ.
- Thời gian: mỗi lần học 3 mô hình ≈ 43 giây; toàn bộ script ≈ 4,3 phút.
- Chỉ số 6 phương pháp cũng được ghi vào `ml.model_metrics` (task `m6`) cho trang "Học máy: tổng hợp".

## 4. Kết quả ghi ra (schema `lakehouse.ml`)

| Bảng | Nội dung | Ghi chú |
|---|---|---|
| `demand_forecast` | SKU × phương pháp × ngày tới (h = 1..60), tính từ ngày dữ liệu cuối | Thay mới mỗi lần chạy |
| `forecast_backtest` | SKU × ngày gốc × phương pháp: tổng 7 / 30 ngày dự báo và thực tế, sai số ngày, số ngày hết hàng | Thay mới mỗi lần chạy |
| `forecast_backtest_daily` | Ngày gốc cuối: SKU × phương pháp × ngày (vẽ "dự báo vs thực tế") | Thay mới mỗi lần chạy |
| `feature_importance` | Permutation importance của mô hình cuối (mẫu 20.000 dòng, 3 lần hoán vị) | Thay mới mỗi lần chạy |
| `model_runs` | 1 dòng / lần chạy: tham số, số dòng học, thời gian, WAPE / bias từng phương pháp, phương pháp tốt nhất | **Giữ lịch sử** |

## 5. Từ dự báo tới quyết định nhập hàng

dbt dựng các bảng sau từ kết quả dự báo. Chỉ số theo bộ chỉ số tồn kho của doanh nghiệp (K01–K14).

**`mart_inventory_projection_daily`**
- Tồn dự phóng = tồn hôm nay + hàng đơn NCC "Đang về" luỹ kế − dự báo luỹ kế.
- Đơn NCC quá hạn được giả định về ngày mai. Giá trị âm = số sẽ thiếu.

**`mart_inventory_projection`** (theo từng phương pháp):

| Chỉ số | Ý nghĩa |
|---|---|
| K03 | Nhu cầu / ngày; bản làm tròn lên như file của team |
| K04 | Số ngày còn bán |
| K11 | Ngày hết hàng, theo đường dự báo từng ngày nên bắt được ngày sale |
| K12 | Tồn lúc đơn gần nhất về |
| K14 | Thiếu bao nhiêu trước khi hàng về |
| K09 | Nên đặt = nhu cầu (lead time + 30 ngày) − tồn − hàng đang về |

Cảnh báo `dat_hang_ngay` khi số ngày còn bán ≤ lead time (quyết định D10).

**`mart_forecast_accuracy`:** WAPE / bias / tỉ lệ thắng theo phương pháp × nhóm hàng, để trang 9 so sánh.

## 6. Hạn chế

- **Nhu cầu bị chặn khi hết hàng** (censored demand): ngày hết hàng thì SL bán thấp hơn nhu cầu thật. Mô hình có đặc trưng số ngày hết hàng nhưng chưa "phục hồi" nhu cầu bị mất.
- **Chưa có biến khuyến mãi / giá sàn / quảng cáo theo SKU-ngày.** Khi có, chỉ cần thêm cột vào `Panel.FEATURES`.
- **Chưa đo khoảng tin cậy** (dự báo xác suất). Hướng phát triển: quantile loss để lấy P50 / P90 cho tồn an toàn.
