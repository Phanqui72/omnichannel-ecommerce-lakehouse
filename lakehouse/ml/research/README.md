# ml/research — gói nghiên cứu học máy

Mục đích: biến 9 mô hình của pipeline (`scripts/ml_models.py`, `scripts/ml_forecast.py`) thành một **nghiên cứu có kiểm
chứng** cho báo cáo: tinh chỉnh tham số, khoảng tin cậy, kiểm định thống kê, ablation, giải thích mô hình.

## Chạy

1. Pipeline phải đã lưu đặc trưng: `exports/ml_features/*.parquet` (do `scripts/runsilverpay` hoặc `scripts/runml` tạo).
2. Nhấp đúp `start_research.bat` (thư mục lakehouse) → trình duyệt mở `ml/colab/TLCN_ML_Research.ipynb` → **Run All**.
   - Muốn dùng giao diện Google Colab: Colab → *File → Upload notebook* → chọn notebook trên →
     *Connect → Connect to a local runtime* → `http://localhost:8888/?token=tlcn`. Máy tính toán vẫn là máy bạn.
3. Hoặc dòng lệnh (trong container `research`): `python ml/research/run_research.py --profile full --apply-best-params`.
4. Không mở được file .bat: trong container `airflow-scheduler` (Docker Desktop → Exec) gõ `bash` → `cd scripts` →
   `bash startresearch` (chỉ bật Jupyter) hoặc `bash startresearch run` (bật và chạy luôn profile full ở chế độ nền,
   log `ml/research/outputs/run.log`). Script dựng image từ `scripts/research.Dockerfile` qua docker socket.
5. Tắt: `stop_research.bat` (hoặc Docker Desktop → container `research` → Stop).

## Tệp

| Tệp | Vai trò |
|---|---|
| `rs_common.py` | Cấu hình (profile quick / full), đọc dữ liệu + mã băm, bootstrap CI, paired bootstrap, McNemar, Diebold–Mariano, Holm, vẽ hình, ghi Excel / Markdown |
| `rs_tabular.py` | Khung nghiên cứu phân loại nhị phân dùng chung cho M1, M3 |
| `rs_m1_m3.py` | Chia dữ liệu và nhóm đặc trưng của M1, M3 |
| `rs_m4.py` | M4: TF-IDF (từ / ký tự) + NB / LR / SVM, McNemar, ablation làm sạch văn bản, lý do chê |
| `rs_m6.py` | M6: rolling-origin, tinh chỉnh GBM / RF / Ridge / Holt-Winters, CI theo SKU, Diebold–Mariano |
| `rs_light.py` | M2, M5, M7, M8, M9: độ nhạy tham số, độ ổn định, kiểm tra ngoài thời gian |
| `run_research.py` | Chạy tất cả, ghi báo cáo tổng |

## Giao thức

1. Train / validation / test **theo thời gian**; test bị khoá, chấm một lần.
2. Optuna (TPE, seed 42) chỉ trên train (CV chuỗi thời gian) hoặc validation; trial đầu = tham số mặc định của pipeline.
3. Chọn mô hình, hiệu chỉnh xác suất, chọn ngưỡng trên validation.
4. Test: CI 95% bootstrap, nhiều seed, kiểm định cặp + Holm, so với baseline.
5. Ablation / learning curve trên validation; SHAP và phân khúc trên test.

## Đầu ra (`outputs/`)

`BAO_CAO_NGHIEN_CUU_ML.md`, `report_mX.md`, `figures/*.png`, `ket_qua_ML.xlsx` (sheet: tong_hop, so_sanh_mo_hinh, kiem_dinh,
trials, do_nhay_tham_so, best_params, ablation, learning_curve, calibration, phan_khuc, giai_thich, nguong,
do_nhay_bai_toan_nhe, chia_du_lieu, moi_truong), `best_params.json`.

`--apply-best-params` chép `best_params.json` → `scripts/ml_best_params.json`; `ml_models.py` (M1, M3, M4) và
`ml_forecast.py` (GBM, Ridge, Holt-Winters) tự đọc file này. Xoá file để quay về tham số mặc định.

Báo cáo không in nội dung đánh giá của khách và không in doanh thu; chỉ chỉ số mô hình và cỡ mẫu.
