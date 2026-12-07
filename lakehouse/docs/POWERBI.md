# Báo cáo Power BI 18 trang (giai đoạn 8–10)

Cập nhật: 07/12/2026 (thêm quảng cáo mô phỏng, sửa cây trang 6).

## 1. Luồng dữ liệu

```
Gold (Iceberg, Trino) ──► scripts/export_powerbi.py ──► exports/gold/*.parquet ──► Power BI (Import) ──► 10 trang
       ▲  task export_powerbi của DAG (sau dbt_forecast)                         ▲ bấm Refresh sau mỗi lần DAG chạy
```

**Vì sao xuất Parquet mà không nối thẳng Trino:**
- Power BI Desktop chỉ nối được Trino qua driver ODBC bên thứ ba, phải cài và cấu hình trên từng máy.
- Parquet đọc được bằng connector có sẵn, giữ đúng kiểu dữ liệu, nén tốt.
- Số liệu được "chốt" theo từng lần chạy pipeline.

`exports/gold/_manifest.json` ghi thời điểm xuất, ngày dữ liệu cuối và số dòng từng bảng.

## 2. Các file

| File | Ý nghĩa |
|---|---|
| `powerbi/build_pbip.py` | Sinh toàn bộ dự án Power BI (chạy lại được, kết quả giống nhau) |
| `powerbi/pbip_model.py` | Mô hình dữ liệu: 26 bảng từ Parquet + 2 bảng dựng trong Power Query, 12 cột tính, 46 quan hệ, ~157 measure DAX |
| `powerbi/TLCN_Lakehouse.pbip` | **File để mở** bằng Power BI Desktop |
| `powerbi/TLCN_Lakehouse.SemanticModel/model.bim` | Mô hình (TMSL): bảng, cột, quan hệ, measure, tham số `ExportFolder` |
| `powerbi/TLCN_Lakehouse.Report/definition/` | 10 trang, ~185 visual, định dạng **PBIR** (mỗi trang / visual 1 file JSON), đã kiểm hợp lệ với JSON schema công khai của Microsoft |
| `scripts/export_powerbi.py` | Xuất Gold → Parquet |
| `scripts/rebuildads` | Chạy lại quảng cáo mô phỏng + xuất Parquet (không có đuôi file để gõ được trong tab Exec của Docker Desktop) |

## 3. Mở báo cáo lần đầu

1. **Có file Parquet:** chạy DAG `lakehouse_pipeline` ít nhất một lần với image Airflow mới (mục 6), hoặc chạy tay:
   ```bash
   cd /d/TLCN/lakehouse
   docker compose exec airflow-scheduler python /opt/airflow/scripts/export_powerbi.py --out /opt/airflow/exports/gold
   ```
   Kiểm tra thư mục `D:\TLCN\lakehouse\exports\gold\` có khoảng 26 file `.parquet`.
2. **Mở:** Power BI Desktop (bản 2023-06 trở lên) → File → Open → `D:\TLCN\lakehouse\powerbi\TLCN_Lakehouse.pbip`.
3. **Nạp dữ liệu:** bấm **Refresh**, khoảng 1–2 phút. Lần đầu Power BI có thể hỏi quyền truy cập thư mục: chọn *Connect*.
4. **Nếu thư mục Parquet ở chỗ khác:** Transform data → Manage parameters → `ExportFolder`. Đường dẫn phải kết thúc bằng `\`.
5. **Lưu:** File → Save. Desktop ghi lại vào chính các file của dự án.

> **Bài học:** bản đầu sinh báo cáo ở định dạng cũ (1 file `report.json`) → Power BI Desktop bản mới báo *Failed to load the report* (mô hình vẫn nạp được). Đã chuyển sang PBIR và kiểm từng file bằng schema trong repo `microsoft/json-schemas`, cấu trúc đối chiếu với báo cáo mẫu 2026 của Microsoft.
>
> **Nếu mở bị lỗi**, chụp màn hình thông báo lỗi gửi lại để sửa trong `build_pbip.py`.
> Lưu ý: nếu đã sửa báo cáo bằng tay trong Desktop rồi Save, chạy lại `build_pbip.py` sẽ **ghi đè** phần sửa tay.

## 4. Mô hình dữ liệu

**Lược đồ:** hình sao nhiều fact (galaxy schema).

**Dim:**
- `dim_date` (đã đánh dấu là bảng ngày; tắt auto date/time)
- `dim_product` (= `dim_product_current`), `dim_combo` (combo + dòng "Bán lẻ"), `dim_shop`, `dim_channel`, `dim_depot`, `dim_shopee_item`
- `dim_method` (3 phương pháp dự báo)

**Quan hệ:** mọi quan hệ là nhiều-một, lọc một chiều từ dim sang fact. **Không nối dim với dim**, để không có hai đường lọc tới cùng một bảng.

**Measure:** nằm trong bảng `Đo lường`, chia thư mục:

| Thư mục | Nội dung |
|---|---|
| 0 Thời gian | Ngày dữ liệu cuối, số ngày trong kỳ, kỳ đang xem |
| 1 Đơn hàng | Đơn tạo / mới / ở kho / đang giao / thành công / hoàn / huỷ / nhu cầu / lỗi / kẹt, tỉ lệ huỷ / hoàn |
| 2 Doanh thu | Doanh thu đặt, thực nhận, kỳ trước, tăng trưởng, giá trị đơn TB, lãi gộp |
| 3 Sản phẩm | Tổng SKU, đang bán, hết hàng, thêm mới, sắp bán, lỗi, bị thay đổi, hàng chết |
| 4 Phiếu kho | Phiếu bán hàng / nhập hoàn / chuyển kho / nhập NCC / điều chỉnh, K07, K08, đơn NCC, lead time |
| 5 Quảng cáo | Chi phí, doanh số, ROAS, ROAS hoà vốn (A04), CTR, CPC, phễu listing |
| 6 Đánh giá | Số đánh giá, sao TB, % xấu, % có phản hồi, % đơn được đánh giá (R05), lý do chê |
| 7 Tốc độ bán | SL nhu cầu, SL/ngày, tăng trưởng, % qua combo, K03, tồn, K04 |
| 8 Dự báo tồn kho | Số SKU theo cảnh báo, SL đề xuất nhập, tồn dự phóng |
| 9 Dự báo nhu cầu | Dự báo 3 phương pháp, backtest, WAPE, bias, tỉ lệ thắng |
| 10 Sản phẩm | Vòng đời theo tháng, đề xuất và lý do |

**Quy ước tính:**
- Đơn tính theo **ngày tạo đơn**. Hai loại doanh thu:
  - *đặt*: đơn chưa huỷ / hoàn / xoá;
  - *thực nhận*: đơn giao thành công.
- Tồn kho và hết hàng lấy ở **ngày cuối kỳ**.
- Measure dự báo mặc định dùng phương pháp **học máy** nếu chưa chọn phương pháp.

## 5. Nội dung 10 trang

| Trang | Nội dung chính | Bảng Gold |
|---|---|---|
| 1. Tổng quan | Ô số theo nhóm: đơn hàng, doanh thu, sản phẩm, phiếu kho, đơn NCC, quảng cáo, đánh giá, dự báo; doanh thu theo ngày. Lọc ngày / kênh / shop | nhiều bảng |
| 2. Sản phẩm | SKU theo nhóm × trạng thái kinh doanh; danh sách SP; SP lỗi (bộ phận cần bổ sung); lịch sử thay đổi; đề xuất theo SP | dim_product, fct_product_issues, fct_product_changes, mart_product_scorecard |
| 3. Đơn hàng | Đơn theo ngày × giai đoạn, doanh thu đặt / thực nhận, theo shop, bảng đơn lỗi | fct_orders, fct_order_issues |
| 4. Phiếu kho & nhập hàng | Phiếu theo tháng × loại, xuất / nhập theo kho, đơn NCC (trễ, quá hạn, lead time) | fct_inventory_movements, fct_purchase_orders |
| 5. Quảng cáo & marketing | Chi phí / doanh số theo ngày, ROAS so với hoà vốn theo shop, phễu Shopee, hiệu quả theo listing và theo SP | fct_shopee_ads_daily, fct_shopee_listing_daily |
| 6. Tốc độ bán | **Ma trận cây Nhóm hàng → Sản phẩm → Combo chứa nó** (mở rộng để thấy bán lẻ và từng combo đóng góp) | fct_order_lines, dim_combo, fct_demand_daily |
| 7. Đánh giá | Theo tháng × số sao, % xấu theo tháng, lý do chê, SP bị chê nhiều, chi tiết đánh giá | fct_reviews |
| 8. Dự báo tồn kho | Tồn 90 ngày qua + dự phóng 60 ngày tới (có / không tính hàng về), số SKU theo cảnh báo, kế hoạch nhập từng SKU | mart_inventory_projection(_daily) |
| 9. Dự báo nhu cầu | Thực tế + dự báo 3 phương pháp, backtest, bảng so sánh WAPE, WAPE theo nhóm, tầm quan trọng đặc trưng | mart_forecast_accuracy, ml_* |
| 10. Theo dõi 1 sản phẩm | Đề xuất + lý do, KPI 90 ngày, vòng đời theo tháng (tốc độ bán, lẻ / combo, doanh thu / lãi, giá, % đánh giá xấu), lịch sử thay đổi | mart_product_lifecycle_monthly, mart_product_scorecard |
| 11. So sánh đa kênh | Tỉ trọng, tăng trưởng, giá trị đơn, huỷ / hoàn, phí sàn, biên lãi theo kênh × shop | fct_orders |
| 12. Khách hàng | Khách mới / quay lại theo tuần, phân khúc RFM + hành động gợi ý, bảng nhiệt giữ chân theo cohort | fct_orders, mart_customer_rfm, mart_customer_cohort_monthly |
| 13. Lãi lỗ (P&L) | Thác nước doanh thu → lãi đóng góp, biên theo shop / tháng, bảng P&L theo tháng | mart_pnl_steps |
| 14. Sức khoẻ pipeline | Thời gian từng bước mỗi lần chạy, kết quả test dbt, dung lượng theo tầng, kiểm kê bảng | ops_task_runs, ops_dbt_results, ops_storage, ops_table_inventory |
| 15. Học máy: tổng hợp | Chỉ số chính của 9 bài toán × mọi mô hình (★ = được chọn), M6 so sánh 6 phương pháp dự báo, chi tiết và đặc trưng quan trọng của bài toán đang chọn | ml_model_metrics, ml_model_feature_importance |
| 16. Học máy: đơn & khách | M1 đơn huỷ/hoàn (ROC, thập phân vị, đơn đang chờ theo rủi ro), M2 cụm khách (elbow, silhouette, so với RFM), M3 mua lại (thập phân vị, khách dự kiến mua lại) | ml_m1_*, ml_m2_*, ml_m3_*, ml_model_curves |
| 17. Học máy: đánh giá & combo | M4 so sánh mô hình, từ khoá chê / khen, đánh giá lệch sao; M5 luật mua kèm và gợi ý combo | ml_m4_*, ml_m5_rules |
| 18. Học máy: bất thường, SP, QC | M7 ngày bất thường; M8 cụm đường bán so với vòng đời luật; M9 mô phỏng ngân sách và đề xuất theo listing | ml_m7_*, ml_m8_*, ml_m9_* |

Chi tiết trang 11–14 (chỉ số, thiết kế, lưu ý khi đọc) và ghi chú để viết báo cáo: `docs/GHI_CHU_BAO_CAO.md`. Trang 15–18: `docs/ML_MO_HINH.md`.

**Slicer đồng bộ:**
- **Khoảng ngày** (trang 1–7).
- **Sản phẩm** và **Nhóm hàng** (trang 6, 8, 9, 10): chọn sản phẩm ở trang 6 thì sang trang 8, 9, 10 vẫn giữ.
- **Phương pháp dự báo** ở trang 8, mặc định *Học máy*.
- Trang 11, 12 dùng chung khoảng ngày với trang 1–7. Trang 13 có khoảng ngày riêng (theo tháng, mặc định 12 tháng trọn). Trang 14 lọc theo lần chạy.

## 6. Dữ liệu quảng cáo mô phỏng (trang 5)

File quảng cáo Shopee thật chỉ có từ **19/05/2026**, nên chọn khoảng ngày trước đó thì trang 5 trống.
Đề tài sinh thêm lịch sử quảng cáo **01/01/2024 → 18/05/2026** bằng model `int_shopee_ads_simulated` (dbt):

- Lấy hồ sơ từng chiến dịch thật (TB hiển thị / click / chi phí / GMV mỗi ngày chạy, tỉ lệ ngày chạy).
- Nhân với hệ số mùa vụ = click listing thật của shop ngày đó / TB giai đoạn thật (ngày đôi, Tết tự có).
- Thêm nhiễu giả ngẫu nhiên từ `xxhash64` (chạy lại ra đúng số cũ). Quảng cáo sản phẩm chỉ chạy khi listing đã tồn tại.
- `fct_shopee_ads_daily` gộp thật + mô phỏng, có cột `is_simulated` và `data_source` ('Thật' / 'Mô phỏng').
- **Lãi lỗ** (`mart_revenue_profit_monthly`) vẫn chỉ dùng quảng cáo thật.

Kết quả: khoảng 62,7 nghìn dòng mô phỏng; ROAS và chi phí / tháng mô phỏng nằm cùng khoảng với giai đoạn thật (đã so sánh, không ghi số thật vào tài liệu).
Chạy lại riêng phần này (trong container `airflow-scheduler`, thư mục `/opt/airflow/scripts`): `bash rebuildads`.

## 7. Cài đặt lại Airflow cho giai đoạn 8

DAG mới có thêm 3 task (`ml_forecast`, `dbt_forecast`, `export_powerbi`). Image Airflow cần thêm `scikit-learn` và `pyarrow`, đã khai báo trong `docker/airflow/Dockerfile`:

```bash
cd /d/TLCN/lakehouse
docker compose build airflow-init airflow-webserver airflow-scheduler
docker compose up -d
docker compose exec airflow-scheduler python -c "import sklearn, pyarrow; print(sklearn.__version__, pyarrow.__version__)"
```

Sau đó Trigger DAG `{"mode": "incremental"}`. Lần đầu task `ml_forecast` mất khoảng 2–5 phút.
