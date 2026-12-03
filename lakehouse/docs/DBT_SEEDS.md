# dbt seeds — bảng tra cứu và chi phí giả định

Cập nhật: 03/12/2026.

**Seed** là file CSV nằm trong repo (`dbt/seeds/`). Lệnh `dbt seed` nạp từng file thành một bảng Iceberg ở `lakehouse.dbt_dev_seeds`. Model đọc bằng `{{ ref('seed_...') }}`.

Dùng seed cho những **quy ước nghiệp vụ**: ít đổi, cần người duyệt khi đổi (qua git), và nhiều model Gold cùng dùng. Nhờ vậy quy ước nằm một chỗ, thay vì `CASE WHEN status_code IN (...)` rải rác trong nhiều file SQL.

## 1. Các file

| File | Ý nghĩa |
|---|---|
| `dbt/seeds/seed_nhanh_order_status.csv` | 15 mã trạng thái đơn → nhóm, cờ, ngưỡng "kẹt" |
| `dbt/seeds/seed_nhanh_bill_mode.csv` | 7 cặp loại phiếu × kiểu phiếu → nhóm kiểu phiếu |
| `dbt/seeds/seed_nhanh_sale_channel.csv` | Mã kênh bán → tên kênh, có phải sàn không, phí sàn lấy từ đâu |
| `dbt/seeds/seed_cost_assumptions.csv` | Chi phí **giả định** có ngày hiệu lực |
| `dbt/seeds/_seeds.yml` | Mô tả + kiểu cột + test cho 4 seed |
| `dbt/tests/silver/assert_bill_mode_in_seed.sql` | Mọi cặp (loại, kiểu) phiếu ở Silver phải có trong seed |
| `dbt/dbt_project.yml` | Thêm `seed-paths` và cấu hình `seeds:` (schema `seeds`) |
| `dbt/models/staging/_src_silver.yml` | `status_code`, `sale_channel_id` (đơn và shop) đổi từ danh sách cố định sang `relationships` tới seed |

## 2. `seed_nhanh_order_status`

| Cột | Ý nghĩa |
|---|---|
| `status_group` | `dang_xu_ly`, `dang_giao`, `thanh_cong`, `hoan`, `huy` |
| `is_open` | Đơn chưa kết thúc (còn có thể đổi trạng thái) |
| `is_success` / `is_cancelled` / `is_returned` | Kết cục |
| `in_placed_revenue` | Tính vào **doanh thu đặt hàng**: mọi đơn trừ hủy và hoàn. Dùng để xem nhanh trong tháng |
| `in_net_revenue` | Tính vào **doanh thu chốt**: chỉ đơn Thành công. Báo cáo tháng chốt vào ngày 15 tháng sau, khi phần lớn đơn đã kết thúc |
| `stuck_after_days` | Đơn đang mở ở trạng thái này quá N ngày → coi là **kẹt** (GIẢ ĐỊNH: xử lý 2 ngày, đóng gói 3, đang chuyển 7, chuyển hoàn 14) |

Kiểm chứng trên dữ liệu: có **5 đơn** "Đang chuyển" quá 7 ngày, đúng 5 đơn sỉ bị kẹt mà dataset cố tình tạo.

Test của seed:
- mỗi mã chỉ thuộc đúng một kết cục;
- chỉ trạng thái đang mở mới có ngưỡng kẹt.

## 3. `seed_nhanh_bill_mode`

| loại | kiểu | nhóm | ghi chú |
|---|---|---|---|
| 2 | 1 | `xuat_ban` | Xuất bán đơn TikTok / Admin |
| 2 | 19 | `xuat_ban` | Xuất bán đơn Shopee |
| 1 | 1 | `nhap_hoan` | Nhập hàng hoàn, có `order_id` ("Nhập hàng hoàn một phần" = đơn vẫn Thành công) |
| 2 | 3 | `chuyen_kho_xuat` | Xuất chuyển kho |
| 1 | 3 | `chuyen_kho_nhap` | Nhập chuyển kho |
| 1 | 10 | `nhap_hang_dieu_chinh` | Nhập từ xưởng / NCC, kiểm kho thừa, tồn đầu kỳ |
| 2 | 10 | `xuat_huy_dieu_chinh` | Xuất hủy, xuất mẫu, kiểm kho thiếu |

- `is_sale_movement`: phiếu do bán hàng sinh ra (xuất bán, nhập hoàn). Dùng để đối chiếu với đơn.
- `is_transfer`: phiếu chuyển kho. Khi cộng tồn của cả công ty thì hai chiều xuất và nhập triệt tiêu nhau.

## 4. `seed_nhanh_sale_channel`

| Mã | Kênh | Phí sàn lấy từ |
|---|---|---|
| 1 | Admin | không có |
| 42 | Shopee | `nhanh_cod_fee` — trường "Phí thu tiền hộ" của Nhanh (`platform_fee_amount`), chỉ đúng cho Shopee |
| 48 | TikTok Shop | `assumption` — dùng `seed_cost_assumptions` |
| 2, 20, 41, 43, 45 | Website, Facebook, Lazada, Sendo, Tiki | Khai báo sẵn (file shop có shop Lazada / Sendo chưa phát sinh đơn) |

## 5. `seed_cost_assumptions` — GIẢ ĐỊNH

| assumption_id | Kênh | Loại | % doanh thu | đ / đơn |
|---|---|---|---|---|
| `tiktok_platform_fee` | tiktok | phí sàn | 24% | 2.550 |
| `tiktok_affiliate_fee` | tiktok | hoa hồng affiliate | 7,5% | |
| `tiktok_ads` | tiktok | quảng cáo | 17% | |
| `all_cogs` | tất cả | giá vốn (chỉ khi dòng đơn không có giá vốn) | 25% | |
| `all_other_cost` | tất cả | chi phí khác | 5% | |

- Shopee **không** có trong bảng này vì phí sàn và quảng cáo Shopee đã có dữ liệu thật (Nhanh + Shopee Ads).
- **Đổi giả định:** thêm dòng mới có `valid_from` mới và điền `valid_to` cho dòng cũ, **không sửa đè**. Gold nối theo ngày của đơn, nên báo cáo các tháng cũ giữ nguyên số đã tính.
- Mọi báo cáo dùng số từ bảng này phải ghi chú "chi phí giả định".

## 6. Chạy

```bash
cd /d/TLCN/lakehouse
docker compose run --rm dbt build --select resource_type:seed source:silver
```

`dbt build` nạp 4 seed, chạy test của seed, rồi chạy test Silver. dbt tự xếp thứ tự, nên các test cần seed luôn chạy sau khi seed đã nạp.

Kết quả mong đợi: `PASS=152 WARN=2 ERROR=0 SKIP=0 TOTAL=154`, gồm 4 seed, 18 test của seed và 132 test Silver. Hai WARN vẫn là lead time và tồn âm như trước.

Khi đổi file CSV, chỉ cần chạy lại lệnh trên. `dbt seed` sẽ thay toàn bộ bảng seed.

Xem bảng sau khi nạp (Trino):
```sql
SELECT * FROM lakehouse.dbt_dev_seeds.seed_nhanh_order_status ORDER BY status_code;
```
