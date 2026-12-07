# Dataset giả lập — Data Lakehouse quản lý TMĐT đa kênh

Bộ dữ liệu **giả lập 100% phần giao dịch** cho tiểu luận *"Xây dựng Data Lakehouse cho bài toán quản lý thương mại điện tử đa kênh"*. Bộ này được sinh từ khuôn `du_lieu_mau/` và giữ nguyên cấu trúc "phong bì" landing. Nhờ vậy pipeline (bronze → silver → gold) viết cho dữ liệu thật đọc được bộ này luôn.

- **Giai đoạn:** 01/01/2024 → 09/11/2026 (1.044 ngày, giờ Việt Nam).
- **Kênh bán:** Shopee (2 shop: HCM và Hà Nội), TikTok Shop (2 shop, shop phụ mở từ 06/2026) và Admin (bán sỉ B2B, giao bù, Zalo/FB).
- **Kho:** TMR OFFICIAL STORE (HCM), TMR Store Hà Nội, Kho Hàng Thô (kho nguyên liệu/tổng), Shopee FBS (có từ 01/03/2025) và **TMR Kho Vận Hành (300001, kho sỉ — giả lập thêm ở v2)**.
- **Dung lượng:** khoảng 183 MB nén gzip, ~1,3 triệu bản ghi, 8.276 file.
- **Phiên bản:** v2 (03/12/2026) — bổ sung dữ liệu để áp dụng các quy ước tính số liệu đã chốt (quà tặng, đơn sỉ, trả hàng một phần, quảng cáo Shopee, kế hoạch nhập hàng, nhật ký xoá, lịch sử SP). Xem mục 0.

## 1. Dữ liệu nào thật, dữ liệu nào giả

| Loại | Xử lý |
|---|---|
| Sản phẩm, SKU, tên, barcode, giá niêm yết, combo, danh mục Nhanh, thương hiệu, kho, nhóm quản trị | **Dùng lại** từ dữ liệu mẫu (thông tin cơ bản). Trường còn thiếu được suy ra theo quy tắc cố định. |
| Đơn hàng, phiếu kho, tồn kho theo ngày, hiệu quả sản phẩm Shopee, đánh giá | **Sinh hoàn toàn** bằng mô phỏng. Không có số liệu doanh thu hay hiệu suất thật nào. |
| id đơn, mã đơn sàn, mã vận đơn, shop_id, item_id/model_id Shopee, comment_id, khách hàng | **Giả**, nằm ngoài dải id thật. `validate.py` đã kiểm tra không trùng với mẫu. |
| Tên, SĐT, địa chỉ khách | **Giả nhưng trông như thật**, để bạn tự làm bước che/hash PII ở tầng Silver. |

## 2. Cấu trúc thư mục

```
dataset/
├── README.md                 # file này
├── source=nhanh/entity=<orders|orders_deleted|products|inventory|combos|categories|brands|depots|inventory_bills|inventory_bills_deleted>/dt=YYYY-MM-DD/<batch>-part0001.jsonl.gz
├── source=shopee/entity=<product_performance|reviews|ads_campaign_daily|ads_daily_summary>/dt=YYYY-MM-DD/...
├── source=manual/entity=<category|product_category|shopee_listing_map|shop|gift_list|lead_time|purchase_orders>/dt=YYYY-MM-DD/...
├── _reference/               # bảng tra cứu: tỉnh/phường, shop, mã trạng thái, mode phiếu kho, summary.json
├── _preview/                 # ≤200 dòng mỗi bảng dạng CSV phẳng để mở bằng Excel
└── _generator/               # script sinh lại và kiểm tra (catalog.py, common.py, generate.py, validate.py, make_preview.py)
```

Mỗi dòng `.jsonl.gz` có dạng:

```json
{"_source":"nhanh","_entity":"orders","_batch_id":"20260101T230512Z-1a2b3c4d","_extracted_at":"...","_request":{...},"data":{...}}
```

`dt` là ngày landing của dữ liệu. Với job hằng ngày, đó là ngày dữ liệu; job chạy lúc 06:05 sáng hôm sau, tức `23:05Z`.

## 0. Có gì mới ở v2

| Bổ sung | Ở đâu | Phục vụ quy ước |
|---|---|---|
| **Kho Vận Hành 300001 (kho sỉ)**: đơn sỉ Admin xuất từ kho này, tồn kho và phiếu chuyển kho có thêm kho này | `nhanh/orders`, `inventory`, `inventory_bills`, `depots` | Đơn sỉ tách dòng "Sỉ"; 4 nhóm kho |
| **5 đơn sỉ kẹt "Đang chuyển"** từ 04/2026, không bao giờ giao xong | `nhanh/orders` (status 59) | Đơn kẹt, email cảnh báo |
| **Quà tặng tự động** (2 SKU) kèm ~3% đơn Shopee/TikTok từ 27/05/2026. Nhanh **ghi giá cho quà** (25.900 → 26.900 → 59.000 → 79.900đ) dù khách không trả, phí sàn Nhanh tính trên cả giá quà | `nhanh/orders` | Doanh thu dòng quà = 0; đối chiếu với `product_performance` (không tính quà) |
| **Trả hàng một phần**: ~1,3% đơn sàn vẫn ở "Thành công" đủ dòng; chỉ có phiếu `type=1, mode=1`, `description="Nhập hàng hoàn một phần"` | `nhanh/inventory_bills` | Ghi chú sai lệch; có thể gắn cờ `has_partial_return` |
| **Combo đổi thành phần** từ 01/08/2026 (2 combo). Dòng combo trong đơn ghi thành phần **lúc bán** | `nhanh/orders.products[].combos`, `combos`, `products` | Tách combo theo thành phần lúc bán |
| **Lịch sử ngày** cho `products`/`combos` từ 27/10/2026 (+ vài SP đổi giá 03/11/2026) | `nhanh/products`, `nhanh/combos` | SCD2 |
| **Nhật ký xoá**: 14 đơn Admin bị xoá; phiếu kho tạo nhầm (nhân bản) rồi xoá từ 10/2024 | `nhanh/orders_deleted`, `nhanh/inventory_bills_deleted` | Cờ `is_deleted`; tồn kho = phiếu chưa xoá |
| **Quảng cáo Shopee** từ 19/05/2026: chiến dịch sản phẩm, Shop+, Livestream × ngày × shop; quét lại 14 ngày mỗi Chủ nhật; tiền × 100.000; `date` dạng `dd-mm-yyyy` | `shopee/ads_campaign_daily`, `shopee/ads_daily_summary` | Chi phí, ROAS, ROAS hoà vốn, chia chi phí Shop+/Live |
| **Danh mục shop** (gồm Lazada, Tiki đã đóng và dòng "Sỉ") | `manual/shop` | Kênh / shop |
| **Danh sách quà tặng** | `manual/gift_list` | Nhận biết quà |
| **Kế hoạch nhập hàng**: lead time theo SKU (~8% chưa nhập) + đơn đặt nhà sản xuất, cập nhật mỗi thứ Hai từ 01/06/2026 | `manual/lead_time`, `manual/purchase_orders` | Số ngày còn bán, ngày hết hàng, cảnh báo đặt hàng |

Phí sàn Shopee ở v2 tăng dần ~15% (2024) → ~26% (2026). Phí TikTok trên Nhanh vẫn chỉ ~4–5% (mô phỏng việc Nhanh ghi sai phí TikTok) — phải thay bằng tỉ lệ giả định ở tầng Gold.

> Mọi con số ở bộ dữ liệu là mô phỏng. Không có doanh thu, phí hay số liệu thật nào của doanh nghiệp.

## 3. Các bảng

| Nguồn / entity | Tần suất | Bản ghi | Ghi chú |
|---|---|---|---|
| nhanh / orders | hằng ngày, incremental theo `updatedAt` | 504.333 (192.339 đơn) | Một đơn xuất hiện nhiều lần, mỗi ngày đổi trạng thái là một lần (~2,6 phiên bản/đơn). Silver lấy bản `updatedAt` mới nhất. |
| nhanh / orders_deleted | hằng ngày (khi có) | 14 | Nhật ký xoá đơn: `id`, `deletedAt`, người xoá, lý do. |
| nhanh / inventory | snapshot hằng ngày | 237.574 | Tồn theo SP × 5 kho: `remain`, `holding`, `shipping`, `transfering`, `available` (= Có thể bán). |
| nhanh / inventory_bills | hằng ngày | 261.697 | Mỗi dòng phiếu là một SP, combo đã tách SP con. Tồn = Σ nhập − Σ xuất **của các dòng chưa bị xoá** (đối soát khớp 100%). |
| nhanh / inventory_bills_deleted | hằng ngày (khi có) | 563 | Dòng phiếu bị xoá (phiếu tạo nhầm), từ 10/2024. |
| nhanh / products, combos | ngày 1 hằng tháng + **mỗi ngày từ 27/10/2026** | 11.486 / 2.819 | Giá đổi theo thời gian, SP ngừng bán, combo đổi thành phần → SCD2. |
| nhanh / categories, brands, depots | như trên | 1.392 / 2.400 / 226 | Có thêm kho 300001. |
| shopee / product_performance | crawl Chủ nhật, mỗi lần 8 ngày | 170.153 | Phễu listing × ngày; ngày đầu kỳ bị crawl 2 lần → dedup. Doanh số **không gồm quà**. |
| shopee / reviews | file xuất tay thứ Hai | 44.047 | ~3% review bị sửa, lặp `comment_id`. |
| shopee / ads_campaign_daily | hằng ngày + quét lại 14 ngày mỗi Chủ nhật | 45.640 | Chiến dịch × ngày. `expense`, `broad_gmv`, `direct_gmv`, `cpc` nhân 100.000. Dedup theo (`campaign_id`, `date`) lấy `_extracted_at` mới nhất. |
| shopee / ads_daily_summary | cùng lần lấy | 978 | Tổng ngày theo shop, dùng để test tổng chiến dịch. |
| manual / category, product_category, shopee_listing_map | theo quý | 330 / 2.738 / 4.224 | Như v1. |
| manual / shop | theo quý | 93 | 8 shop, 6 đang hoạt động. |
| manual / gift_list | từ 27/05/2026 | 6 | 2 SKU quà. |
| manual / lead_time | thứ Hai từ 01/06/2026 | 3.096 | Lead time theo SKU (5–65 ngày, đa số 30–40); ~8% để trống. |
| manual / purchase_orders | thứ Hai từ 01/06/2026 | 1.898 | Mỗi dòng = 1 SKU trong 1 đơn đặt; `status` Đã về / Đang về. |

Khoá nối chính:
- `orders.products[].id`, `inventory.productId`, `inventory_bills.product.id` → `products.id`.
- `inventory_bills.reference.orderId` → `orders.info.id`; `inventory_bills_deleted.id` → `inventory_bills.id`; `orders_deleted.id` → `orders.info.id`.
- `reviews.order_sn` → `orders.channel.appOrderId` (đơn Shopee).
- `reviews.item_id/model_id`, `product_performance.id`, `ads_campaign_daily.item_id` → `shopee_listing_map.item_id/model_id` → `sku_code`.
- `product_category.sku_code`, `gift_list.sku_code`, `lead_time.sku_code`, `purchase_orders.sku_code` → `products.code`.
- `shop.shop_id` → `orders.channel.shopId`, `ads_*.shop_id`.

Bảng mã trạng thái đơn và mode phiếu kho nằm ở `_reference/order_status.csv` và `_reference/inventory_bill_modes.csv`. Mã kênh Lazada (41) và Tiki (43) trong `manual/shop` là giả định.

## 4. Kịch bản kinh doanh đã "cài" vào dữ liệu

- **Tăng trưởng:** Shopee HCM tăng ~17%/năm. TikTok Shop mở từ 15/03/2024 và tăng mạnh, đến cuối 2026 đạt khoảng 30% số đơn.
- **Mùa vụ:** ngày đôi (1/1 … 12/12, mạnh nhất là 11/11 và 12/12), giữa tháng (15) và ngày lương (25), Black Friday, 8/3, 20/10.
- **Tết** (10/02/2024, 29/01/2025, 17/02/2026): đơn tăng ~28% trong 3–4 tuần trước Tết, gần như dừng từ mùng −3 đến +4, sau đó hồi phục. Combo/quà tặng bán mạnh dịp Tết và lễ.
- **Vòng đời SP:** SP mới có giai đoạn tăng dần, SP "viral" có đợt tăng vọt (nhất là TikTok), mỹ phẩm phân phối (không phải TMR) giảm dần rồi ngừng bán trong 2024–2025. Độ phổ biến của từng SP còn dao động ngẫu nhiên theo tuần, nên có tín hiệu để **dự báo nhu cầu**.
- **Giá:** giá bán của một số SP tăng 5–12% tại những ngày ngẫu nhiên. Phí sàn Shopee tăng dần (~15% năm 2024 lên ~26% năm 2026). Giá vốn bình quân thay đổi theo từng lô nhập.
- **Kho:** kho bán được bổ sung từ Kho Hàng Thô khi xuống dưới điểm đặt hàng. Kho Hàng Thô đặt hàng xưởng vào thứ Hai theo lead time cố định của từng SKU (5–65 ngày, đa số 30–40), và nhập dự trữ trước Tết. Đơn sỉ chỉ chọn SP mà kho Vận hành đủ hàng. Khi hết hàng, sàn chặn đặt nên doanh số bị "kiểm duyệt" (censored), và một phần đơn rơi vào trạng thái 68 "Hết hàng".
- **Hủy/hoàn:** Shopee hủy ~11%, hoàn ~4,5%. TikTok hủy và hoàn cao hơn. Một số SP chất lượng kém (VD: TMR-SCR-SLV, TMR-SCR-BLK, TMR-SWB-LFW, TMR-HROL-LP40) có tỉ lệ hoàn và review 1–2 sao cao hơn rõ, dễ phát hiện khi phân tích review.
- **Khách hàng:** ~148 nghìn khách, có mua lặp lại. Có thể nhận diện khách bằng tên + địa chỉ (đơn sàn) hoặc SĐT (đơn Admin), dùng cho RFM/cohort.

## 5. "Bẫy" chất lượng dữ liệu (cố ý giữ như dữ liệu thật)

1. Đơn có nhiều phiên bản; trạng thái có thể đổi sau 1–3 tuần (hoàn hàng), nên cần làm MERGE/upsert.
2. Hiệu quả sản phẩm Shopee bị trùng một ngày giữa 2 lần crawl.
3. Review bị sửa nên lặp `comment_id`.
4. Một số SP có `brandId`/`categoryId` null. SP nội bộ (`Giao bù`, `test 1/2`, `Ahamove`) không có `code`. Có SKU kênh cũ `[TIKI ONLY]`/`AMAZON`.
5. Đơn Shopee nhiều sản phẩm có `price` lẻ thập phân (voucher phân bổ). Tổng tiền đúng nằm ở `totalAmount`.
6. Đơn Admin "giao bù" có dòng giá 1.000 và giảm 1.000, tổng bằng 0, kèm phí ship (chi phí CSKH).
7. Tồn kho có thể âm vài đơn vị do đơn Admin được xuất khi thiếu hàng (Nhanh cho phép).
8. Quà tặng tự động có giá trên Nhanh (từ 27/05/2026) → doanh thu Nhanh cao hơn Shopee đúng bằng giá trị quà.
9. Trả hàng một phần không đổi trạng thái đơn; chỉ thấy qua phiếu nhập hoàn.
10. Phiếu kho tạo nhầm bị xoá vẫn nằm trong `inventory_bills`; phải loại bằng `inventory_bills_deleted`.
11. Quảng cáo: tiền nhân 100.000, ngày dạng `dd-mm-yyyy`, cùng (chiến dịch, ngày) xuất hiện nhiều lần do quét lại.
12. `orders.carrier` hiển thị "Tự Vận Chuyển" khi đơn sàn chưa đóng gói. Đơn hủy không có `deliveryAt`. Đơn hoàn có `codAmount = 0`.

## 6. Sinh lại / kiểm tra

```bash
cd _generator
python generate.py --sample ../../du_lieu_mau/jsonl --out ../../dataset_new --start 2024-01-01 --end 2026-11-09 --scale 1.0 --seed 2026
python validate.py ../../dataset_new ../../du_lieu_mau/jsonl
python make_preview.py ../../dataset_new
```

- `--scale 0.3` cho bộ nhẹ hơn; `--scale 2` cho bộ nặng hơn (số đơn tăng/giảm theo tỉ lệ).
- Cùng `--seed` thì ra cùng kết quả.
- Thời gian chạy khoảng 1,5 phút, chỉ cần Python 3.9+ (thư viện chuẩn).
- `validate.py` kiểm tra thêm ở v2: tồn cuối kỳ = Σ phiếu chưa xoá, phiếu/đơn xoá trỏ đúng, đơn sỉ từ kho Vận hành, dòng quà có giá, tổng quảng cáo = bảng tổng ngày. Các kiểm tra cũ: FK đơn/phiếu → SP, combo có SP con, SKU trong `product_category` tồn tại, đơn hủy không có ngày giao, phiếu xuất khớp đơn, review/phễu khớp listing map, và không trùng id/shop_id/item_id thật.

> Các mã trạng thái và mode phiếu kho được đối chiếu từ dữ liệu mẫu. Những mode chưa có trong mẫu (VD: nhập hàng hoàn) là giả định của bộ giả lập; xem `_reference/`.
