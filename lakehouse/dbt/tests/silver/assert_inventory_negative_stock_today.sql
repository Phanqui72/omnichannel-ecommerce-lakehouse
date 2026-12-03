-- CẢNH BÁO (không chặn): các ô SKU × kho đang tồn âm ở ngày chụp mới nhất.
-- Nhanh cho phép bán âm (đơn Admin không chặn tồn) nên đây là tình trạng cần kho xử lý, không phải lỗi dữ liệu.
-- Kỳ vọng với dataset hiện tại: 12 ô → WARN 12.
{{ config(severity='warn') }}
select snapshot_date, depot_id, product_id, remain_qty, available_qty
from {{ source('silver', 'stg_nhanh__inventory') }}
where is_negative_stock
  and snapshot_date = (select max(snapshot_date) from {{ source('silver', 'stg_nhanh__inventory') }})
