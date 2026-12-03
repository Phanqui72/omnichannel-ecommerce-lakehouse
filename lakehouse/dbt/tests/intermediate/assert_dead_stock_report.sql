-- CẢNH BÁO (không chặn): SKU cần xử lý tồn
--   hang_chet     : đang kinh doanh, còn tồn nhưng không bán được trong var('dead_stock_days') ngày
--   ngung_con_ton : đã ngừng kinh doanh nhưng kho bán vẫn còn hàng
-- Kỳ vọng với dataset hiện tại: hang_chet 0, ngung_con_ton 70 (3.725 sản phẩm, riêng CR-BLM-VWK1 còn 1.972) → WARN 70.
{{ config(severity='warn') }}
select product_id, sku_code, category_name, activity_status, sellable_qty, last_sold_date, days_since_last_sale
from {{ ref('int_product_activity') }}
where activity_status in ('hang_chet', 'ngung_con_ton')
