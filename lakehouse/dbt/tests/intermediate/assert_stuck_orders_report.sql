-- CẢNH BÁO (không chặn): các đơn đang kẹt (mở quá ngưỡng ngày trong seed_nhanh_order_status).
-- Kỳ vọng với dataset hiện tại: 5 đơn sỉ "Đang chuyển" từ 04/2026 → WARN 5.
{{ config(severity='warn') }}
select order_id, min(channel_code) as channel_code, min(status_name) as status_name, min(created_date) as created_date
from {{ ref('int_order_lines_enriched') }}
where is_stuck
group by order_id
