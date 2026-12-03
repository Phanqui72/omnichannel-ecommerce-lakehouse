-- Số dòng SKU con tách từ combo = số dòng ở stg_nhanh__order_line_combo_items (không mất thành phần nào khi tách).
-- Trả về 1 dòng nếu lệch: 0 dòng → PASS.
with a as (select count(*) as n from {{ ref('int_order_line_sku_split') }} where is_from_combo),
     b as (select count(*) as n from {{ source('silver', 'stg_nhanh__order_line_combo_items') }})
select a.n as split_rows, b.n as silver_rows from a cross join b where a.n <> b.n
