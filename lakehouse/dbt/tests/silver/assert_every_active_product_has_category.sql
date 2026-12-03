-- Mọi SP đang có trong danh mục Nhanh (trừ SP nội bộ) phải được gán danh mục quản trị ở file nhập tay.
-- Thiếu → Gold không biết xếp doanh thu SP vào danh mục nào. Trả về SP thiếu: 0 dòng → PASS.
select p.product_id, p.sku_code, p.product_name
from {{ source('silver', 'stg_nhanh__products') }} p
where not p.is_internal
  and not exists (
      select 1 from {{ source('silver', 'stg_manual__product_category') }} m
      where m.product_id = p.product_id
  )
