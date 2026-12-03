-- Mọi dòng combo trong đơn phải được tách ra ít nhất 1 SKU con (stg_nhanh__order_line_combo_items),
-- và dòng không phải combo thì không được có SKU con.
-- Sai → Gold đếm sai số lượng bán theo SKU / tồn kho xuất theo SKU con.
-- Trả về dòng sai: 0 dòng → PASS.
with combo_child as (
    select distinct order_line_id from {{ source('silver', 'stg_nhanh__order_line_combo_items') }}
)
select l.order_line_id, l.order_id, l.sku_code, l.is_combo, (c.order_line_id is not null) as has_children
from {{ source('silver', 'stg_nhanh__order_lines') }} l
left join combo_child c on c.order_line_id = l.order_line_id
where l.is_combo <> (c.order_line_id is not null)
