-- Số lượng SKU con = số lượng con trong 1 combo × số combo bán ra.
-- Trả về dòng sai: 0 dòng → PASS.
select c.order_line_id, c.component_product_id, c.qty_per_combo, l.quantity, c.component_quantity
from {{ source('silver', 'stg_nhanh__order_line_combo_items') }} c
join {{ source('silver', 'stg_nhanh__order_lines') }} l on l.order_line_id = c.order_line_id
where c.component_quantity <> c.qty_per_combo * l.quantity
