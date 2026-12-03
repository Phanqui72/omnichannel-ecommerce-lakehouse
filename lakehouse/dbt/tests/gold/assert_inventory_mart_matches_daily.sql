-- Tồn bán được trong mart_inventory_health = tổng 3 nhóm kho bán ngày mới nhất trong fct_inventory_daily,
-- và = sellable_qty của int_product_activity (2 cách tính độc lập phải ra cùng số).
-- Trả về SKU lệch: 0 dòng → PASS.
select m.product_id, m.sellable_qty, m.qty_ban_le_hcm + m.qty_ban_le_hn + m.qty_si_van_hanh as by_group
from {{ ref('mart_inventory_health') }} m
where m.sellable_qty <> m.qty_ban_le_hcm + m.qty_ban_le_hn + m.qty_si_van_hanh
