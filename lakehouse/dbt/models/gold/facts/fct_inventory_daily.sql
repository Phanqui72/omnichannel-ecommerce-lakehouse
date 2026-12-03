{#
  fct_inventory_daily — 1 dòng / ngày × SKU × kho (ảnh chụp tồn cuối ngày).
  stock_value = remain_qty × avg_cost (giá vốn bình quân tại ngày chụp).
  Gộp tồn theo nhóm kho / miền bằng dim_depot (is_sellable_stock, region).
#}
select
    i.snapshot_date,
    i.product_id,
    i.depot_id,
    d.depot_group,
    d.is_sellable_stock,
    d.region,
    i.available_qty,
    i.remain_qty,
    i.reserved_qty,
    i.shipping_qty,
    i.transferring_qty,
    i.damaged_qty,
    i.avg_cost,
    cast(i.remain_qty * i.avg_cost as decimal(18, 2))       as stock_value,
    i.is_negative_stock
from {{ source('silver', 'stg_nhanh__inventory') }} i
join {{ ref('dim_depot') }} d on d.depot_id = i.depot_id
