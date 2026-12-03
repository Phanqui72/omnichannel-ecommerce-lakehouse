-- Đối soát tồn kho: tồn cuối ("Tồn", remain_qty) của ngày chụp mới nhất
-- = Σ signed_quantity của các dòng phiếu CHƯA xoá đến hết ngày đó, từng kho × SP.
-- Giống bước kiểm tra cuối của jobs/silver_inventory.py, chạy lại ở dbt để chặn trước khi tính Gold.
-- Trả về ô (kho × SP) lệch: 0 dòng → PASS.
with last_day as (
    select max(snapshot_date) as d from {{ source('silver', 'stg_nhanh__inventory') }}
),
snap as (
    select depot_id, product_id, remain_qty
    from {{ source('silver', 'stg_nhanh__inventory') }}
    where snapshot_date = (select d from last_day)
),
net as (
    select depot_id, product_id, sum(signed_quantity) as net_qty
    from {{ source('silver', 'stg_nhanh__inventory_bills') }}
    where not is_deleted
      and bill_date <= (select d from last_day)
    group by 1, 2
)
select coalesce(s.depot_id, n.depot_id) as depot_id,
       coalesce(s.product_id, n.product_id) as product_id,
       coalesce(s.remain_qty, 0) as remain_qty,
       coalesce(n.net_qty, 0) as net_qty
from snap s
full join net n on n.depot_id = s.depot_id and n.product_id = s.product_id
where coalesce(s.remain_qty, 0) <> coalesce(n.net_qty, 0)
