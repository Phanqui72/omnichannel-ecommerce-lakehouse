-- Đầu đơn khớp chi tiết: line_count = số dòng, item_qty = tổng số lượng; đơn nào cũng có ít nhất 1 dòng.
-- Trả về đơn sai: 0 dòng → PASS.
with l as (
    select order_id, count(*) as n_lines, sum(quantity) as qty
    from {{ source('silver', 'stg_nhanh__order_lines') }}
    group by 1
)
select o.order_id, o.line_count, l.n_lines, o.item_qty, l.qty
from {{ source('silver', 'stg_nhanh__orders') }} o
left join l on l.order_id = o.order_id
where l.order_id is null
   or o.line_count <> l.n_lines
   or o.item_qty <> l.qty
