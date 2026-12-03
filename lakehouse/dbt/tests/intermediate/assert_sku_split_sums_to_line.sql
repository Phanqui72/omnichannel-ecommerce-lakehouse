-- Tách combo không làm lệch tiền: với mỗi dòng đơn, Σ doanh thu / giá vốn các SKU con = doanh thu / giá vốn của dòng,
-- và Σ tỷ lệ chia = 1. Đây là test quan trọng nhất của bước tách combo.
-- Trả về dòng đơn lệch: 0 dòng → PASS.
with s as (
    select order_line_id,
           sum(revenue_amount) as revenue, sum(cost_amount) as cost, sum(revenue_share) as share
    from {{ ref('int_order_line_sku_split') }}
    group by 1
)
select e.order_line_id, e.revenue_amount, s.revenue, e.cost_amount, s.cost, s.share
from {{ ref('int_order_lines_enriched') }} e
left join s on s.order_line_id = e.order_line_id
where s.order_line_id is null
   or s.revenue <> e.revenue_amount
   or s.cost <> e.cost_amount
   or abs(s.share - 1) > 1e-9
