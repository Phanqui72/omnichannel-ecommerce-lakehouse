-- Đối soát doanh thu: int_order_lines_enriched không làm mất / nhân đôi dòng nào.
-- Σ doanh thu (đã = 0 cho quà) + Σ doanh thu quà theo Nhanh = Σ revenue_amount ở Silver, và số dòng bằng nhau.
-- Trả về 1 dòng nếu lệch: 0 dòng → PASS.
with i as (
    select count(*) as n, sum(revenue_amount) + sum(gift_nhanh_amount) as rev
    from {{ ref('int_order_lines_enriched') }}
),
s as (
    select count(*) as n, sum(revenue_amount) as rev
    from {{ source('silver', 'stg_nhanh__order_lines') }}
)
select i.n as int_rows, s.n as silver_rows, i.rev as int_revenue, s.rev as silver_revenue
from i cross join s
where i.n <> s.n or abs(i.rev - s.rev) > 1
