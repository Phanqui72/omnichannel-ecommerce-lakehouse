-- fct_demand_daily phải khớp fct_order_lines: tổng doanh thu đặt, doanh thu thực nhận và SL nhu cầu của SKU thường
-- (không combo, không mã nội bộ). Lệch > 1 đồng / 0 cái là lỗi (vd mất ngày khi dựng khung SKU × ngày).
with d as (
    select sum(revenue_placed) as rp, sum(revenue_net) as rn, sum(demand_units) as du from {{ ref('fct_demand_daily') }}
),
l as (
    select
        sum(case when f.in_placed_revenue then f.revenue_amount else 0 end)                         as rp,
        sum(case when f.in_net_revenue then f.revenue_amount else 0 end)                            as rn,
        sum(case when f.status_group <> 'huy' and not f.is_deleted and not f.is_gift then f.quantity else 0 end) as du
    from {{ ref('fct_order_lines') }} f
    join {{ source('silver', 'stg_nhanh__products') }} p on p.product_id = f.product_id
    where not p.is_combo and not p.is_internal
)
select d.rp as demand_rp, l.rp as lines_rp, d.rn as demand_rn, l.rn as lines_rn, d.du as demand_units, l.du as lines_units
from d cross join l
where abs(d.rp - l.rp) > 1 or abs(d.rn - l.rn) > 1 or d.du <> l.du
