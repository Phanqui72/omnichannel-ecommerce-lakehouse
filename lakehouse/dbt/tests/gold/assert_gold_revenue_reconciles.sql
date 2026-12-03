-- Đối soát doanh thu qua các tầng Gold (đơn vị: đồng, lệch tối đa 1đ):
--   Σ int_order_lines_enriched (chốt) = Σ fct_order_lines (chốt) = Σ fct_orders (chốt) = Σ mart_revenue_profit_monthly
--   và tương tự cho doanh thu đặt hàng, so thêm với mart_sales_daily.
-- Trả về 1 dòng nếu lệch: 0 dòng → PASS.
with i as (
    select sum(case when in_net_revenue then revenue_amount end) as net,
           sum(case when in_placed_revenue then revenue_amount end) as placed
    from {{ ref('int_order_lines_enriched') }}
),
fl as (
    select sum(case when in_net_revenue then revenue_amount end) as net,
           sum(case when in_placed_revenue then revenue_amount end) as placed
    from {{ ref('fct_order_lines') }}
),
fo as (
    select sum(case when in_net_revenue then revenue_amount end) as net,
           sum(case when in_placed_revenue then revenue_amount end) as placed
    from {{ ref('fct_orders') }}
),
m as (
    select sum(revenue_net) as net, sum(revenue_placed) as placed from {{ ref('mart_revenue_profit_monthly') }}
),
d as (
    select sum(revenue_net) as net, sum(revenue_placed) as placed from {{ ref('mart_sales_daily') }}
)
select i.net as int_net, fl.net as fct_lines_net, fo.net as fct_orders_net, m.net as mart_net, d.net as daily_net,
       i.placed as int_placed, m.placed as mart_placed, d.placed as daily_placed
from i, fl, fo, m, d
where abs(i.net - fl.net) > 1 or abs(i.net - fo.net) > 1 or abs(i.net - m.net) > 1 or abs(i.net - d.net) > 1
   or abs(i.placed - fl.placed) > 1 or abs(i.placed - fo.placed) > 1 or abs(i.placed - m.placed) > 1 or abs(i.placed - d.placed) > 1
