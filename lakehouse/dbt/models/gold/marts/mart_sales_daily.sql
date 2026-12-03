{#
  mart_sales_daily — doanh số theo ngày × kênh (cho biểu đồ xu hướng, ngày đôi, cuối tuần).
  Gồm cả ngày không có đơn (từ dim_date) để biểu đồ không bị hụt ngày.
#}
with days as (
    select date_day, month_start, day_of_week, is_weekend, is_double_day
    from {{ ref('dim_date') }}
    where has_data
),
channels as (
    select channel_code from {{ ref('dim_channel') }}
    where channel_code in (select distinct channel_code from {{ ref('fct_orders') }})
),
orders as (
    select
        created_date,
        channel_code,
        count(*)                                                        as orders_total,
        count_if(in_placed_revenue)                                     as orders_placed,
        count_if(in_net_revenue)                                        as orders_net,
        count_if(status_group = 'huy')                                  as orders_cancelled,
        sum(case when in_placed_revenue then item_qty else 0 end)       as units_placed,
        sum(case when in_placed_revenue then revenue_amount else 0 end) as revenue_placed,
        sum(case when in_net_revenue then revenue_amount else 0 end)    as revenue_net,
        count_if(is_first_order)                                        as new_customers
    from {{ ref('fct_orders') }}
    group by 1, 2
)
select
    d.date_day,
    d.month_start,
    d.day_of_week,
    d.is_weekend,
    d.is_double_day,
    c.channel_code,
    coalesce(o.orders_total, 0)                                         as orders_total,
    coalesce(o.orders_placed, 0)                                        as orders_placed,
    coalesce(o.orders_net, 0)                                           as orders_net,
    coalesce(o.orders_cancelled, 0)                                     as orders_cancelled,
    coalesce(o.units_placed, 0)                                         as units_placed,
    cast(coalesce(o.revenue_placed, 0) as decimal(18, 2))               as revenue_placed,
    cast(coalesce(o.revenue_net, 0) as decimal(18, 2))                  as revenue_net,
    coalesce(o.new_customers, 0)                                        as new_customers,
    cast(coalesce(o.revenue_placed, 0) / nullif(o.orders_placed, 0) as decimal(18, 2)) as avg_order_value
from days d
cross join channels c
left join orders o on o.created_date = d.date_day and o.channel_code = c.channel_code
