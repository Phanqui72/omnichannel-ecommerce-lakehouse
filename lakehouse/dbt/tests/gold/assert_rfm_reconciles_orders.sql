-- Tổng số đơn và doanh thu trong mart_customer_rfm phải khớp fct_orders (đơn tính doanh thu đặt, có khách).
with a as (select sum(orders) as orders, sum(revenue) as revenue from {{ ref('mart_customer_rfm') }}),
     b as (select count(*) as orders, sum(revenue_amount) as revenue from {{ ref('fct_orders') }}
           where in_placed_revenue and customer_key is not null)
select * from a cross join b
where a.orders <> b.orders or abs(a.revenue - b.revenue) > 1
