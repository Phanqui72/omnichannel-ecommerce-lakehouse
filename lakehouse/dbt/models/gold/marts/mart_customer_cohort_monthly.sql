{#
  mart_customer_cohort_monthly — giữ chân khách theo nhóm tháng mua đầu (cohort), cho bảng nhiệt ở trang "Khách hàng".

  1 dòng / tháng mua đầu × kênh mua đầu × số tháng sau (0 = tháng mua đầu):
    cohort_customers = số khách của nhóm (mẫu số tỉ lệ giữ chân)
    active_customers = số khách của nhóm có ít nhất 1 đơn trong tháng đó (ở bất kỳ kênh nào)
    retention_pct    = active / cohort (tháng 0 luôn = 100%)
  Chỉ tính tới tháng của ngày dữ liệu cuối; tháng cuối chưa trọn → is_partial_month.
#}
with orders as (
    select customer_key, date_trunc('month', created_date) as order_month, revenue_amount
    from {{ ref('fct_orders') }}
    where in_placed_revenue and customer_key is not null
),
cust as (
    select customer_key, cohort_month, first_channel_code from {{ ref('mart_customer_rfm') }}
),
as_of as (
    select max(created_date) as as_of_date from {{ ref('fct_orders') }}
),
activity as (
    select
        c.cohort_month,
        c.first_channel_code,
        date_diff('month', c.cohort_month, o.order_month)    as months_since,
        count(distinct o.customer_key)                       as active_customers,
        sum(o.revenue_amount)                                as revenue
    from orders o
    join cust c on c.customer_key = o.customer_key
    group by 1, 2, 3
),
sizes as (
    select cohort_month, first_channel_code, count(*) as cohort_customers
    from cust group by 1, 2
)
select
    a.cohort_month,
    a.first_channel_code,
    a.months_since,
    date_add('month', a.months_since, a.cohort_month)                        as activity_month,
    s.cohort_customers,
    a.active_customers,
    round(100.0 * a.active_customers / s.cohort_customers, 2)                as retention_pct,
    a.revenue,
    date_add('month', a.months_since, a.cohort_month) = date_trunc('month', x.as_of_date) as is_partial_month
from activity a
join sizes s on s.cohort_month = a.cohort_month and s.first_channel_code = a.first_channel_code
cross join as_of x
