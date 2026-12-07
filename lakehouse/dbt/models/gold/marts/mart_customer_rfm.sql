{#
  mart_customer_rfm — 1 dòng / khách hàng: chỉ số RFM và phân khúc (trang "Khách hàng").

  Đơn được tính = đơn tính doanh thu đặt hàng (in_placed_revenue: chưa huỷ / hoàn / xoá), có customer_key.
  customer_key là mã băm (SHA-256) của khách từ Silver → không chứa SĐT / tên. Khi xuất cho Power BI chỉ
  giữ customer_no (số thứ tự), không xuất mã băm.

  RFM (mốc = ngày dữ liệu cuối):
    R recency   = số ngày từ đơn gần nhất tới mốc      → điểm 1–5 theo ngũ phân vị (gần = 5)
    F frequency = số đơn                               → điểm cố định 1 / 2 / 3 / 4–5 / 6+ đơn = 1..5
                  (ngũ phân vị không dùng được: ~85% khách chỉ có 1 đơn)
    M monetary  = tổng doanh thu đặt                   → điểm 1–5 theo ngũ phân vị
  Phân khúc theo R và F (bảng chuẩn RFM rút gọn, xem docs/GHI_CHU_BAO_CAO.md):
    vip (R≥4, F≥4) · trung_thanh (R≥3, F≥3) · tiem_nang (R≥4, F=2) · moi (R≥4, F=1)
    can_cham_soc (R=3, F≤2) · nguy_co_mat (R≤2, F≥3) · ngu_dong (R=2, F≤2) · da_mat (R=1, F≤2)
#}
with orders as (
    select customer_key, order_id, created_date, channel_code, shop_code, revenue_amount, gross_profit
    from {{ ref('fct_orders') }}
    where in_placed_revenue and customer_key is not null
),
as_of as (
    select max(created_date) as as_of_date from {{ ref('fct_orders') }}
),
cust as (
    select
        customer_key,
        min(created_date)                                    as first_order_date,
        max(created_date)                                    as last_order_date,
        min_by(channel_code, created_date)                   as first_channel_code,
        min_by(shop_code, created_date)                      as first_shop_code,
        count(distinct channel_code)                         as channel_count,
        count(*)                                             as orders,
        sum(revenue_amount)                                  as revenue,
        sum(gross_profit)                                    as gross_profit
    from orders
    group by customer_key
),
scored as (
    select
        c.*,
        date_diff('day', c.last_order_date, a.as_of_date)    as recency_days,
        6 - ntile(5) over (order by c.last_order_date desc, c.customer_key)  as r_score_raw,
        ntile(5) over (order by c.revenue, c.customer_key)   as m_score,
        case when c.orders >= 6 then 5 when c.orders >= 4 then 4 else c.orders end as f_score
    from cust c cross join as_of a
)
select
    row_number() over (order by first_order_date, customer_key)  as customer_no,
    customer_key,
    first_order_date,
    last_order_date,
    date_trunc('month', first_order_date)                         as cohort_month,
    first_channel_code,
    first_shop_code,
    channel_count,
    channel_count > 1                                             as is_multi_channel,
    orders,
    orders > 1                                                    as is_repeat,
    revenue,
    gross_profit,
    revenue / orders                                              as avg_order_value,
    recency_days,
    r_score_raw                                                   as r_score,
    f_score,
    m_score,
    cast(r_score_raw as varchar) || cast(f_score as varchar) || cast(m_score as varchar) as rfm_code,
    case
        when r_score_raw >= 4 and f_score >= 4 then 'vip'
        when r_score_raw >= 3 and f_score >= 3 then 'trung_thanh'
        when r_score_raw <= 2 and f_score >= 3 then 'nguy_co_mat'
        when r_score_raw >= 4 and f_score = 2  then 'tiem_nang'
        when r_score_raw >= 4 and f_score = 1  then 'moi'
        when r_score_raw = 3                   then 'can_cham_soc'
        when r_score_raw = 2                   then 'ngu_dong'
        else 'da_mat'
    end                                                           as segment
from scored
