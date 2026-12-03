{#
  fct_orders — 1 dòng / đơn hàng: doanh thu, giá vốn, phí sàn, cờ trạng thái, khách mới / cũ.

  Phí sàn và affiliate lấy từ int_order_platform_fee (Shopee: Nhanh; TikTok: giả định; Admin: 0).
  is_first_order: đơn đầu tiên của khách (theo customer_key, tính trên các đơn tính doanh thu đặt hàng)
  → phân tích khách mới / khách quay lại.
#}
with lines as (
    select * from {{ ref('int_order_lines_enriched') }}
),
fee as (
    select order_id, platform_fee_amount, affiliate_fee_amount, is_fee_assumed
    from {{ ref('int_order_platform_fee') }}
),
orders as (
    select
        order_id,
        min(created_at)                                         as created_at,
        min(created_date)                                       as created_date,
        min(report_month)                                       as report_month,
        min(sale_channel_id)                                    as sale_channel_id,
        min(channel_code)                                       as channel_code,
        min(case when channel_code = 'admin' and is_wholesale then 'si_van_hanh' else shop_code end) as shop_code,
        min(depot_id)                                           as depot_id,
        min(status_code)                                        as status_code,
        min(status_name)                                        as status_name,
        min(status_group)                                       as status_group,
        bool_and(in_placed_revenue)                             as in_placed_revenue,
        bool_and(in_net_revenue)                                as in_net_revenue,
        bool_and(is_deleted)                                    as is_deleted,
        bool_and(is_wholesale)                                  as is_wholesale,
        bool_and(is_stuck)                                      as is_stuck,
        bool_and(has_partial_return)                            as has_partial_return,
        min(customer_key)                                       as customer_key,
        count(*)                                                as line_count,
        sum(quantity)                                           as item_qty,
        count_if(is_gift)                                       as gift_line_count,
        sum(revenue_amount)                                     as revenue_amount,
        sum(gift_nhanh_amount)                                  as gift_nhanh_amount,
        sum(cost_amount)                                        as cost_amount
    from lines
    group by order_id
)
select
    o.*,
    o.revenue_amount - o.cost_amount                                            as gross_profit,
    coalesce(f.platform_fee_amount, cast(0 as decimal(18, 2)))                  as platform_fee_amount,
    coalesce(f.affiliate_fee_amount, cast(0 as decimal(18, 2)))                 as affiliate_fee_amount,
    coalesce(f.is_fee_assumed, false)                                           as is_fee_assumed,
    -- đơn đầu tiên của khách trong số các đơn tính doanh thu đặt hàng (đơn hủy / hoàn không tính là đã mua)
    case when o.in_placed_revenue
         then row_number() over (partition by o.customer_key, o.in_placed_revenue order by o.created_at, o.order_id) = 1
         else false end                                                         as is_first_order
from orders o
left join fee f on f.order_id = o.order_id
