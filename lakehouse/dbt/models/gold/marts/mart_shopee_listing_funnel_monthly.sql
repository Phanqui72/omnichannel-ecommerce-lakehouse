{#
  mart_shopee_listing_funnel_monthly — phễu bán hàng của từng listing Shopee theo tháng.
  hiển thị → click → giỏ hàng → đặt hàng → xác nhận. Tỷ lệ tính từ tổng tháng.
  Lưu ý: số khách (uv, buyers) cộng theo ngày nên là "lượt khách-ngày", không phải khách duy nhất trong tháng.
  Doanh số listing là số Shopee báo (không gồm quà, chưa trừ hủy); doanh thu kế toán xem mart_revenue_profit_monthly.
#}
with perf as (
    select
        p.shop_id,
        p.item_id,
        date_trunc('month', p.perf_date)               as report_month,
        max_by(p.item_name, p.perf_date)               as item_name,
        count(*)                                       as days_with_data,
        sum(p.product_card_impressions)                as impressions,
        sum(p.product_card_clicks)                     as clicks,
        sum(p.uv)                                      as visitor_days,
        sum(p.pv)                                      as page_views,
        sum(p.add_to_cart_units)                       as add_to_cart_units,
        sum(p.add_to_cart_buyers)                      as add_to_cart_buyers,
        sum(p.placed_units)                            as placed_units,
        sum(p.placed_buyers)                           as placed_buyers,
        sum(p.placed_orders)                           as placed_orders,
        sum(p.placed_sales)                            as placed_sales,
        sum(p.confirmed_units)                         as confirmed_units,
        sum(p.confirmed_sales)                         as confirmed_sales
    from {{ source('silver', 'stg_shopee__product_performance') }} p
    group by 1, 2, 3
),
shop as (
    select shop_code, shop_id from {{ ref('dim_shop') }}
),
listing_sku as (
    select shop_id, item_id, count(distinct product_id) as sku_count, min(sku_code) as main_sku_code
    from {{ source('silver', 'stg_manual__shopee_listing_map') }}
    group by 1, 2
)
select
    p.report_month,
    s.shop_code,
    p.item_id,
    p.item_name,
    l.main_sku_code,
    coalesce(l.sku_count, 0)                                                        as sku_count,
    p.days_with_data,
    p.impressions,
    p.clicks,
    p.visitor_days,
    p.page_views,
    p.add_to_cart_units,
    p.add_to_cart_buyers,
    p.placed_units,
    p.placed_buyers,
    p.placed_orders,
    cast(p.placed_sales as decimal(18, 2))                                          as placed_sales,
    p.confirmed_units,
    cast(p.confirmed_sales as decimal(18, 2))                                       as confirmed_sales,
    round(cast(p.clicks as double) / nullif(p.impressions, 0) * 100, 3)            as ctr_pct,
    round(cast(p.add_to_cart_buyers as double) / nullif(p.visitor_days, 0) * 100, 2) as add_to_cart_rate_pct,
    round(cast(p.placed_buyers as double) / nullif(p.visitor_days, 0) * 100, 2)    as conversion_rate_pct,
    round(cast(p.confirmed_units as double) / nullif(p.placed_units, 0) * 100, 2)  as confirm_rate_pct
from perf p
join shop s on s.shop_id = p.shop_id
left join listing_sku l on l.shop_id = p.shop_id and l.item_id = p.item_id
