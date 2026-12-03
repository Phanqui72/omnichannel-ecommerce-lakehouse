{#
  mart_shopee_ads_monthly — hiệu quả quảng cáo Shopee theo tháng × shop × loại quảng cáo.

  Mọi tỷ lệ tính TỪ TỔNG (không cộng / trung bình tỷ lệ từng ngày):
    ctr = clicks / impressions,  cpc = expense / clicks,
    roas (broad) = broad_gmv / expense,  acos = expense / broad_gmv,
    ads_to_revenue_pct = chi phí quảng cáo / doanh thu đặt hàng của shop trong tháng (từ fct_orders).
  Dữ liệu quảng cáo có từ 19/05/2026 (Shopee chỉ cho lấy lùi ~6 tháng) → tháng 05/2026 không đủ tháng.
#}
with ads as (
    select
        a.shop_id,
        date_trunc('month', a.ads_date)     as report_month,
        a.ad_type,
        count(distinct a.campaign_id)       as campaigns,
        sum(a.impressions)                  as impressions,
        sum(a.clicks)                       as clicks,
        sum(a.expense)                      as expense,
        sum(a.broad_gmv)                    as broad_gmv,
        sum(a.broad_orders)                 as broad_orders,
        sum(a.direct_gmv)                   as direct_gmv,
        sum(a.direct_orders)                as direct_orders,
        min(a.ads_date)                     as first_ads_date
    from {{ source('silver', 'stg_shopee__ads_campaign_daily') }} a
    group by 1, 2, 3
),
shop as (
    select shop_code, shop_id, shop_name from {{ ref('dim_shop') }}
),
shop_revenue as (
    select shop_code, report_month, sum(case when in_placed_revenue then revenue_amount else 0 end) as revenue_placed
    from {{ ref('fct_orders') }}
    where channel_code = 'shopee'
    group by 1, 2
)
select
    a.report_month,
    s.shop_code,
    s.shop_name,
    a.ad_type,
    a.first_ads_date > a.report_month                                               as is_partial_month,
    a.campaigns,
    a.impressions,
    a.clicks,
    cast(a.expense as decimal(18, 2))                                               as expense,
    cast(a.broad_gmv as decimal(18, 2))                                             as broad_gmv,
    a.broad_orders,
    cast(a.direct_gmv as decimal(18, 2))                                            as direct_gmv,
    a.direct_orders,
    round(cast(a.clicks as double) / nullif(a.impressions, 0) * 100, 3)            as ctr_pct,
    round(cast(a.expense as double) / nullif(a.clicks, 0), 0)                       as cpc,
    round(cast(a.broad_gmv as double) / nullif(cast(a.expense as double), 0), 2)   as roas,
    round(cast(a.expense as double) / nullif(cast(a.broad_gmv as double), 0) * 100, 2) as acos_pct,
    cast(r.revenue_placed as decimal(18, 2))                                        as shop_revenue_placed,
    round(cast(a.expense as double) / nullif(cast(r.revenue_placed as double), 0) * 100, 2) as ads_to_revenue_pct
from ads a
join shop s on s.shop_id = a.shop_id
left join shop_revenue r on r.shop_code = s.shop_code and r.report_month = a.report_month
