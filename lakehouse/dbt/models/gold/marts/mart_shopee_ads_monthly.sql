{#
  mart_shopee_ads_monthly — hiệu quả quảng cáo Shopee theo tháng × shop × loại quảng cáo.

  Mọi tỷ lệ tính TỪ TỔNG (không cộng / trung bình tỷ lệ từng ngày):
    ctr = clicks / impressions,  cpc = expense / clicks,
    roas (broad) = broad_gmv / expense,  acos = expense / broad_gmv,
    ads_to_revenue_pct = chi phí quảng cáo / doanh thu đặt hàng của shop trong tháng (từ fct_orders).
  is_partial_month: tháng đầu / cuối của KHOẢNG DỮ LIỆU QUẢNG CÁO CHUNG không đủ ngày
  (dữ liệu có từ 19/05/2026 — Shopee chỉ cho lấy lùi ~6 tháng — tới ngày dữ liệu mới nhất).
  Không xét theo ngày bắt đầu của từng loại quảng cáo: chiến dịch mới mở giữa tháng vẫn là tháng đủ dữ liệu.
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
        sum(a.direct_orders)                as direct_orders
    from {{ source('silver', 'stg_shopee__ads_campaign_daily') }} a
    group by 1, 2, 3
),
coverage as (
    select min(ads_date) as ads_start, max(ads_date) as ads_end
    from {{ source('silver', 'stg_shopee__ads_campaign_daily') }}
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
    (a.report_month = date_trunc('month', c.ads_start) and c.ads_start > a.report_month)
      or (a.report_month = date_trunc('month', c.ads_end)
          and c.ads_end < date_add('day', -1, date_add('month', 1, a.report_month)))  as is_partial_month,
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
cross join coverage c
join shop s on s.shop_id = a.shop_id
left join shop_revenue r on r.shop_code = s.shop_code and r.report_month = a.report_month
