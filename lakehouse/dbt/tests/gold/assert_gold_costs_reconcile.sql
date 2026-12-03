-- Đối soát chi phí: giá vốn và phí sàn trong mart = tổng từ fact / int (đơn chốt);
-- chi phí quảng cáo Shopee trong mart = Σ chi phí ở Silver (các tháng có dữ liệu) = Σ mart_shopee_ads_monthly.
-- Trả về 1 dòng nếu lệch: 0 dòng → PASS.
with m as (
    select sum(cogs) as cogs, sum(platform_fee) as fee, sum(affiliate_fee) as aff,
           sum(case when ads_cost_source = 'shopee_ads_thuc_te' then ads_cost end) as shopee_ads
    from {{ ref('mart_revenue_profit_monthly') }}
),
f as (
    select sum(case when in_net_revenue then cost_amount end) as cogs,
           sum(case when in_net_revenue then platform_fee_amount end) as fee,
           sum(case when in_net_revenue then affiliate_fee_amount end) as aff
    from {{ ref('fct_orders') }}
),
a as (select sum(expense) as ads from {{ source('silver', 'stg_shopee__ads_campaign_daily') }}),
am as (select sum(expense) as ads from {{ ref('mart_shopee_ads_monthly') }})
select m.*, f.cogs as fct_cogs, f.fee as fct_fee, a.ads as silver_ads, am.ads as mart_ads
from m, f, a, am
where abs(m.cogs - f.cogs) > 1 or abs(m.fee - f.fee) > 1 or abs(m.aff - f.aff) > 1
   or abs(m.shopee_ads - a.ads) > 1 or abs(am.ads - a.ads) > 1
