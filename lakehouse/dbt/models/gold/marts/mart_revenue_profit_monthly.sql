{#
  mart_revenue_profit_monthly — Báo cáo P1: doanh thu → lợi nhuận theo tháng × kênh × shop.

  Doanh thu dùng để tính lợi nhuận = DOANH THU CHỐT (đơn Thành công, không xoá; quà = 0).
  Doanh thu đặt hàng (trừ hủy, hoàn) đi kèm để xem nhanh tháng chưa chốt (is_month_closed = false).

  Thác lợi nhuận (đều tính trên đơn thuộc doanh thu chốt):
    revenue_net
    − cogs                  giá vốn bình quân × SL (kể cả giá vốn quà tặng — quà không có doanh thu nhưng vẫn tốn hàng)
    = gross_profit
    − platform_fee          Shopee: Nhanh (thực tế); TikTok: 24% + 2.550đ/đơn (GIẢ ĐỊNH)
    − affiliate_fee         TikTok 7,5% (GIẢ ĐỊNH)
    − ads_cost              Shopee: dữ liệu quảng cáo thật (từ 19/05/2026; tháng trước đó = chưa có dữ liệu → để NULL);
                            TikTok: 17% doanh thu (GIẢ ĐỊNH); Admin: 0
    − other_cost            5% doanh thu (GIẢ ĐỊNH)
    = contribution_profit   (ads NULL được tính là 0, xem cờ ads_data_available)
  Chi phí quảng cáo Shopee phân theo shop theo NGÀY QUẢNG CÁO (không theo ngày đơn).
#}
with orders as (
    select * from {{ ref('fct_orders') }}
),
months as (
    select distinct month_start, is_month_closed, month_close_date from {{ ref('dim_date') }}
),
assumptions as (
    select channel_code, cost_type, rate_pct, valid_from, coalesce(valid_to, date '9999-12-31') as valid_to
    from {{ ref('seed_cost_assumptions') }}
    where cost_type in ('ads', 'other_cost')
),
shop as (
    select shop_code, shop_id from {{ ref('dim_shop') }}
),
shopee_ads as (
    select s.shop_code, date_trunc('month', a.ads_date) as report_month, sum(a.expense) as ads_expense
    from {{ source('silver', 'stg_shopee__ads_campaign_daily') }} a
    join shop s on s.shop_id = a.shop_id
    group by 1, 2
),
ads_coverage as (
    select min(ads_date) as ads_start from {{ source('silver', 'stg_shopee__ads_campaign_daily') }}
),

agg as (
    select
        report_month,
        channel_code,
        shop_code,
        count_if(in_placed_revenue)                                             as orders_placed,
        count_if(in_net_revenue)                                                as orders_net,
        count_if(status_group = 'huy')                                          as orders_cancelled,
        count_if(status_group = 'hoan')                                         as orders_returned,
        count(*)                                                                as orders_total,
        sum(case when in_placed_revenue then revenue_amount else 0 end)         as revenue_placed,
        sum(case when in_net_revenue then revenue_amount else 0 end)            as revenue_net,
        sum(case when in_net_revenue then item_qty else 0 end)                  as units_net,
        sum(case when in_net_revenue then gift_nhanh_amount else 0 end)         as gift_nhanh_amount,
        sum(case when in_net_revenue then cost_amount else 0 end)               as cogs,
        sum(case when in_net_revenue then platform_fee_amount else 0 end)       as platform_fee,
        sum(case when in_net_revenue then affiliate_fee_amount else 0 end)      as affiliate_fee,
        bool_or(is_fee_assumed)                                                 as is_fee_assumed,
        count_if(in_net_revenue and is_first_order)                             as new_customers_net
    from orders
    group by 1, 2, 3
),

costed as (
    select
        a.*,
        m.is_month_closed,
        m.month_close_date,
        case
            when a.channel_code = 'shopee' and a.report_month >= date_trunc('month', (select ads_start from ads_coverage))
                then coalesce(sa.ads_expense, 0)
            when a.channel_code = 'shopee' then null                                   -- chưa có dữ liệu quảng cáo
            when ads.rate_pct is not null then a.revenue_net * ads.rate_pct / 100      -- giả định (TikTok)
            else 0
        end                                                                            as ads_cost,
        case
            when a.channel_code = 'shopee' and a.report_month >= date_trunc('month', (select ads_start from ads_coverage))
                then 'shopee_ads_thuc_te'
            when a.channel_code = 'shopee' then 'chua_co_du_lieu'
            when ads.rate_pct is not null then 'gia_dinh'
            else 'khong_co'
        end                                                                            as ads_cost_source,
        a.revenue_net * coalesce(oc.rate_pct, 0) / 100                                 as other_cost
    from agg a
    join months m on m.month_start = a.report_month
    left join shopee_ads sa  on sa.shop_code = a.shop_code and sa.report_month = a.report_month
    left join assumptions ads on ads.cost_type = 'ads' and ads.channel_code = a.channel_code
                             and a.report_month >= ads.valid_from and a.report_month < ads.valid_to
    left join assumptions oc  on oc.cost_type = 'other_cost' and oc.channel_code = 'all'
                             and a.report_month >= oc.valid_from and a.report_month < oc.valid_to
),

-- làm tròn từng khoản về đồng xu (2 chữ số) TRƯỚC, rồi mới trừ → lợi nhuận đúng bằng phép trừ các cột hiển thị
rounded as (
    select
        report_month, is_month_closed, month_close_date, channel_code, shop_code,
        orders_total, orders_placed, orders_net, orders_cancelled, orders_returned, new_customers_net, units_net,
        cast(revenue_placed as decimal(18, 2))     as revenue_placed,
        cast(revenue_net as decimal(18, 2))        as revenue_net,
        cast(gift_nhanh_amount as decimal(18, 2))  as gift_nhanh_amount,
        cast(cogs as decimal(18, 2))               as cogs,
        cast(platform_fee as decimal(18, 2))       as platform_fee,
        cast(affiliate_fee as decimal(18, 2))      as affiliate_fee,
        cast(ads_cost as decimal(18, 2))           as ads_cost,
        ads_cost_source,
        cast(other_cost as decimal(18, 2))         as other_cost,
        is_fee_assumed
    from costed
)

select
    report_month,
    is_month_closed,
    month_close_date,
    channel_code,
    shop_code,
    orders_total,
    orders_placed,
    orders_net,
    orders_cancelled,
    orders_returned,
    new_customers_net,
    units_net,
    revenue_placed,
    revenue_net,
    gift_nhanh_amount,
    cogs,
    revenue_net - cogs                                                                 as gross_profit,
    platform_fee,
    affiliate_fee,
    ads_cost,
    ads_cost_source,
    ads_cost is not null                                                               as ads_data_available,
    other_cost,
    revenue_net - cogs - platform_fee - affiliate_fee - coalesce(ads_cost, 0) - other_cost
                                                                                       as contribution_profit,
    round(cast(revenue_net - cogs as double) / nullif(cast(revenue_net as double), 0) * 100, 2)  as gross_margin_pct,
    round(cast(revenue_net - cogs - platform_fee - affiliate_fee - coalesce(ads_cost, 0) - other_cost as double)
          / nullif(cast(revenue_net as double), 0) * 100, 2)                           as contribution_margin_pct,
    round(cast(orders_cancelled as double) / nullif(orders_total, 0) * 100, 2)         as cancel_rate_pct,
    round(cast(orders_returned as double) / nullif(orders_total, 0) * 100, 2)          as return_rate_pct,
    is_fee_assumed or ads_cost_source = 'gia_dinh' or other_cost > 0                   as has_assumed_cost
from rounded
