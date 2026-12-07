{#
  mart_product_lifecycle_monthly — vòng đời từng SKU thường theo tháng, từ tháng có hoạt động đầu tiên tới hiện tại
  (Power BI trang 10: SKU đã lên / xuống thế nào từ lúc lên sàn).

  Tốc độ so sánh bằng "SL nhu cầu / ngày" (tháng hiện tại chưa hết nên không so tổng tháng).
  growth_3m_pct = tốc độ 3 tháng gần nhất (gồm tháng này) so với 3 tháng liền trước.
  lifecycle_stage (xét theo thứ tự):
    chua_ban     chưa có đơn nào tính tới tháng này
    gioi_thieu   ≤ 2 tháng kể từ tháng bán đầu tiên
    ngung_ban    3 tháng gần nhất không bán được cái nào
    tang_truong  growth_3m_pct ≥ +20%
    suy_giam     growth_3m_pct ≤ −20%
    bao_hoa      còn lại (dao động trong ±20%)
  Quảng cáo: chi phí quảng cáo sản phẩm Shopee của các listing có SKU này là SKU chính (dim_shopee_item).
  Đánh giá: theo product_id của fct_reviews.
#}
with d as (
    select * from {{ ref('fct_demand_daily') }}
),
as_of as (
    select max(data_as_of) as data_as_of from {{ ref('int_order_lines_enriched') }}
),
monthly as (
    select
        product_id,
        date_trunc('month', date_day)                       as report_month,
        count(*)                                            as days_in_data,
        sum(demand_units)                                   as demand_units,
        sum(demand_units_via_combo)                         as demand_units_via_combo,
        sum(placed_units)                                   as placed_units,
        sum(net_units)                                      as net_units,
        sum(cancelled_units)                                as cancelled_units,
        sum(returned_units)                                 as returned_units,
        sum(demand_orders)                                  as demand_orders,
        sum(revenue_placed)                                 as revenue_placed,
        sum(revenue_net)                                    as revenue_net,
        sum(gross_profit_net)                               as gross_profit_net,
        count_if(is_stockout)                               as stockout_days,
        max_by(sellable_qty, date_day)                      as end_sellable_qty,
        avg(retail_price)                                   as avg_retail_price
    from d
    group by 1, 2
),
reviews as (
    select product_id, date_trunc('month', review_date) as report_month,
           count(*) as reviews, count_if(is_bad) as bad_reviews, avg(rating_star) as avg_star
    from {{ ref('fct_reviews') }}
    where product_id is not null
    group by 1, 2
),
ads as (
    select product_id, date_trunc('month', ads_date) as report_month,
           sum(expense) as ads_expense, sum(broad_gmv) as ads_gmv
    from {{ ref('fct_shopee_ads_daily') }}
    where product_id is not null
    group by 1, 2
),
first_sale as (
    select product_id, min(report_month) as first_sale_month from monthly where demand_units > 0 group by 1
),
rates as (
    select
        m.*,
        fs.first_sale_month,
        cast(sum(m.demand_units) over w3 as double) / sum(m.days_in_data) over w3                       as rate_3m,
        cast(sum(m.demand_units) over wp3 as double) / nullif(sum(m.days_in_data) over wp3, 0)        as rate_prev_3m,
        sum(m.demand_units) over w3                                                          as units_3m,
        sum(m.demand_units) over (partition by m.product_id order by m.report_month
                                  rows between unbounded preceding and current row)          as cumulative_units,
        sum(m.revenue_net) over (partition by m.product_id order by m.report_month
                                 rows between unbounded preceding and current row)           as cumulative_revenue_net
    from monthly m
    left join first_sale fs on fs.product_id = m.product_id
    window w3  as (partition by m.product_id order by m.report_month rows between 2 preceding and current row),
           wp3 as (partition by m.product_id order by m.report_month rows between 5 preceding and 3 preceding)
),
staged as (
    select
        r.*,
        case when r.first_sale_month is not null and r.report_month >= r.first_sale_month
             then date_diff('month', r.first_sale_month, r.report_month) + 1 end              as month_on_market,
        case when r.rate_prev_3m > 0 then round((r.rate_3m - r.rate_prev_3m) / r.rate_prev_3m * 100, 1) end
                                                                                              as growth_3m_pct
    from rates r
)
select
    s.product_id,
    s.report_month,
    s.report_month = date_trunc('month', a.data_as_of)
      and a.data_as_of < date_add('day', -1, date_add('month', 1, s.report_month))           as is_partial_month,
    s.days_in_data,
    s.month_on_market,
    s.demand_units,
    s.demand_units_via_combo,
    s.placed_units,
    s.net_units,
    s.cancelled_units,
    s.returned_units,
    s.demand_orders,
    cast(s.revenue_placed as decimal(18, 2))                                                 as revenue_placed,
    cast(s.revenue_net as decimal(18, 2))                                                    as revenue_net,
    cast(s.gross_profit_net as decimal(18, 2))                                               as gross_profit_net,
    round(cast(s.demand_units as double) / s.days_in_data, 2)                               as demand_per_day,
    round(s.rate_3m, 2)                                                                      as demand_per_day_3m,
    s.growth_3m_pct,
    s.stockout_days,
    s.end_sellable_qty,
    round(s.avg_retail_price, 0)                                                             as avg_retail_price,
    s.cumulative_units,
    cast(s.cumulative_revenue_net as decimal(18, 2))                                         as cumulative_revenue_net,
    coalesce(rv.reviews, 0)                                                                  as reviews,
    coalesce(rv.bad_reviews, 0)                                                              as bad_reviews,
    round(rv.avg_star, 2)                                                                    as avg_star,
    cast(coalesce(ad.ads_expense, 0) as decimal(18, 2))                                      as ads_expense,
    cast(coalesce(ad.ads_gmv, 0) as decimal(18, 2))                                          as ads_gmv,
    case
        when s.first_sale_month is null or s.report_month < s.first_sale_month                    then 'chua_ban'
        when s.report_month >= s.first_sale_month
             and date_diff('month', s.first_sale_month, s.report_month) < 2                     then 'gioi_thieu'
        when date_diff('month', s.first_sale_month, s.report_month) >= 2 and s.units_3m = 0    then 'ngung_ban'
        when date_diff('month', s.first_sale_month, s.report_month) >= 2 and s.units_3m > 0
             and s.growth_3m_pct >= 20                                                          then 'tang_truong'
        when date_diff('month', s.first_sale_month, s.report_month) >= 2 and s.units_3m > 0
             and s.growth_3m_pct <= -20                                                         then 'suy_giam'
        else 'bao_hoa'
    end                                                                                      as lifecycle_stage
from staged s
cross join as_of a
left join reviews rv on rv.product_id = s.product_id and rv.report_month = s.report_month
left join ads ad     on ad.product_id = s.product_id and ad.report_month = s.report_month
