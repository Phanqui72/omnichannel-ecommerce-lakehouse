{{ config(tags=['forecast']) }}
{#
  mart_product_scorecard — 1 dòng / SKU thường: hiệu quả 90 ngày gần nhất + vòng đời + tồn kho dự phóng (theo mô hình
  học máy) → ĐỀ XUẤT nhập thêm / duy trì / theo dõi / ngừng bán (Power BI trang 10).

  So sánh 90 ngày gần nhất với 90 ngày liền trước (growth_90d_pct, theo SL nhu cầu).
  Biên lãi gộp ước tính = lãi gộp / doanh thu thực nhận (giá vốn thiếu được giả định 25% — xem seed_cost_assumptions).
  recommendation (xét theo thứ tự, mỗi nhánh loại trừ các nhánh trước):
    xa_hang     hàng chết (còn tồn, ≥ 45 ngày không bán) hoặc đã ngừng kinh doanh mà kho vẫn còn → xả / thanh lý
    da_ngung    đã ngừng kinh doanh, hết tồn (không cần làm gì)
    qua_tang    SKU quà tặng (không xét)
    ngung_ban   đang suy giảm mà tồn đủ bán > 120 ngày, HOẶC bị chê nhiều (≥ 10 đánh giá / 90 ngày và ≥ 20% là 1–3 sao)
    nhap_them   đang giới thiệu / tăng trưởng / bão hoà VÀ tồn sắp không đủ (hết hàng, đặt ngay, sắp đặt)
    theo_doi    đang suy giảm, hoặc bị chê 10–20%, hoặc tồn nhiều
    duy_tri     còn lại
  reasons: các lý do dẫn tới đề xuất (để người xem kiểm chứng, không phải "hộp đen").
#}
with as_of as (
    select max(date_day) as d from {{ ref('fct_demand_daily') }}
),
p as (
    select * from {{ ref('dim_product_current') }}
    where not is_combo and not is_internal
),
perf as (
    select
        f.product_id,
        sum(case when f.date_day > a.d - interval '90' day then f.demand_units else 0 end)                  as demand_90d,
        sum(case when f.date_day <= a.d - interval '90' day and f.date_day > a.d - interval '180' day
                 then f.demand_units else 0 end)                                                           as demand_prev_90d,
        sum(case when f.date_day > a.d - interval '90' day then f.revenue_net else 0 end)                   as revenue_net_90d,
        sum(case when f.date_day > a.d - interval '90' day then f.gross_profit_net else 0 end)              as gross_profit_90d,
        sum(case when f.date_day > a.d - interval '90' day then f.returned_units else 0 end)                as returned_units_90d,
        sum(case when f.date_day > a.d - interval '90' day then f.placed_units + f.returned_units else 0 end) as shipped_units_90d,
        count_if(f.date_day > a.d - interval '90' day and f.is_stockout)                                   as stockout_days_90d
    from {{ ref('fct_demand_daily') }} f
    cross join as_of a
    group by 1
),
rev as (
    select r.product_id, count(*) as reviews_90d, count_if(r.is_bad) as bad_reviews_90d, avg(r.rating_star) as avg_star_90d
    from {{ ref('fct_reviews') }} r
    cross join as_of a
    where r.review_date > a.d - interval '90' day and r.product_id is not null
    group by 1
),
ads as (
    select x.product_id, sum(x.expense) as ads_expense_90d, sum(x.broad_gmv) as ads_gmv_90d
    from {{ ref('fct_shopee_ads_daily') }} x
    cross join as_of a
    where x.ads_date > a.d - interval '90' day and x.product_id is not null
    group by 1
),
stage as (
    select product_id, max_by(lifecycle_stage, report_month) as lifecycle_stage,
           max_by(month_on_market, report_month) as month_on_market
    from {{ ref('mart_product_lifecycle_monthly') }}
    group by 1
),
proj as (
    select * from {{ ref('mart_inventory_projection') }} where method = 'ml_gbm'
),
base as (
    select
        p.product_id, p.sku_code, p.product_name, p.product_label, p.category_name, p.is_active, p.is_gift_sku,
        p.activity_status, p.launch_status, p.first_sold_date, p.last_sold_date,
        coalesce(st.lifecycle_stage, 'chua_ban')                                                    as lifecycle_stage,
        st.month_on_market,
        coalesce(pf.demand_90d, 0)                                                                  as demand_90d,
        coalesce(pf.demand_prev_90d, 0)                                                             as demand_prev_90d,
        case when pf.demand_prev_90d > 0
             then round(cast(pf.demand_90d - pf.demand_prev_90d as double) / pf.demand_prev_90d * 100, 1) end
                                                                                                    as growth_90d_pct,
        cast(coalesce(pf.revenue_net_90d, 0) as decimal(18, 2))                                    as revenue_net_90d,
        cast(coalesce(pf.gross_profit_90d, 0) as decimal(18, 2))                                   as gross_profit_90d,
        case when pf.revenue_net_90d > 0
             then round(cast(pf.gross_profit_90d / pf.revenue_net_90d * 100 as double), 1) end      as gross_margin_90d_pct,
        case when pf.shipped_units_90d > 0
             then round(cast(pf.returned_units_90d as double) / pf.shipped_units_90d * 100, 1) end  as return_rate_90d_pct,
        coalesce(pf.stockout_days_90d, 0)                                                           as stockout_days_90d,
        coalesce(rv.reviews_90d, 0)                                                                 as reviews_90d,
        case when rv.reviews_90d > 0
             then round(cast(rv.bad_reviews_90d as double) / rv.reviews_90d * 100, 1) end           as bad_review_90d_pct,
        round(rv.avg_star_90d, 2)                                                                   as avg_star_90d,
        cast(coalesce(ad.ads_expense_90d, 0) as decimal(18, 2))                                    as ads_expense_90d,
        case when ad.ads_expense_90d > 0 then round(cast(ad.ads_gmv_90d / ad.ads_expense_90d as double), 2) end
                                                                                                    as roas_90d,
        pj.stock_now,
        pj.avg_daily_demand                                                                         as forecast_daily_ml,
        pj.days_left                                                                                as days_left_ml,
        pj.stockout_date                                                                            as stockout_date_ml,
        pj.alert                                                                                    as stock_alert,
        pj.suggest_order_qty,
        pj.lead_time_days
    from p
    left join perf pf  on pf.product_id = p.product_id
    left join rev rv   on rv.product_id = p.product_id
    left join ads ad   on ad.product_id = p.product_id
    left join stage st on st.product_id = p.product_id
    left join proj pj  on pj.product_id = p.product_id
),
flags as (
    select
        *,
        coalesce(activity_status in ('hang_chet', 'ngung_con_ton'), false)                          as f_dead,
        lifecycle_stage in ('suy_giam', 'ngung_ban') and coalesce(days_left_ml, 0) > 120            as f_decline_overstock,
        reviews_90d >= 10 and coalesce(bad_review_90d_pct, 0) >= 20                                as f_bad_reviews,
        lifecycle_stage in ('gioi_thieu', 'tang_truong', 'bao_hoa')                                as f_healthy_stage,
        coalesce(stock_alert in ('het_hang', 'dat_hang_ngay', 'sap_dat_hang'), false)               as f_need_stock,
        lifecycle_stage = 'suy_giam'                                                                as f_declining,
        reviews_90d >= 10 and coalesce(bad_review_90d_pct, 0) >= 10                                as f_some_bad_reviews,
        coalesce(stock_alert = 'ton_nhieu', false)                                                  as f_overstock
    from base
)
select
    product_id, sku_code, product_name, product_label, category_name, is_active, is_gift_sku, activity_status,
    launch_status, first_sold_date, last_sold_date, lifecycle_stage, month_on_market,
    demand_90d, demand_prev_90d, growth_90d_pct, revenue_net_90d, gross_profit_90d, gross_margin_90d_pct,
    return_rate_90d_pct, stockout_days_90d, reviews_90d, bad_review_90d_pct, avg_star_90d, ads_expense_90d, roas_90d,
    stock_now, forecast_daily_ml, days_left_ml, stockout_date_ml, stock_alert, suggest_order_qty, lead_time_days,
    case
        when not is_active and f_dead                                                               then 'xa_hang'
        when not is_active and not f_dead                                                           then 'da_ngung'
        when is_active and is_gift_sku                                                              then 'qua_tang'
        when is_active and not is_gift_sku and f_dead                                               then 'xa_hang'
        when is_active and not is_gift_sku and not f_dead and (f_decline_overstock or f_bad_reviews) then 'ngung_ban'
        when is_active and not is_gift_sku and not (f_dead or f_decline_overstock or f_bad_reviews)
             and f_healthy_stage and f_need_stock                                                    then 'nhap_them'
        when is_active and not is_gift_sku and not (f_dead or f_decline_overstock or f_bad_reviews)
             and not (f_healthy_stage and f_need_stock)
             and (f_declining or f_some_bad_reviews or f_overstock)                                 then 'theo_doi'
        else 'duy_tri'
    end                                                                                             as recommendation,
    array_join(filter(array[
        case when f_dead then 'Hàng chết / đã ngừng còn tồn' end,
        case when f_decline_overstock then 'Suy giảm và tồn đủ bán > 120 ngày' end,
        case when f_bad_reviews then 'Đánh giá xấu ' || format('%.1f', bad_review_90d_pct) || '%' end,
        case when f_healthy_stage then 'Giai đoạn: ' || lifecycle_stage end,
        case when f_need_stock then 'Tồn: ' || stock_alert || ' (còn ' || coalesce(format('%.0f', days_left_ml), '?')
                                    || ' ngày, lead time ' || cast(lead_time_days as varchar) || ')' end,
        case when f_declining and not f_decline_overstock then 'Nhu cầu 3 tháng giảm ≥ 20%' end,
        case when f_some_bad_reviews and not f_bad_reviews then 'Đánh giá xấu ' || format('%.1f', bad_review_90d_pct) || '%' end,
        case when f_overstock and not f_decline_overstock then 'Tồn nhiều (> 120 ngày bán)' end
    ], x -> x is not null), ' · ')                                                                  as reasons
from flags
