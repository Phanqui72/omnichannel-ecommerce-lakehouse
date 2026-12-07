{{ config(tags=['forecast']) }}
{#
  mart_forecast_accuracy — so sánh độ chính xác 6 phương pháp dự báo trên backtest (Power BI trang 9).
  1 dòng / phương pháp × nhóm hàng (thêm dòng nhóm 'Tất cả').

  wape_daily_pct  = Σ|dự báo ngày − thực tế ngày| / Σ thực tế                 (sai số từng ngày)
  wape_30d_pct    = Σ|tổng dự báo 30 ngày − tổng thực tế 30 ngày| / Σ thực tế  (sai số khi quyết định nhập 30 ngày)
  bias_30d_pct    = Σ(dự báo − thực tế) / Σ thực tế                           (> 0: dự báo dư → tồn nhiều; < 0: thiếu hàng)
  win_rate_pct    = % (SKU × ngày gốc) mà phương pháp này có sai số 30 ngày nhỏ nhất trong các phương pháp
  Dòng tính trên các SKU có thực tế > 0 trong 30 ngày (SKU không bán gì làm WAPE không xác định).
#}
with bt as (
    select b.*, abs(b.forecast_30d - b.actual_30d) as abs_err_30d
    from {{ source('ml', 'forecast_backtest') }} b
),
cat as (
    select product_id, category_name from {{ ref('dim_product_current') }}
),
ranked as (
    select bt.*, c.category_name,
           rank() over (partition by bt.origin_date, bt.product_id order by bt.abs_err_30d) as err_rank
    from bt
    left join cat c on c.product_id = bt.product_id
),
grouped as (
    select method, coalesce(category_name, 'Chưa phân loại') as category_name, origin_date, product_id,
           actual_30d, forecast_30d, abs_err_daily_30d, abs_err_30d, actual_7d, forecast_7d, err_rank
    from ranked
    union all
    select method, 'Tất cả', origin_date, product_id,
           actual_30d, forecast_30d, abs_err_daily_30d, abs_err_30d, actual_7d, forecast_7d, err_rank
    from ranked
)
select
    method,
    case method when 'tb10' then 'Trung bình 10 ngày' when 'tv10' then 'Trung vị 10 ngày'
                when 'hw' then 'Holt-Winters' when 'ridge' then 'Hồi quy Ridge' when 'rf' then 'Random Forest'
                when 'ml_gbm' then 'Học máy (Gradient Boosting)' end                              as method_name,
    category_name,
    count(distinct product_id)                                                                    as skus,
    count(distinct origin_date)                                                                   as origins,
    sum(actual_30d)                                                                               as actual_units_30d,
    sum(forecast_30d)                                                                             as forecast_units_30d,
    round(sum(abs_err_daily_30d) / nullif(sum(actual_30d), 0) * 100, 1)                          as wape_daily_pct,
    round(sum(abs_err_30d) / nullif(sum(actual_30d), 0) * 100, 1)                                as wape_30d_pct,
    round(sum(abs(forecast_7d - actual_7d)) / nullif(sum(actual_7d), 0) * 100, 1)                as wape_7d_pct,
    round(sum(forecast_30d - actual_30d) / nullif(sum(actual_30d), 0) * 100, 1)                  as bias_30d_pct,
    round(cast(count_if(err_rank = 1) as double) / count(*) * 100, 1)                            as win_rate_pct
from grouped
where actual_30d > 0
group by 1, 2, 3
