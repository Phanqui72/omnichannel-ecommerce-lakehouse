{{ config(tags=['forecast']) }}
{#
  mart_inventory_projection_daily — dự phóng tồn kho từng SKU × phương pháp dự báo × ngày tương lai (h = 1..60)
  (Power BI trang 8: đường tồn kho dự kiến, điểm đứt hàng, ngày hàng về).

  projected_stock_no_po = tồn bán được hôm nay − Σ dự báo tới ngày đó                (nếu KHÔNG có đơn nhập nào về)
  projected_stock       = projected_stock_no_po + Σ hàng của đơn đặt NCC "Đang về" tới ngày đó
  Đơn "Đang về" đã quá ngày dự kiến (quá hạn) được giả định về NGÀY MAI (ngày dự phóng đầu tiên).
  Giá trị âm = số lượng sẽ thiếu (đứt hàng) nếu nhu cầu đúng như dự báo.
#}
with fc as (
    select product_id, method, horizon, forecast_date, forecast_units, origin_date
    from {{ source('ml', 'demand_forecast') }}
),
stock_now as (
    select product_id, coalesce(sellable_qty, 0) as stock_now
    from {{ ref('fct_demand_daily') }}
    where date_day = (select max(date_day) from {{ ref('fct_demand_daily') }})
),
po as (
    select product_id, expected_date, sum(quantity) as qty
    from {{ ref('fct_purchase_orders') }}
    where is_open
    group by 1, 2
),
po_by_day as (
    select f.product_id, f.method, f.forecast_date, sum(po.qty) as incoming_units
    from fc f
    join po on po.product_id = f.product_id
           and (po.expected_date = f.forecast_date or (f.horizon = 1 and po.expected_date < f.forecast_date))
    group by 1, 2, 3
),
cum as (
    select
        f.product_id,
        f.method,
        f.origin_date,
        f.horizon,
        f.forecast_date,
        f.forecast_units,
        coalesce(p.incoming_units, 0)                                                         as incoming_units,
        coalesce(s.stock_now, 0)                                                              as stock_now,
        sum(f.forecast_units) over w                                                          as cum_forecast,
        sum(coalesce(p.incoming_units, 0)) over w                                             as cum_incoming
    from fc f
    left join po_by_day p on p.product_id = f.product_id and p.method = f.method and p.forecast_date = f.forecast_date
    left join stock_now s on s.product_id = f.product_id
    window w as (partition by f.product_id, f.method order by f.horizon rows between unbounded preceding and current row)
)
select
    product_id,
    method,
    origin_date,
    horizon,
    forecast_date,
    round(forecast_units, 3)                                        as forecast_units,
    incoming_units,
    stock_now,
    round(cum_forecast, 2)                                          as cum_forecast,
    cum_incoming,
    round(stock_now - cum_forecast, 1)                              as projected_stock_no_po,
    round(stock_now + cum_incoming - cum_forecast, 1)               as projected_stock,
    stock_now + cum_incoming - cum_forecast <= 0                    as is_projected_stockout
from cum
