{{ config(tags=['forecast']) }}
{#
  mart_inventory_projection — 1 dòng / SKU × phương pháp dự báo: còn bán được bao lâu, khi nào hết, có kịp hàng về
  không, nên đặt bao nhiêu (Power BI trang 8). Dùng bộ chỉ số tồn kho của doanh nghiệp:

    K01 stock_now               tồn "Có thể bán" hôm nay (3 nhóm kho bán), tách HCM / HN / Sỉ
    K03 avg_daily_demand        nhu cầu trung bình / ngày của 30 ngày tới theo phương pháp (tb10 = đúng K03 hiện hành)
        avg_daily_display       K03 làm tròn LÊN như file của team mua hàng
    K04 days_left               K01 / K03
    K11 stockout_date           ngày hết hàng nếu không nhập: theo đường dự báo từng ngày (bắt được ngày sale);
                                vượt 60 ngày dự phóng thì ngoại suy bằng K03
    K12 stock_at_next_po        tồn còn lại vào ngày đơn "Đang về" gần nhất cập bến (âm = đã đứt trước đó)
    K14 shortage_before_po      số lượng thiếu trước khi đơn gần nhất về (0 = không đứt)
    K09 suggest_order_qty       nhu cầu (lead time + 30 ngày) − tồn − hàng đang về; ≥ 0
  alert (xét theo thứ tự):
    khong_ban      dự báo ~0 (không có nhu cầu)
    het_hang       đang hết hàng mà vẫn có nhu cầu → mất doanh thu
    dat_hang_ngay  số ngày còn bán ≤ lead time (đặt hôm nay cũng có thể đứt) — quy tắc cảnh báo D10
    sap_dat_hang   ≤ lead time + 7 ngày
    ton_nhieu      còn bán > 120 ngày
    on_dinh        còn lại
#}
{% set default_lt = var('default_lead_time_days', 14) %}

with proj as (
    select * from {{ ref('mart_inventory_projection_daily') }}
),
stock as (
    select product_id, coalesce(sellable_qty, 0) as stock_now, coalesce(qty_hcm, 0) as qty_hcm,
           coalesce(qty_hn, 0) as qty_hn, coalesce(qty_si, 0) as qty_si
    from {{ ref('fct_demand_daily') }}
    where date_day = (select max(date_day) from {{ ref('fct_demand_daily') }})
),
prod as (
    select product_id, coalesce(lead_time_days, {{ default_lt }}) as lead_time_days,
           lead_time_days is null as is_lead_time_default
    from {{ ref('dim_product_current') }}
),
po as (
    select product_id, sum(quantity) as incoming_qty, min(greatest(expected_date, data_as_of + interval '1' day)) as next_po_date,
           min_by(quantity, expected_date) as next_po_qty, count_if(is_overdue) as overdue_po_lines
    from {{ ref('fct_purchase_orders') }}
    where is_open
    group by 1
),
agg as (
    select
        p.product_id,
        p.method,
        max(p.origin_date)                                                                   as origin_date,
        sum(case when p.horizon <= 30 then p.forecast_units else 0 end)                      as demand_30d,
        sum(p.forecast_units)                                                                as demand_60d,
        min(case when p.projected_stock_no_po <= 0 then p.forecast_date end)                 as stockout_date_path,
        min(case when p.projected_stock <= 0 then p.forecast_date end)                       as stockout_date_with_po
    from proj p
    group by 1, 2
),
joined as (
    select
        a.*,
        s.stock_now, s.qty_hcm, s.qty_hn, s.qty_si,
        pr.lead_time_days, pr.is_lead_time_default,
        coalesce(po.incoming_qty, 0)                                                         as incoming_qty,
        po.next_po_date,
        po.next_po_qty,
        coalesce(po.overdue_po_lines, 0)                                                     as overdue_po_lines,
        a.demand_30d / 30.0                                                                  as avg_daily_demand
    from agg a
    left join stock s  on s.product_id = a.product_id
    left join prod pr  on pr.product_id = a.product_id
    left join po       on po.product_id = a.product_id
),
at_po as (
    select j.product_id, j.method,
           max(case when p.forecast_date = date_add('day', -1, j.next_po_date) then p.projected_stock_no_po end) as stock_before_next_po,
           min(case when p.forecast_date < j.next_po_date then p.projected_stock_no_po end)                       as min_stock_before_po
    from joined j
    join proj p on p.product_id = j.product_id and p.method = j.method
    where j.next_po_date is not null
    group by 1, 2
),
cover as (
    select p.product_id, p.method, sum(p.forecast_units) as demand_window
    from proj p
    join prod pr on pr.product_id = p.product_id
    where p.horizon <= pr.lead_time_days + 30
    group by 1, 2
),
calc as (
    select
        j.*,
        ap.stock_before_next_po,
        ap.min_stock_before_po,
        case when j.avg_daily_demand > 0 then j.stock_now / j.avg_daily_demand end           as days_left,
        -- nhu cầu trong (lead time + 30) ngày: phần trong 60 ngày lấy từ dự báo, phần vượt ngoại suy bằng K03
        case when j.lead_time_days + 30 <= 60 then coalesce(cv.demand_window, 0)
             else j.demand_60d + j.avg_daily_demand * (j.lead_time_days + 30 - 60) end       as demand_cover_window
    from joined j
    left join at_po ap on ap.product_id = j.product_id and ap.method = j.method
    left join cover cv on cv.product_id = j.product_id and cv.method = j.method
)
select
    c.product_id,
    c.method,
    case c.method when 'tb10' then 'Trung bình 10 ngày' when 'tv10' then 'Trung vị 10 ngày'
                when 'hw' then 'Holt-Winters' when 'ridge' then 'Hồi quy Ridge' when 'rf' then 'Random Forest'
                when 'ml_gbm' then 'Học máy (Gradient Boosting)' end                        as method_name,
    c.origin_date                                                                             as data_as_of,
    c.stock_now,
    c.qty_hcm,
    c.qty_hn,
    c.qty_si,
    round(c.avg_daily_demand, 2)                                                              as avg_daily_demand,
    cast(ceiling(c.avg_daily_demand) as integer)                                              as avg_daily_display,
    round(c.demand_30d, 1)                                                                    as demand_30d,
    round(c.days_left, 1)                                                                     as days_left,
    coalesce(c.stockout_date_path,
             case when c.days_left is not null
                  then date_add('day', cast(floor(c.days_left) as integer), c.origin_date) end) as stockout_date,
    c.stockout_date_with_po,
    c.lead_time_days,
    c.is_lead_time_default,
    date_add('day', c.lead_time_days, c.origin_date)                                          as arrival_if_order_today,
    c.incoming_qty,
    c.next_po_date,
    c.next_po_qty,
    c.overdue_po_lines,
    round(c.stock_before_next_po, 1)                                                          as stock_at_next_po,
    round(greatest(0, -coalesce(c.min_stock_before_po, 0)), 1)                                as shortage_before_po,
    round(c.demand_cover_window, 1)                                                           as demand_lead_plus_30d,
    cast(greatest(0, ceiling(c.demand_cover_window - c.stock_now - c.incoming_qty)) as integer) as suggest_order_qty,
    case
        when c.avg_daily_demand < 0.05                                                         then 'khong_ban'
        when c.stock_now <= 0                                                                  then 'het_hang'
        when c.days_left <= c.lead_time_days                                                   then 'dat_hang_ngay'
        when c.days_left <= c.lead_time_days + 7                                               then 'sap_dat_hang'
        when c.days_left > 120                                                                 then 'ton_nhieu'
        else 'on_dinh'
    end                                                                                       as alert
from calc c
