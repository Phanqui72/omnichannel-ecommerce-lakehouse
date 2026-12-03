{#
  mart_inventory_health — Báo cáo P1/P2: sức khoẻ tồn kho theo SKU tại ngày dữ liệu mới nhất.

  - Tồn bán được theo nhóm kho (bán lẻ HCM, bán lẻ HN, sỉ / vận hành) và giá trị tồn (× giá vốn bình quân).
  - Tốc độ bán 30 ngày, số ngày đủ bán (days_of_cover) từ int_product_activity.
  - Lead time (file nhập tay; trống → var('default_lead_time_days'), mặc định 14) và hàng đang về (PO "Đang về").
  - action:
      xa_hang      : ngừng kinh doanh còn tồn, hoặc hàng chết → cần xả / thanh lý
      nhap_gap     : đang bán, hết hàng
      can_nhap     : đang bán, số ngày đủ bán (tính cả hàng đang về) ≤ lead time
      theo_doi     : còn lại (đang bán ổn, hàng mới, quà tặng...)
#}
{% set default_lt = var('default_lead_time_days', 14) %}

with activity as (
    select * from {{ ref('int_product_activity') }}
),
last_day as (
    select max(snapshot_date) as d from {{ ref('fct_inventory_daily') }}
),
stock as (
    select
        f.product_id,
        sum(case when f.depot_group = 'ban_le_hcm'  then f.available_qty else 0 end)   as qty_ban_le_hcm,
        sum(case when f.depot_group = 'ban_le_hn'   then f.available_qty else 0 end)   as qty_ban_le_hn,
        sum(case when f.depot_group = 'si_van_hanh' then f.available_qty else 0 end)   as qty_si_van_hanh,
        sum(case when f.is_sellable_stock then f.stock_value else 0 end)               as sellable_stock_value,
        max(f.avg_cost)                                                                as avg_cost
    from {{ ref('fct_inventory_daily') }} f
    where f.snapshot_date = (select d from last_day)
    group by f.product_id
),
lead_time as (
    select product_id, max(lead_time_days) as lead_time_days, max(supplier) as supplier
    from {{ source('silver', 'stg_manual__lead_time') }}
    group by product_id
),
incoming as (
    select product_id, sum(quantity) as incoming_qty, min(expected_date) as next_expected_date
    from {{ source('silver', 'stg_manual__purchase_orders') }}
    where status = 'Đang về'
    group by product_id
),
base as (
    select
        a.product_id,
        a.sku_code,
        a.product_name,
        a.category_name,
        a.activity_status,
        a.data_as_of,
        a.last_sold_date,
        a.days_since_last_sale,
        a.units_sold_30d,
        a.revenue_30d,
        a.sellable_qty,
        coalesce(s.qty_ban_le_hcm, 0)                                                  as qty_ban_le_hcm,
        coalesce(s.qty_ban_le_hn, 0)                                                   as qty_ban_le_hn,
        coalesce(s.qty_si_van_hanh, 0)                                                 as qty_si_van_hanh,
        cast(coalesce(s.sellable_stock_value, 0) as decimal(18, 2))                    as sellable_stock_value,
        s.avg_cost,
        a.days_of_cover,
        coalesce(lt.lead_time_days, {{ default_lt }})                                  as lead_time_days,
        lt.lead_time_days is null                                                      as is_lead_time_default,
        lt.supplier,
        coalesce(i.incoming_qty, 0)                                                    as incoming_qty,
        i.next_expected_date,
        case when a.units_sold_30d > 0
             then round((cast(a.sellable_qty as double) + coalesce(i.incoming_qty, 0))
                        / (cast(a.units_sold_30d as double) / 30), 1) end              as days_of_cover_incl_incoming
    from activity a
    left join stock s      on s.product_id = a.product_id
    left join lead_time lt on lt.product_id = a.product_id
    left join incoming i   on i.product_id = a.product_id
)
select
    *,
    -- các nhánh viết loại trừ nhau (xem docs/DBT_INTERMEDIATE.md mục 8)
    case
        when activity_status in ('ngung_con_ton', 'hang_chet')                                       then 'xa_hang'
        when activity_status = 'het_hang'                                                            then 'nhap_gap'
        when activity_status = 'dang_ban' and days_of_cover_incl_incoming is not null
             and days_of_cover_incl_incoming <= lead_time_days                                       then 'can_nhap'
        when activity_status not in ('ngung_con_ton', 'hang_chet', 'het_hang')
             and not (activity_status = 'dang_ban' and days_of_cover_incl_incoming is not null
                      and days_of_cover_incl_incoming <= lead_time_days)                            then 'theo_doi'
    end                                                                                             as action
from base
