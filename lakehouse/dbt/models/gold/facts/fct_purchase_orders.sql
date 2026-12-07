{#
  fct_purchase_orders — 1 dòng / (đơn đặt nhà cung cấp × SKU), từ file nhập tay của team mua hàng.

  planned_lead_days : ngày dự kiến về − ngày đặt (team ghi trên đơn)
  actual_lead_days  : ngày về thật − ngày đặt (chỉ đơn đã về)
  delay_days        : ngày về thật − ngày dự kiến (> 0 là về trễ)
  is_overdue        : đơn "Đang về" mà đã quá ngày dự kiến tính tới ngày dữ liệu mới nhất
  lead_time_days    : lead time chuẩn của SKU (file lead time; trống → var default_lead_time_days)
#}
{% set default_lt = var('default_lead_time_days', 14) %}

with po as (
    select * from {{ source('silver', 'stg_manual__purchase_orders') }}
),
lt as (
    select product_id, supplier, lead_time_days from {{ source('silver', 'stg_manual__lead_time') }}
),
as_of as (
    select max(data_as_of) as data_as_of from {{ ref('int_order_lines_enriched') }}
)
select
    po.po_id,
    po.product_id,
    po.sku_code,
    lt.supplier,
    po.order_date,
    po.expected_date,
    po.received_date,
    po.status,
    po.status = 'Đang về'                                                       as is_open,
    po.quantity,
    date_diff('day', po.order_date, po.expected_date)                          as planned_lead_days,
    date_diff('day', po.order_date, po.received_date)                          as actual_lead_days,
    date_diff('day', po.expected_date, po.received_date)                       as delay_days,
    coalesce(date_diff('day', po.expected_date, po.received_date) > 0, false)  as is_late,
    po.status = 'Đang về' and po.expected_date < a.data_as_of                  as is_overdue,
    coalesce(lt.lead_time_days, {{ default_lt }})                              as lead_time_days,
    lt.lead_time_days is null                                                  as is_lead_time_default,
    a.data_as_of
from po
cross join as_of a
left join lt on lt.product_id = po.product_id
