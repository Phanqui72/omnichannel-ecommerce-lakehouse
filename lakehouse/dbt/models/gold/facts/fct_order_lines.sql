{#
  fct_order_lines — 1 dòng / (dòng đơn × SKU thực xuất). Combo đã tách ra SKU con (int_order_line_sku_split).
  Dùng cho mọi phân tích theo SKU / danh mục: số lượng, doanh thu, giá vốn, lãi gộp.

  product_sk: phiên bản dim_product có hiệu lực tại ngày bán (SCD2) → biết giá lẻ, tên, trạng thái lúc bán.
  shop_code : đơn sỉ kênh Admin gán vào shop 'si_van_hanh' (bán sỉ từ kho vận hành), đơn Admin còn lại → 'admin'.
  Đơn hủy / hoàn / xoá vẫn có mặt (để phân tích tỷ lệ hủy); lọc bằng in_placed_revenue / in_net_revenue.
#}
with split as (
    select * from {{ ref('int_order_line_sku_split') }}
),
lines as (
    select order_line_id, created_at, status_code, is_wholesale, is_stuck, customer_key, category_name as line_category
    from {{ ref('int_order_lines_enriched') }}
),
products as (
    select product_sk, product_id, valid_from, valid_to, category_name from {{ ref('dim_product') }}
)
select
    s.order_line_id,
    s.order_id,
    s.product_id,
    p.product_sk,
    s.created_date,
    l.created_at,
    s.report_month,
    s.channel_code,
    case when s.channel_code = 'admin' and l.is_wholesale then 'si_van_hanh' else s.shop_code end   as shop_code,
    s.depot_id,
    l.status_code,
    s.status_group,
    s.in_placed_revenue,
    s.in_net_revenue,
    s.is_deleted,
    l.is_wholesale,
    l.is_stuck,
    s.is_gift,
    s.is_from_combo,
    s.combo_product_id,
    l.customer_key,
    coalesce(p.category_name, 'Chưa phân loại')                                                      as category_name,
    s.quantity,
    s.revenue_amount,
    s.cost_amount,
    s.revenue_amount - s.cost_amount                                                                 as gross_profit
from split s
join lines l on l.order_line_id = s.order_line_id
left join products p
       on p.product_id = s.product_id
      and s.created_date >= p.valid_from
      and s.created_date <  p.valid_to
