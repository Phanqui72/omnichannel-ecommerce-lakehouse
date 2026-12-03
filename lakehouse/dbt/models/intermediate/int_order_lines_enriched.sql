{#
  int_order_lines_enriched — 1 dòng / dòng đơn hàng, đã gắn đủ ngữ cảnh để Gold chỉ cần GROUP BY.

  Ghép: dòng đơn + đầu đơn + trạng thái (seed) + kênh (seed) + shop (file nhập tay) + danh mục quản trị (file nhập tay).
  Quy tắc nghiệp vụ áp ở đây:
    1. Quà tặng: doanh thu = 0 (Nhanh vẫn ghi giá cho quà; giữ lại số đó ở gift_nhanh_amount để đối chiếu).
    2. Giá vốn: avg_cost × SL; dòng có doanh thu mà thiếu giá vốn → giả định 25% doanh thu (seed_cost_assumptions, all_cogs).
    3. Hai loại doanh thu theo seed trạng thái: đặt hàng (in_placed_revenue) và chốt (in_net_revenue).
       Đơn bị xoá trong Nhanh không tính vào doanh thu nào.
    4. Đơn kẹt: đang mở quá stuck_after_days ngày tính tới ngày dữ liệu mới nhất (data_as_of).
    5. Tháng báo cáo chốt vào ngày 15 tháng sau (is_month_closed).
#}
with lines as (
    select * from {{ source('silver', 'stg_nhanh__order_lines') }}
),
orders as (
    select * from {{ source('silver', 'stg_nhanh__orders') }}
),
status as (
    select * from {{ ref('seed_nhanh_order_status') }}
),
channel as (
    select * from {{ ref('seed_nhanh_sale_channel') }}
),
shop as (
    select shop_id, shop_code, shop_name from {{ source('silver', 'stg_manual__shop') }} where shop_id is not null
),
category as (
    select product_id, category_name from {{ source('silver', 'stg_manual__product_category') }}
),
cogs_assumption as (
    select rate_pct, valid_from, coalesce(valid_to, date '9999-12-31') as valid_to
    from {{ ref('seed_cost_assumptions') }}
    where assumption_id = 'all_cogs'
),
as_of as (
    -- dữ liệu là bản replay nên "hôm nay" = ngày có đơn mới nhất, không dùng current_date
    select max(created_date) as data_as_of from orders
),

joined as (
    select
        l.order_line_id,
        l.order_id,
        l.line_no,
        o.created_at,
        o.created_date,
        date_trunc('month', o.created_date)                        as report_month,
        o.sale_channel_id,
        c.channel_code,
        c.channel_name,
        o.shop_id,
        coalesce(sh.shop_code, c.channel_code)                     as shop_code,
        sh.shop_name,
        o.depot_id,
        o.status_code,
        s.status_name,
        s.status_group,
        s.is_open,
        s.is_success,
        s.is_cancelled,
        s.is_returned,
        s.stuck_after_days,
        o.is_deleted,
        o.is_wholesale,
        o.has_partial_return,
        o.customer_key,
        l.product_id,
        l.sku_code,
        l.product_name,
        coalesce(cat.category_name, 'Chưa phân loại')             as category_name,
        l.is_combo,
        l.is_gift,
        l.quantity,
        l.unit_price,
        l.gross_amount,
        l.discount_amount,
        l.revenue_amount                                           as nhanh_revenue_amount,
        l.cost_amount                                              as nhanh_cost_amount,
        s.in_placed_revenue and not o.is_deleted                   as in_placed_revenue,
        s.in_net_revenue and not o.is_deleted                      as in_net_revenue,
        ca.rate_pct                                                as cogs_assumed_pct,
        a.data_as_of
    from lines l
    join orders o           on o.order_id = l.order_id
    join status s           on s.status_code = o.status_code
    join channel c          on c.sale_channel_id = o.sale_channel_id
    left join shop sh       on sh.shop_id = o.shop_id
    left join category cat  on cat.product_id = l.product_id
    left join cogs_assumption ca on o.created_date >= ca.valid_from and o.created_date < ca.valid_to
    cross join as_of a
)

select
    order_line_id,
    order_id,
    line_no,
    created_at,
    created_date,
    report_month,
    -- tháng M chốt số vào ngày 15 tháng M+1 (đơn của tháng M đã gần như kết thúc)
    data_as_of >= date_add('day', 14, date_add('month', 1, report_month))      as is_month_closed,
    sale_channel_id,
    channel_code,
    channel_name,
    shop_id,
    shop_code,
    shop_name,
    depot_id,
    status_code,
    status_name,
    status_group,
    is_open,
    is_success,
    is_cancelled,
    is_returned,
    is_open and stuck_after_days is not null
        and date_diff('day', created_date, data_as_of) > stuck_after_days      as is_stuck,
    is_deleted,
    is_wholesale,
    has_partial_return,
    customer_key,
    product_id,
    sku_code,
    product_name,
    category_name,
    is_combo,
    is_gift,
    quantity,
    unit_price,
    gross_amount,
    discount_amount,
    -- (1) quà tặng: doanh thu 0
    case when is_gift then cast(0 as decimal(18, 2)) else nhanh_revenue_amount end            as revenue_amount,
    case when is_gift then nhanh_revenue_amount else cast(0 as decimal(18, 2)) end            as gift_nhanh_amount,
    -- (2) giá vốn
    case
        when coalesce(nhanh_cost_amount, 0) = 0 and nhanh_revenue_amount > 0 and not is_gift
            then cast(nhanh_revenue_amount * cogs_assumed_pct / 100 as decimal(18, 2))
        else coalesce(nhanh_cost_amount, cast(0 as decimal(18, 2)))
    end                                                                                         as cost_amount,
    coalesce(nhanh_cost_amount, 0) = 0 and nhanh_revenue_amount > 0 and not is_gift           as is_cost_assumed,
    in_placed_revenue,
    in_net_revenue,
    data_as_of
from joined
