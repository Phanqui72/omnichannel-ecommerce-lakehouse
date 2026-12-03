{#
  int_product_activity — 1 dòng / SKU (sản phẩm thường, không phải combo) trong danh mục hiện tại.

  "Đã bán" = SKU xuất hiện trong int_order_line_sku_split (combo đã tách ra SKU con) ở đơn tính doanh thu đặt hàng
  (không hủy, không hoàn, không xoá), không tính quà tặng.
  Tồn bán được = Σ available_qty ("Có thể bán") ngày mới nhất ở 3 nhóm kho bán: bán lẻ HCM, bán lẻ HN, sỉ / vận hành
  (không tính kho nguyên liệu và kho FBS của sàn).

  activity_status (xét theo thứ tự):
    ngung_con_ton    : SP đã ngừng kinh doanh nhưng kho bán vẫn còn hàng → cần xả / thanh lý
    ngung_kinh_doanh : SP đã ngừng kinh doanh, hết hàng
    qua_tang         : SKU trong danh sách quà tặng (file nhập tay) — không bán nên không xét hàng chết
    het_hang         : tồn bán được ≤ 0
    moi              : SP tạo chưa đủ var('dead_stock_days') ngày → chưa đủ thời gian để kết luận
    hang_chet        : còn tồn nhưng không bán được trong var('dead_stock_days') ngày (mặc định 45)
    dang_ban         : còn lại
#}
{% set dead_days = var('dead_stock_days', 45) %}

with products as (
    select product_id, sku_code, product_name, created_at, is_active
    from {{ source('silver', 'stg_nhanh__products') }}
    where not is_combo and not is_internal
),
category as (
    select product_id, category_name from {{ source('silver', 'stg_manual__product_category') }}
),
gifts as (
    select distinct product_id from {{ source('silver', 'stg_manual__gift_list') }}
),
sales as (
    select * from {{ ref('int_order_line_sku_split') }}
    where in_placed_revenue and not is_gift
),
as_of as (
    select max(data_as_of) as data_as_of from {{ ref('int_order_lines_enriched') }}
),
sale_stats as (
    select
        s.product_id,
        min(s.created_date)                                                                    as first_sold_date,
        max(s.created_date)                                                                    as last_sold_date,
        sum(s.quantity)                                                                        as units_sold_all,
        sum(case when s.created_date > date_add('day', -30, a.data_as_of) then s.quantity else 0 end)          as units_sold_30d,
        sum(case when s.created_date > date_add('day', -{{ dead_days }}, a.data_as_of) then s.quantity else 0 end) as units_sold_dead_window,
        sum(case when s.created_date > date_add('day', -30, a.data_as_of) then s.revenue_amount else 0 end)    as revenue_30d
    from sales s
    cross join as_of a
    group by s.product_id
),
stock as (
    select i.product_id, sum(i.available_qty) as sellable_qty
    from {{ source('silver', 'stg_nhanh__inventory') }} i
    join {{ source('silver', 'stg_nhanh__depots') }} d on d.depot_id = i.depot_id
    where d.depot_group in ('ban_le_hcm', 'ban_le_hn', 'si_van_hanh')
      and i.snapshot_date = (select max(snapshot_date) from {{ source('silver', 'stg_nhanh__inventory') }})
    group by i.product_id
),

base as (
    select
        p.product_id,
        p.sku_code,
        p.product_name,
        coalesce(c.category_name, 'Chưa phân loại')                                          as category_name,
        p.is_active,
        g.product_id is not null                                                             as is_gift_sku,
        cast(p.created_at as date)                                                           as created_date,
        ss.first_sold_date,
        ss.last_sold_date,
        coalesce(ss.units_sold_all, 0)                                                       as units_sold_all,
        coalesce(ss.units_sold_30d, 0)                                                       as units_sold_30d,
        coalesce(ss.units_sold_dead_window, 0)                                               as units_sold_{{ dead_days }}d,
        coalesce(ss.revenue_30d, 0)                                                          as revenue_30d,
        coalesce(st.sellable_qty, 0)                                                         as sellable_qty,
        a.data_as_of,
        date_diff('day', ss.last_sold_date, a.data_as_of)                                    as days_since_last_sale,
        date_diff('day', cast(p.created_at as date), a.data_as_of)                           as days_since_created
    from products p
    cross join as_of a
    left join category c    on c.product_id = p.product_id
    left join sale_stats ss on ss.product_id = p.product_id
    left join stock st      on st.product_id = p.product_id
    left join gifts g       on g.product_id = p.product_id
)

select
    *,
    -- số ngày bán hết tồn với tốc độ bán 30 ngày gần nhất (NULL nếu 30 ngày không bán được cái nào)
    -- tính bằng DOUBLE: bigint / 30.0 (decimal) bị làm tròn về 1 chữ số thập phân → 1/30 = 0.0 → chia cho 0
    case when units_sold_30d > 0
         then round(cast(sellable_qty as double) / (cast(units_sold_30d as double) / 30), 1) end  as days_of_cover,
    -- Các nhánh viết LOẠI TRỪ NHAU (mỗi nhánh tự lặp lại điều kiện "không thuộc nhánh trước").
    -- Lý do: khi lọc WHERE activity_status = '...' trên truy vấn lồng (chưa materialize), Trino 460 đã trả kết quả sai
    -- với CASE kiểu "nhánh sau ngầm hiểu nhánh trước đã loại" (đếm hang_chet = 75 trong khi GROUP BY ra 0).
    -- Viết loại trừ nhau thì kết quả đúng dù optimizer xử lý CASE theo cách nào. Xem docs/DBT_INTERMEDIATE.md mục 8.
    case
        when not is_active and sellable_qty > 0                                               then 'ngung_con_ton'
        when not is_active and sellable_qty <= 0                                              then 'ngung_kinh_doanh'
        when is_active and is_gift_sku                                                        then 'qua_tang'
        when is_active and not is_gift_sku and sellable_qty <= 0                              then 'het_hang'
        when is_active and not is_gift_sku and sellable_qty > 0
             and days_since_created < {{ dead_days }}                                         then 'moi'
        when is_active and not is_gift_sku and sellable_qty > 0
             and days_since_created >= {{ dead_days }}
             and (last_sold_date is null or days_since_last_sale > {{ dead_days }})          then 'hang_chet'
        else 'dang_ban'
    end                                                                     as activity_status
from base
