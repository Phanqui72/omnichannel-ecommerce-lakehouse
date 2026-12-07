{#
  fct_demand_daily — 1 dòng / SKU thường (không combo, không mã nội bộ) × ngày, từ ngày SKU bắt đầu có hoạt động
  (tạo / bán / có tồn) tới ngày dữ liệu mới nhất. Là nền cho: tốc độ bán (trang 6), vòng đời sản phẩm (trang 10),
  dự báo nhu cầu baseline + học máy (trang 8–9).

  Nhu cầu theo quy ước doanh nghiệp ("đơn tính nhu cầu"): đơn chưa huỷ, chưa xoá; GỒM đơn sỉ; KHÔNG trừ đơn hoàn
  (khách đã đặt là có nhu cầu); combo đã tách về SKU con. Quà tặng vẫn trừ kho nhưng đếm riêng (gift_units).
    demand_units   = SL bán (không quà) của đơn tính nhu cầu       ← biến mục tiêu của dự báo
    placed_units   = SL của đơn tính doanh thu đặt (không hủy / hoàn / xoá), không quà
    net_units      = SL của đơn giao thành công
    revenue_placed / revenue_net / gross_profit_net theo hai loại doanh thu
  Tồn cuối ngày = Σ "Có thể bán" ở 3 nhóm kho bán (bán lẻ HCM, bán lẻ HN, sỉ / vận hành).
  is_stockout = tồn ≤ 0 trong khi SKU còn kinh doanh → ngày bán bị chặn bởi hết hàng (nhu cầu thật có thể cao hơn).
#}
with as_of as (
    select max(data_as_of) as data_as_of from {{ ref('int_order_lines_enriched') }}
),
products as (
    select product_id, cast(created_at as date) as created_date, is_active
    from {{ source('silver', 'stg_nhanh__products') }}
    where not is_combo and not is_internal
),
lines as (
    select s.created_date, s.product_id, s.order_id, s.status_group, s.is_deleted, s.is_gift, s.is_from_combo,
           s.in_placed_revenue, s.in_net_revenue, s.quantity, s.revenue_amount, s.cost_amount, s.channel_code
    from {{ ref('int_order_line_sku_split') }} s
    join products p on p.product_id = s.product_id
),
sales as (
    select
        created_date                                                                              as date_day,
        product_id,
        sum(case when status_group <> 'huy' and not is_deleted and not is_gift then quantity else 0 end) as demand_units,
        sum(case when status_group <> 'huy' and not is_deleted and is_gift then quantity else 0 end)     as gift_units,
        sum(case when status_group <> 'huy' and not is_deleted and not is_gift and is_from_combo
                 then quantity else 0 end)                                                        as demand_units_via_combo,
        sum(case when in_placed_revenue and not is_gift then quantity else 0 end)                 as placed_units,
        sum(case when in_net_revenue and not is_gift then quantity else 0 end)                    as net_units,
        sum(case when status_group = 'huy' and not is_gift then quantity else 0 end)              as cancelled_units,
        sum(case when status_group = 'hoan' and not is_gift then quantity else 0 end)             as returned_units,
        count(distinct case when status_group <> 'huy' and not is_deleted and not is_gift then order_id end) as demand_orders,
        sum(case when in_placed_revenue then revenue_amount else 0 end)                           as revenue_placed,
        sum(case when in_net_revenue then revenue_amount else 0 end)                              as revenue_net,
        sum(case when in_net_revenue then revenue_amount - cost_amount else 0 end)                as gross_profit_net
    from lines
    group by 1, 2
),
stock as (
    select
        i.snapshot_date                                                                     as date_day,
        i.product_id,
        sum(i.available_qty)                                                                as sellable_qty,
        sum(case when d.depot_group = 'ban_le_hcm' then i.available_qty else 0 end)         as qty_hcm,
        sum(case when d.depot_group = 'ban_le_hn' then i.available_qty else 0 end)          as qty_hn,
        sum(case when d.depot_group = 'si_van_hanh' then i.available_qty else 0 end)        as qty_si,
        sum(i.available_qty * coalesce(i.avg_cost, 0))                                      as stock_value
    from {{ source('silver', 'stg_nhanh__inventory') }} i
    join {{ source('silver', 'stg_nhanh__depots') }} d on d.depot_id = i.depot_id
    join products p on p.product_id = i.product_id
    where d.depot_group in ('ban_le_hcm', 'ban_le_hn', 'si_van_hanh')
    group by 1, 2
),
first_sale as (
    select product_id, min(date_day) as d from sales group by 1
),
first_stock as (
    select product_id, min(date_day) as d from stock where sellable_qty <> 0 group by 1
),
first_activity as (
    select p.product_id,
           least(coalesce(p.created_date, date '9999-12-31'), coalesce(fs.d, date '9999-12-31'),
                 coalesce(fk.d, date '9999-12-31')) as start_date
    from products p
    left join first_sale fs  on fs.product_id = p.product_id
    left join first_stock fk on fk.product_id = p.product_id
),
spine as (
    select f.product_id, d.date_day
    from first_activity f
    cross join as_of a
    join {{ ref('dim_date') }} d
      on d.date_day >= greatest(f.start_date, date '2024-01-01') and d.date_day <= a.data_as_of
),
price as (
    select product_id, valid_from, valid_to, retail_price from {{ ref('dim_product') }}
)
select
    sp.date_day,
    sp.product_id,
    dd.day_of_week,
    dd.is_weekend,
    dd.is_double_day,
    coalesce(s.demand_units, 0)                                  as demand_units,
    coalesce(s.demand_units_via_combo, 0)                        as demand_units_via_combo,
    coalesce(s.gift_units, 0)                                    as gift_units,
    coalesce(s.placed_units, 0)                                  as placed_units,
    coalesce(s.net_units, 0)                                     as net_units,
    coalesce(s.cancelled_units, 0)                               as cancelled_units,
    coalesce(s.returned_units, 0)                                as returned_units,
    coalesce(s.demand_orders, 0)                                 as demand_orders,
    cast(coalesce(s.revenue_placed, 0) as decimal(18, 2))        as revenue_placed,
    cast(coalesce(s.revenue_net, 0) as decimal(18, 2))           as revenue_net,
    cast(coalesce(s.gross_profit_net, 0) as decimal(18, 2))      as gross_profit_net,
    st.sellable_qty,
    st.qty_hcm,
    st.qty_hn,
    st.qty_si,
    cast(st.stock_value as decimal(18, 2))                       as stock_value,
    coalesce(st.sellable_qty, 0) <= 0                            as is_stockout,
    pr.retail_price
from spine sp
join {{ ref('dim_date') }} dd on dd.date_day = sp.date_day
left join sales s  on s.product_id = sp.product_id and s.date_day = sp.date_day
left join stock st on st.product_id = sp.product_id and st.date_day = sp.date_day
left join price pr on pr.product_id = sp.product_id and sp.date_day >= pr.valid_from and sp.date_day < pr.valid_to
