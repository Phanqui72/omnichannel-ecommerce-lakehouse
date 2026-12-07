{#
  fct_orders — 1 dòng / đơn hàng: doanh thu, giá vốn, phí sàn, cờ trạng thái, khách mới / cũ.

  Phí sàn và affiliate lấy từ int_order_platform_fee (Shopee: Nhanh; TikTok: giả định; Admin: 0).
  is_first_order: đơn đầu tiên của khách (theo customer_key, tính trên các đơn tính doanh thu đặt hàng)
  → phân tích khách mới / khách quay lại.

  Giai đoạn 10 — thông tin giao hàng / thanh toán (từ Silver orders, dùng cho học máy M1 / M3 và phân tích theo vùng):
    Thanh toán / vận chuyển lấy theo PHIÊN BẢN ĐẦU của đơn (lúc đặt) — bản mới nhất bị Nhanh sửa theo kết quả
    (đơn hoàn → COD về 0) nên dùng cho học máy sẽ rò rỉ nhãn.
    payment_method (cod / tra_truoc / ket_hop), cod_amount, prepaid_amount, order_discount_amount, allow_check_goods,
    ship_fee, customer_ship_fee, carrier_name, ship_province → ship_region (seed_province_region), is_metro_ship,
    is_same_province_as_depot / is_same_region_as_depot (so với tỉnh của kho xuất).
  Chỉ có TỈNH, không có phường / địa chỉ (PII đã bỏ ở Silver).
#}
with lines as (
    select * from {{ ref('int_order_lines_enriched') }}
),
so as (
    select order_id, carrier_name, carrier_name_initial, ship_province, payment_method, cod_amount, prepaid_amount, order_discount_amount,
           allow_check_goods, ship_fee, customer_ship_fee
    from {{ source('silver', 'stg_nhanh__orders') }}
),
prov as (
    select province_name, province_short, region_code, is_metro from {{ ref('seed_province_region') }}
),
depot as (
    select d.depot_id, p.province_short as depot_province, p.region_code as depot_region
    from {{ source('silver', 'stg_nhanh__depots') }} d
    left join prov p on p.province_short = d.city_name
),
fee as (
    select order_id, platform_fee_amount, affiliate_fee_amount, is_fee_assumed
    from {{ ref('int_order_platform_fee') }}
),
orders as (
    select
        order_id,
        min(created_at)                                         as created_at,
        min(created_date)                                       as created_date,
        min(report_month)                                       as report_month,
        min(sale_channel_id)                                    as sale_channel_id,
        min(channel_code)                                       as channel_code,
        min(case when channel_code = 'admin' and is_wholesale then 'si_van_hanh' else shop_code end) as shop_code,
        min(depot_id)                                           as depot_id,
        min(status_code)                                        as status_code,
        min(status_name)                                        as status_name,
        min(status_group)                                       as status_group,
        bool_and(in_placed_revenue)                             as in_placed_revenue,
        bool_and(in_net_revenue)                                as in_net_revenue,
        bool_and(is_deleted)                                    as is_deleted,
        bool_and(is_wholesale)                                  as is_wholesale,
        bool_and(is_stuck)                                      as is_stuck,
        bool_and(has_partial_return)                            as has_partial_return,
        min(customer_key)                                       as customer_key,
        count(*)                                                as line_count,
        sum(quantity)                                           as item_qty,
        count_if(is_gift)                                       as gift_line_count,
        sum(revenue_amount)                                     as revenue_amount,
        sum(gift_nhanh_amount)                                  as gift_nhanh_amount,
        sum(cost_amount)                                        as cost_amount
    from lines
    group by order_id
)
select
    o.*,
    o.revenue_amount - o.cost_amount                                            as gross_profit,
    coalesce(f.platform_fee_amount, cast(0 as decimal(18, 2)))                  as platform_fee_amount,
    coalesce(f.affiliate_fee_amount, cast(0 as decimal(18, 2)))                 as affiliate_fee_amount,
    coalesce(f.is_fee_assumed, false)                                           as is_fee_assumed,
    -- đơn đầu tiên của khách trong số các đơn tính doanh thu đặt hàng (đơn hủy / hoàn không tính là đã mua)
    case when o.in_placed_revenue
         then row_number() over (partition by o.customer_key, o.in_placed_revenue order by o.created_at, o.order_id) = 1
         else false end                                                         as is_first_order,
    -- giao hàng / thanh toán
    so.carrier_name,
    so.carrier_name_initial,                                                    -- hãng lúc đặt đơn (dùng cho học máy)
    coalesce(so.payment_method, 'khong_ro')                                     as payment_method,
    so.cod_amount,
    so.prepaid_amount,
    so.order_discount_amount,
    so.allow_check_goods,
    so.ship_fee,
    so.customer_ship_fee,
    pv.province_short                                                           as ship_province,
    coalesce(pv.region_code, 'khong_ro')                                        as ship_region,
    pv.is_metro                                                                 as is_metro_ship,
    pv.province_short = dp.depot_province                                       as is_same_province_as_depot,
    pv.region_code = dp.depot_region                                            as is_same_region_as_depot
from orders o
left join fee f on f.order_id = o.order_id
left join so on so.order_id = o.order_id
left join prov pv on pv.province_name = so.ship_province
left join depot dp on dp.depot_id = o.depot_id
