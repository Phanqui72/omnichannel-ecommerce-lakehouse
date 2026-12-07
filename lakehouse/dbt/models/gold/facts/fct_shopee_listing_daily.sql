{#
  fct_shopee_listing_daily — 1 dòng / listing Shopee × ngày: phễu hiển thị → click → giỏ → đặt → xác nhận.
  Nguồn: trang "Hiệu quả sản phẩm" của Shopee (số Shopee báo: gồm quà, chưa trừ hủy — khác doanh thu kế toán).
  uv / buyers là số theo NGÀY: cộng nhiều ngày ra "lượt khách-ngày", không phải khách duy nhất.
#}
select
    p.perf_date,
    s.shop_code,
    p.item_id,
    s.shop_code || '-' || cast(p.item_id as varchar)        as item_key,
    i.main_product_id                                        as product_id,
    p.item_status,
    p.product_card_impressions                               as impressions,
    p.product_card_clicks                                    as clicks,
    p.uv                                                     as visitors,
    p.pv                                                     as page_views,
    p.likes,
    p.bounce_visitors,
    p.search_clicks,
    p.add_to_cart_units,
    p.add_to_cart_buyers,
    p.placed_units,
    p.placed_buyers,
    p.placed_orders,
    cast(p.placed_sales as decimal(18, 2))                   as placed_sales,
    p.paid_units,
    p.confirmed_units,
    p.confirmed_orders,
    cast(p.confirmed_sales as decimal(18, 2))                as confirmed_sales
from {{ source('silver', 'stg_shopee__product_performance') }} p
join {{ ref('dim_shop') }} s on s.shop_id = p.shop_id
left join {{ ref('dim_shopee_item') }} i on i.shop_id = p.shop_id and i.item_id = p.item_id
