{#
  dim_shopee_item — 1 dòng / listing (item) Shopee của mỗi shop.

  Một listing có thể có nhiều phân loại (model) → nhiều SKU Nhanh. main_product_id = SKU có mã nhỏ nhất của listing
  (cùng quy ước main_sku_code ở mart_shopee_listing_funnel_monthly) — dùng để gắn quảng cáo / phễu của listing vào
  một sản phẩm khi xem theo sản phẩm. Listing chưa có trong file map (≈6% theo tài liệu nghiệp vụ) có main_product_id NULL.
#}
with perf_items as (
    select shop_id, item_id, max_by(item_name, perf_date) as item_name, min(perf_date) as first_seen, max(perf_date) as last_seen
    from {{ source('silver', 'stg_shopee__product_performance') }}
    group by 1, 2
),
ads_items as (
    select shop_id, item_id, max_by(ad_name, ads_date) as item_name, min(ads_date) as first_seen, max(ads_date) as last_seen
    from {{ source('silver', 'stg_shopee__ads_campaign_daily') }}
    where item_id is not null
    group by 1, 2
),
map_items as (
    select shop_id, item_id, max(item_name) as item_name,
           min_by(product_id, sku_code) as main_product_id, min(sku_code) as main_sku_code,
           count(distinct product_id) as sku_count, count(*) as model_count
    from {{ source('silver', 'stg_manual__shopee_listing_map') }}
    group by 1, 2
),
all_items as (
    select shop_id, item_id from perf_items
    union select shop_id, item_id from ads_items
    union select shop_id, item_id from map_items
)
select
    s.shop_code,
    i.shop_id,
    i.item_id,
    s.shop_code || '-' || cast(i.item_id as varchar)                               as item_key,
    coalesce(p.item_name, m.item_name, a.item_name, 'Listing ' || cast(i.item_id as varchar)) as item_name,
    m.main_product_id,
    m.main_sku_code,
    coalesce(m.sku_count, 0)                                                        as sku_count,
    coalesce(m.model_count, 0)                                                      as model_count,
    m.item_id is not null                                                           as is_mapped,
    least(coalesce(p.first_seen, a.first_seen), coalesce(a.first_seen, p.first_seen)) as first_seen,
    greatest(coalesce(p.last_seen, a.last_seen), coalesce(a.last_seen, p.last_seen))  as last_seen
from all_items i
join {{ ref('dim_shop') }} s on s.shop_id = i.shop_id
left join perf_items p on p.shop_id = i.shop_id and p.item_id = i.item_id
left join ads_items a  on a.shop_id = i.shop_id and a.item_id = i.item_id
left join map_items m  on m.shop_id = i.shop_id and m.item_id = i.item_id
