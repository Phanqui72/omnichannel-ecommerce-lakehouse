{#
  fct_shopee_ads_daily — 1 dòng / chiến dịch quảng cáo Shopee × ngày.
  Từ 19/05/2026: số thật (file quảng cáo Shopee). 01/01/2024 → 18/05/2026: số MÔ PHỎNG từ
  int_shopee_ads_simulated (is_simulated = true, data_source = 'Mô phỏng') để báo cáo xem được nhiều năm.
  Lãi lỗ (mart_revenue_profit_monthly) KHÔNG đọc bảng này mà đọc thẳng quảng cáo thật.

  Quảng cáo sản phẩm (product_ads) có item_id → gắn được listing và sản phẩm chính (dim_shopee_item).
  Quảng cáo shop (shop_ads) và livestream (live_ads) không gắn sản phẩm: item_key / product_id NULL.
  Tỷ lệ (CTR, CPC, ROAS) KHÔNG lưu ở đây — Power BI / mart tính lại từ tổng để không cộng sai tỷ lệ.
  ROAS hoà vốn (A04) = 1 / (1 − phí sàn% − giá vốn% − chi phí khác%) tính ở Power BI theo kỳ đang xem
  (phí sàn% thật của shop từ fct_orders, giá vốn / chi phí khác theo seed_cost_assumptions).
#}
with ads as (
    select ads_date, shop_id, campaign_id, ad_type, ad_name, placement, item_id, impressions, clicks, expense,
           broad_gmv, broad_orders, broad_units, direct_gmv, direct_orders, direct_units, false as is_simulated
    from {{ source('silver', 'stg_shopee__ads_campaign_daily') }}
    union all
    select ads_date, shop_id, campaign_id, ad_type, ad_name, placement, item_id, impressions, clicks, expense,
           broad_gmv, broad_orders, broad_units, direct_gmv, direct_orders, direct_units, true as is_simulated
    from {{ ref('int_shopee_ads_simulated') }}
),
item as (
    select shop_id, item_id, item_key, main_product_id from {{ ref('dim_shopee_item') }}
)
select
    a.ads_date,
    s.shop_code,
    a.campaign_id,
    a.ad_type,
    case a.ad_type when 'product_ads' then 'Quảng cáo sản phẩm'
                   when 'shop_ads'    then 'Quảng cáo shop'
                   when 'live_ads'    then 'Quảng cáo livestream' else a.ad_type end   as ad_type_name,
    a.ad_name,
    a.placement,
    a.item_id,
    i.item_key,
    i.main_product_id                                                                 as product_id,
    a.impressions,
    a.clicks,
    cast(a.expense as decimal(18, 2))                                                 as expense,
    cast(a.broad_gmv as decimal(18, 2))                                               as broad_gmv,
    a.broad_orders,
    a.broad_units,
    cast(a.direct_gmv as decimal(18, 2))                                              as direct_gmv,
    a.direct_orders,
    a.direct_units,
    a.is_simulated,
    case when a.is_simulated then 'Mô phỏng' else 'Thật' end                       as data_source
from ads a
join {{ ref('dim_shop') }} s on s.shop_id = a.shop_id
left join item i on i.shop_id = a.shop_id and i.item_id = a.item_id
