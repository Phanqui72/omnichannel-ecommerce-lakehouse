{#
  fct_reviews — 1 dòng / đánh giá Shopee (bản sửa mới nhất), gắn sản phẩm và đơn Nhanh.

  product_id : theo phân loại (shop, item, model) trong file map listing → SKU Nhanh; không khớp phân loại thì lấy
               SKU chính của listing (dim_shopee_item).
  order_id   : nối mã đơn sàn (order_sn) với app_order_id của đơn Nhanh.
  is_bad     : 1–3 sao (quy ước "đánh giá xấu" của doanh nghiệp, R02).
  Lý do chê do Shopee gắn sẵn (low_rating_reasons) được tách thành cờ để đếm theo chủ đề (R04 bản đơn giản).
  Không giữ tên / ảnh khách (Silver đã bỏ PII).
#}
with r as (
    select * from {{ source('silver', 'stg_shopee__reviews') }}
),
model_map as (
    select shop_id, item_id, model_id, min(product_id) as product_id
    from {{ source('silver', 'stg_manual__shopee_listing_map') }}
    group by 1, 2, 3
),
orders as (
    select order_id, app_order_id, created_date as order_date, status_code
    from {{ source('silver', 'stg_nhanh__orders') }}
    where app_order_id is not null
),
status as (
    select status_code, status_name, is_success from {{ ref('seed_nhanh_order_status') }}
)
select
    r.comment_id,
    r.review_date,
    s.shop_code,
    r.item_id,
    s.shop_code || '-' || cast(r.item_id as varchar)                                   as item_key,
    r.model_id,
    coalesce(m.product_id, i.main_product_id)                                          as product_id,
    m.product_id is not null                                                           as is_model_matched,
    o.order_id,
    o.order_date,
    date_diff('day', o.order_date, r.review_date)                                      as days_after_order,
    st.status_name                                                                     as order_status_name,
    coalesce(st.is_success, false)                                                     as is_order_success,
    r.rating_star,
    r.rating_star <= 3                                                                 as is_bad,
    r.comment,
    length(coalesce(r.comment, '')) > 0                                                as has_comment,
    r.image_count,
    r.has_reply,
    r.is_edited,
    r.is_hidden,
    array_join(r.low_rating_reasons, ' | ')                                            as low_rating_reasons,
    contains(coalesce(r.low_rating_reasons, cast(array[] as array(varchar))), 'Hàng lỗi hoặc bị hư hỏng')      as reason_hang_loi,
    contains(coalesce(r.low_rating_reasons, cast(array[] as array(varchar))), 'Sản phẩm chất lượng kém')       as reason_chat_luong,
    contains(coalesce(r.low_rating_reasons, cast(array[] as array(varchar))), 'Sản phẩm không như mô tả')      as reason_khong_nhu_mo_ta,
    contains(coalesce(r.low_rating_reasons, cast(array[] as array(varchar))), 'Giao hàng chậm')                as reason_giao_cham
from r
join {{ ref('dim_shop') }} s on s.shop_id = r.shop_id
left join model_map m on m.shop_id = r.shop_id and m.item_id = r.item_id and m.model_id = r.model_id
left join {{ ref('dim_shopee_item') }} i on i.shop_id = r.shop_id and i.item_id = r.item_id
left join orders o on o.app_order_id = r.order_sn
left join status st on st.status_code = o.status_code
