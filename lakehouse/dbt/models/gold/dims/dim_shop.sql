{#
  dim_shop — 1 dòng / shop (file nhập tay stg_manual__shop) + kênh + kho mặc định.
  Kênh Admin có 2 "shop": admin (bán lẻ trực tiếp) và si_van_hanh (bán sỉ từ kho vận hành);
  fact gán đơn sỉ (is_wholesale) vào si_van_hanh.
#}
select
    s.shop_code,
    s.shop_name,
    s.shop_id,
    s.sale_channel_id,
    c.channel_code,
    c.channel_name,
    s.default_depot_id,
    d.depot_name                    as default_depot_name,
    s.start_date,
    s.end_date,
    s.is_active
from {{ source('silver', 'stg_manual__shop') }} s
join {{ ref('seed_nhanh_sale_channel') }} c on c.sale_channel_id = s.sale_channel_id
left join {{ source('silver', 'stg_nhanh__depots') }} d on d.depot_id = s.default_depot_id
