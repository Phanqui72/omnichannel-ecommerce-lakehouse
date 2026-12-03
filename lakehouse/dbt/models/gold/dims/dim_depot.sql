{#
  dim_depot — 1 dòng / kho.
  is_sellable_stock: kho tính vào "tồn bán được" (bán lẻ HCM, bán lẻ HN, sỉ / vận hành).
  region: HCM / HN để gộp tồn theo miền (kho vận hành đặt ở HCM).
#}
select
    depot_id,
    depot_code,
    depot_name,
    depot_group,
    case depot_group
        when 'ban_le_hcm'  then 'Bán lẻ HCM'
        when 'ban_le_hn'   then 'Bán lẻ HN'
        when 'si_van_hanh' then 'Sỉ / vận hành'
        when 'san_fbs'     then 'Kho sàn (FBS)'
        when 'nguyen_lieu' then 'Nguyên liệu'
    end                                                                  as depot_group_name,
    depot_group in ('ban_le_hcm', 'ban_le_hn', 'si_van_hanh')           as is_sellable_stock,
    case when depot_group = 'ban_le_hn' then 'HN' else 'HCM' end        as region,
    city_name
from {{ source('silver', 'stg_nhanh__depots') }}
