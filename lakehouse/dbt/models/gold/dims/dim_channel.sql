{# dim_channel — 1 dòng / kênh bán (từ seed_nhanh_sale_channel). #}
select
    sale_channel_id,
    channel_code,
    channel_name,
    is_marketplace,
    platform_fee_source
from {{ ref('seed_nhanh_sale_channel') }}
