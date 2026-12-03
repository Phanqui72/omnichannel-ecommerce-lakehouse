{#
  dim_product — SCD2: 1 dòng / phiên bản sản phẩm.

  Nguồn: stg_nhanh__products_history (ảnh chụp ngày 1 hằng tháng, hằng ngày từ 27/10/2026).
  Một phiên bản mới bắt đầu khi một trong các thuộc tính theo dõi đổi: mã SKU, tên, giá lẻ, trạng thái,
  danh mục Nhanh, thương hiệu, cờ combo. (Giá vốn bình quân đổi gần như mỗi ngày → KHÔNG theo dõi ở đây, lấy từ fact.)
  valid_from / valid_to: [từ, đến) — phiên bản đầu tiên kéo về 1900-01-01 để các đơn bán trước ảnh chụp đầu
  (742 dòng) vẫn tìm được phiên bản; phiên bản hiện tại có valid_to = 9999-12-31.
  Vì ảnh chụp trước 27/10/2026 là hằng tháng, thời điểm đổi chính xác chỉ biết tới mức tháng.
  Danh mục quản trị (file nhập tay) là thuộc tính HIỆN TẠI, gắn cho mọi phiên bản.
#}
with hist as (
    select
        h.*,
        to_hex(md5(to_utf8(concat_ws('|',
            coalesce(h.sku_code, ''), coalesce(h.product_name, ''), coalesce(cast(h.retail_price as varchar), ''),
            coalesce(cast(h.status as varchar), ''), coalesce(cast(h.category_id as varchar), ''),
            coalesce(cast(h.brand_id as varchar), ''), cast(h.is_combo as varchar))))) as attr_hash
    from {{ source('silver', 'stg_nhanh__products_history') }} h
),
flagged as (
    select *,
        case when lag(attr_hash) over (partition by product_id order by snapshot_date) = attr_hash then 0 else 1 end as is_new_version
    from hist
),
numbered as (
    select *, sum(is_new_version) over (partition by product_id order by snapshot_date
                                        rows between unbounded preceding and current row) as version_no
    from flagged
),
versions as (
    select *
    from numbered
    where is_new_version = 1
),
ranged as (
    select
        v.*,
        lead(v.snapshot_date) over (partition by v.product_id order by v.snapshot_date) as next_from
    from versions v
)
select
    to_hex(md5(to_utf8(cast(r.product_id as varchar) || '|' || cast(r.version_no as varchar))))  as product_sk,
    r.product_id,
    cast(r.version_no as integer)                                                            as version_no,
    case when r.version_no = 1 then date '1900-01-01' else r.snapshot_date end              as valid_from,
    coalesce(r.next_from, date '9999-12-31')                                                 as valid_to,
    r.next_from is null                                                                      as is_current,
    r.snapshot_date                                                                          as first_seen_snapshot,
    r.sku_code,
    r.product_name,
    r.product_type,
    r.is_combo,
    r.is_internal,
    r.is_active,
    r.status,
    r.retail_price,
    r.wholesale_price,
    r.category_id,
    nc.category_name                                                                         as nhanh_category_name,
    r.brand_id,
    b.brand_name,
    coalesce(mc.category_name, 'Chưa phân loại')                                             as category_name,
    g.product_id is not null                                                                 as is_gift_sku
from ranged r
left join {{ source('silver', 'stg_nhanh__categories') }} nc on nc.category_id = r.category_id
left join {{ source('silver', 'stg_nhanh__brands') }} b      on b.brand_id = r.brand_id
left join {{ source('silver', 'stg_manual__product_category') }} mc on mc.product_id = r.product_id
left join (select distinct product_id from {{ source('silver', 'stg_manual__gift_list') }}) g on g.product_id = r.product_id
