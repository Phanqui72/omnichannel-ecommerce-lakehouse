{#
  fct_product_changes — 1 dòng / lần sản phẩm ĐỔI thông tin (phiên bản SCD2 thứ 2 trở đi của dim_product).
  change_date = ngày ảnh chụp đầu tiên thấy phiên bản mới (trước 27/10/2026 ảnh chụp hằng tháng nên ngày đổi
  chính xác tới mức tháng). changed_fields liệt kê thuộc tính đã đổi so với phiên bản liền trước.
  Dùng cho ô "Số SP bị thay đổi" (trang 1) và bảng lịch sử thay đổi (trang 2).
#}
with v as (
    select
        product_id, version_no, first_seen_snapshot, sku_code, product_name, retail_price, status, is_active,
        nhanh_category_name, brand_name, is_combo,
        lag(sku_code)            over w as prev_sku_code,
        lag(product_name)        over w as prev_product_name,
        lag(retail_price)        over w as prev_retail_price,
        lag(status)              over w as prev_status,
        lag(is_active)           over w as prev_is_active,
        lag(nhanh_category_name) over w as prev_category,
        lag(brand_name)          over w as prev_brand,
        lag(is_combo)            over w as prev_is_combo
    from {{ ref('dim_product') }}
    window w as (partition by product_id order by version_no)
),
changes as (
    select
        *,
        filter(array[
            case when coalesce(sku_code, '')      <> coalesce(prev_sku_code, '')      then 'Mã SKU' end,
            case when coalesce(product_name, '')  <> coalesce(prev_product_name, '')  then 'Tên' end,
            case when coalesce(retail_price, -1)  <> coalesce(prev_retail_price, -1)  then 'Giá lẻ' end,
            case when coalesce(status, -1)        <> coalesce(prev_status, -1)        then 'Trạng thái' end,
            case when coalesce(nhanh_category_name, '') <> coalesce(prev_category, '') then 'Danh mục' end,
            case when coalesce(brand_name, '')    <> coalesce(prev_brand, '')         then 'Thương hiệu' end,
            case when is_combo <> prev_is_combo                                       then 'Loại combo' end
        ], x -> x is not null) as changed_list
    from v
    where version_no > 1
)
select
    product_id,
    version_no,
    first_seen_snapshot                                                     as change_date,
    sku_code,
    product_name,
    array_join(changed_list, ', ')                                          as changed_fields,
    cardinality(changed_list)                                               as changed_field_count,
    contains(changed_list, 'Giá lẻ')                                        as is_price_change,
    contains(changed_list, 'Tên')                                           as is_name_change,
    contains(changed_list, 'Trạng thái')                                    as is_status_change,
    prev_retail_price,
    retail_price,
    case when prev_retail_price > 0
         then round(cast((retail_price - prev_retail_price) / prev_retail_price * 100 as double), 1) end as price_change_pct,
    prev_product_name,
    prev_is_active,
    is_active
from changes
