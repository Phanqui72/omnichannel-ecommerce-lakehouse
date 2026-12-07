{#
  fct_product_issues — "SẢN PHẨM LỖI": sản phẩm mà bên tạo / nhập hàng khai báo THIẾU hoặc SAI thông tin trên Nhanh
  hoặc trên các file nhập tay. 1 dòng / (sản phẩm hiện tại × loại lỗi). Không xét mã nội bộ (is_internal).

  owner = bộ phận cần bổ sung, để giao việc:
    nhap_hang   bên tạo sản phẩm / nhập hàng (mã SKU, barcode, thương hiệu, danh mục, giá, khối lượng, tên)
    mua_hang    team mua hàng (lead time)
    quan_tri    người giữ file nhóm sản phẩm (nhóm quản trị)
    san_tmdt    người giữ file map listing Shopee
  severity: loi (ảnh hưởng số liệu / vận hành) | canh_bao (nên bổ sung).

  Ghi chú: bộ dữ liệu Nhanh của đề tài không có trường MÔ TẢ sản phẩm nên chưa kiểm "thiếu mô tả";
  khi nguồn có trường này chỉ cần thêm một nhánh UNION như các luật dưới.
#}
{% set rules = [
    ("thieu_ma_sku",        "Thiếu mã SKU",                    "loi",      "nhap_hang", "coalesce(sku_code, '') = ''"),
    ("thieu_barcode",       "Thiếu barcode",                   "canh_bao", "nhap_hang", "coalesce(barcode, '') = '' and not is_combo"),
    ("thieu_thuong_hieu",   "Thiếu thương hiệu",               "canh_bao", "nhap_hang", "brand_id is null"),
    ("thieu_danh_muc_nhanh","Thiếu danh mục trên Nhanh",       "canh_bao", "nhap_hang", "category_id is null"),
    ("thieu_gia_ban",       "Thiếu giá bán lẻ",                "loi",      "nhap_hang", "coalesce(retail_price, 0) = 0"),
    ("thieu_khoi_luong",    "Thiếu khối lượng (gram)",         "canh_bao", "nhap_hang", "coalesce(weight_gram, 0) = 0 and not is_combo"),
    ("ten_dau_hieu_test",   "Tên có dấu hiệu hàng test",       "canh_bao", "nhap_hang", "lower(product_name) like '%test%'"),
    ("chua_phan_nhom",      "Chưa có nhóm quản trị",           "loi",      "quan_tri",  "manual_category is null"),
    ("thieu_lead_time",     "Thiếu lead time",                 "loi",      "mua_hang",  "is_active and not is_combo and not is_gift_sku and lead_time_days is null"),
    ("combo_thieu_thanh_phan","Combo chưa khai báo thành phần","loi",      "nhap_hang", "is_combo and component_count = 0"),
    ("chua_gan_listing",    "Đang bán nhưng chưa gắn listing Shopee", "canh_bao", "san_tmdt", "is_active and not is_combo and not is_gift_sku and sold_on_shopee_90d and not is_mapped"),
] %}

with p as (
    select * from {{ source('silver', 'stg_nhanh__products') }}
    where not is_internal
),
cat as (
    select product_id, max(category_name) as category_name from {{ source('silver', 'stg_manual__product_category') }} group by 1
),
lt as (
    select product_id, max(lead_time_days) as lead_time_days from {{ source('silver', 'stg_manual__lead_time') }} group by 1
),
combo as (
    select combo_product_id as product_id, count(*) as component_count from {{ source('silver', 'stg_nhanh__combo_items') }} group by 1
),
mapped as (
    select distinct product_id from {{ source('silver', 'stg_manual__shopee_listing_map') }} where product_id is not null
),
gifts as (
    select distinct product_id from {{ source('silver', 'stg_manual__gift_list') }}
),
shopee_90d as (
    select distinct s.product_id
    from {{ ref('int_order_line_sku_split') }} s
    where s.channel_code = 'shopee'
      and s.created_date > date_add('day', -90, (select max(data_as_of) from {{ ref('int_order_lines_enriched') }}))
),
base as (
    select
        p.product_id, p.sku_code, p.barcode, p.product_name, p.is_combo, p.is_active, p.brand_id, p.category_id,
        p.retail_price, p.weight_gram,
        c.category_name                       as manual_category,
        lt.lead_time_days,
        coalesce(cb.component_count, 0)       as component_count,
        m.product_id is not null              as is_mapped,
        g.product_id is not null              as is_gift_sku,
        s.product_id is not null              as sold_on_shopee_90d
    from p
    left join cat c   on c.product_id = p.product_id
    left join lt      on lt.product_id = p.product_id
    left join combo cb on cb.product_id = p.product_id
    left join mapped m on m.product_id = p.product_id
    left join gifts g  on g.product_id = p.product_id
    left join shopee_90d s on s.product_id = p.product_id
)
-- Mỗi luật là 1 phần tử ROW(mã, tên, mức, bộ phận, có_lỗi); UNNEST để ra 1 dòng / (SP × lỗi).
-- (Không viết 11 nhánh UNION ALL đọc lại CTE base: Trino inline CTE 11 lần → vượt giới hạn 150 stage.)
select b.product_id, b.sku_code, b.product_name, b.is_active, b.is_combo,
       r.issue_code, r.issue_name, r.severity, r.owner
from base b
cross join unnest(array[
{%- for code, name, sev, owner, cond in rules %}
    cast(row('{{ code }}', '{{ name }}', '{{ sev }}', '{{ owner }}', coalesce({{ cond }}, false))
         as row(issue_code varchar, issue_name varchar, severity varchar, owner varchar, hit boolean)){{ "," if not loop.last }}
{%- endfor %}
]) as r (issue_code, issue_name, severity, owner, hit)
where r.hit
