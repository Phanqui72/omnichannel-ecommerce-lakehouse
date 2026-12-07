{#
  dim_product_current — 1 dòng / sản phẩm (phiên bản HIỆN TẠI của dim_product) + các thuộc tính "trạng thái kinh doanh"
  dùng làm bảng Sản phẩm trong Power BI (lọc, cây phân cấp Nhóm hàng → Sản phẩm → Combo).

  launch_status — vòng đời "mới / sắp có" để quản lý biết công ty đã và sắp có mặt hàng nào:
    noi_bo / qua_tang mã nội bộ, SKU quà tặng (không xét vòng đời bán)
    ngung_kinh_doanh  SP đã tắt trên Nhanh
    sap_ban           đã tạo trên Nhanh nhưng CHƯA bán đơn nào (thường đang chờ hàng về / chờ lên sàn)
    moi_ra_mat        đơn đầu tiên trong 60 ngày gần nhất
    dang_ban          còn lại
  activity_status: trạng thái tồn – bán của SKU thường (int_product_activity; combo / quà để NULL).
  first_sold_date: SKU thường = đơn đầu tiên (kể cả bán qua combo); combo = đơn đầu tiên có dòng combo đó.
#}
with cur as (
    select * from {{ ref('dim_product') }} where is_current
),
p as (
    select product_id, cast(created_at as date) as created_date, barcode, weight_gram, import_price
    from {{ source('silver', 'stg_nhanh__products') }}
),
as_of as (
    select max(data_as_of) as data_as_of from {{ ref('int_order_lines_enriched') }}
),
sku_sales as (
    select product_id, min(date_day) as first_sold_date, max(date_day) as last_sold_date
    from {{ ref('fct_demand_daily') }}
    where demand_units > 0
    group by 1
),
combo_sales as (
    select combo_product_id as product_id, min(created_date) as first_sold_date, max(created_date) as last_sold_date
    from {{ ref('fct_order_lines') }}
    where is_from_combo and status_group <> 'huy' and not is_deleted
    group by 1
),
activity as (
    select product_id, activity_status from {{ ref('int_product_activity') }}
),
lt as (
    select product_id, max(lead_time_days) as lead_time_days, max(supplier) as supplier
    from {{ source('silver', 'stg_manual__lead_time') }} group by 1
),
open_po as (
    select product_id, sum(quantity) as incoming_qty, min(expected_date) as next_expected_date
    from {{ source('silver', 'stg_manual__purchase_orders') }}
    where status = 'Đang về'
    group by 1
),
issues as (
    select product_id, count(*) as issue_count, count_if(severity = 'loi') as error_count
    from {{ ref('fct_product_issues') }} group by 1
),
changes as (
    select product_id, count(*) as change_count, max(change_date) as last_change_date
    from {{ ref('fct_product_changes') }} group by 1
),
base as (
    select
        c.product_id,
        c.product_sk,
        c.sku_code,
        c.product_name,
        coalesce(c.sku_code, '#' || cast(c.product_id as varchar)) || ' · ' || c.product_name          as product_label,
        c.category_name,
        c.nhanh_category_name,
        c.brand_name,
        c.is_combo,
        c.is_internal,
        c.is_active,
        c.is_gift_sku,
        c.status,
        c.retail_price,
        c.wholesale_price,
        p.import_price,
        p.barcode,
        p.weight_gram,
        p.created_date,
        coalesce(s.first_sold_date, cs.first_sold_date)                                                as first_sold_date,
        coalesce(s.last_sold_date, cs.last_sold_date)                                                  as last_sold_date,
        a.activity_status,
        lt.lead_time_days,
        lt.supplier,
        coalesce(po.incoming_qty, 0)                                                                   as incoming_qty,
        po.next_expected_date,
        coalesce(i.issue_count, 0)                                                                     as issue_count,
        coalesce(i.error_count, 0)                                                                     as issue_error_count,
        coalesce(ch.change_count, 0)                                                                   as change_count,
        ch.last_change_date,
        ao.data_as_of
    from cur c
    cross join as_of ao
    left join p             on p.product_id = c.product_id
    left join sku_sales s   on s.product_id = c.product_id and not c.is_combo
    left join combo_sales cs on cs.product_id = c.product_id and c.is_combo
    left join activity a    on a.product_id = c.product_id
    left join lt            on lt.product_id = c.product_id
    left join open_po po    on po.product_id = c.product_id
    left join issues i      on i.product_id = c.product_id
    left join changes ch    on ch.product_id = c.product_id
)
select
    *,
    case
        when is_internal                                                         then 'noi_bo'
        when not is_internal and is_gift_sku                                     then 'qua_tang'
        when not is_internal and not is_gift_sku and not is_active               then 'ngung_kinh_doanh'
        when not is_internal and not is_gift_sku and is_active and first_sold_date is null then 'sap_ban'
        when not is_internal and not is_gift_sku and is_active
             and first_sold_date > date_add('day', -60, data_as_of)                       then 'moi_ra_mat'
        else 'dang_ban'
    end                                                                          as launch_status,
    date_diff('day', coalesce(first_sold_date, created_date), data_as_of)        as days_on_market,
    case when is_combo then 'Combo' when is_internal then 'Mã nội bộ' when is_gift_sku then 'Quà tặng' else 'SKU lẻ' end
                                                                                 as product_kind
from base
