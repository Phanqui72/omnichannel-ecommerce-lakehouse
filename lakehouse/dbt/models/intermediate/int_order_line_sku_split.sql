{#
  int_order_line_sku_split — 1 dòng / (dòng đơn × SKU thực xuất kho).

  - Dòng thường : giữ nguyên (1 SKU, hệ số 1).
  - Dòng combo  : tách ra các SKU con theo THÀNH PHẦN LÚC BÁN (stg_nhanh__order_line_combo_items),
                  chia doanh thu và giá vốn của dòng combo cho từng SKU con theo trọng số
                      trọng số = giá lẻ SKU con tại ngày bán × số lượng con trong 1 combo
                  Giá lẻ "tại ngày bán" = ảnh chụp danh mục SP gần nhất TRƯỚC hoặc BẰNG ngày bán;
                  SP mới tạo sau ảnh chụp đó (269 dòng) → lấy ảnh chụp gần nhất SAU ngày bán.
                  Nếu mọi SKU con đều giá 0 → chia theo số lượng.
  - Làm tròn: SKU con cuối cùng nhận phần còn lại, nên Σ doanh thu các SKU con = doanh thu dòng combo (đúng tới đồng).
  Dùng cho báo cáo bán hàng theo SKU, tốc độ bán, hàng chết (combo bán ra thực chất là bán SKU con).
#}
with lines as (
    select * from {{ ref('int_order_lines_enriched') }}
),
combo_items as (
    select order_line_id, component_product_id, component_sku_code, component_name, qty_per_combo, component_quantity
    from {{ source('silver', 'stg_nhanh__order_line_combo_items') }}
),
price_hist as (
    select product_id, snapshot_date, retail_price
    from {{ source('silver', 'stg_nhanh__products_history') }}
),

-- giá lẻ SKU con tại ngày bán (as-of join): ưu tiên ảnh chụp ≤ ngày bán gần nhất, không có thì ảnh chụp > ngày bán gần nhất
price_candidates as (
    select
        ci.order_line_id,
        ci.component_product_id,
        h.retail_price,
        row_number() over (
            partition by ci.order_line_id, ci.component_product_id
            order by case when h.snapshot_date <= l.created_date then 0 else 1 end,
                     abs(date_diff('day', h.snapshot_date, l.created_date))
        ) as rn
    from combo_items ci
    join lines l       on l.order_line_id = ci.order_line_id
    join price_hist h  on h.product_id = ci.component_product_id
),
comp_price as (
    select ci.*, pc.retail_price as component_retail_price
    from combo_items ci
    left join price_candidates pc
           on pc.order_line_id = ci.order_line_id
          and pc.component_product_id = ci.component_product_id
          and pc.rn = 1
),

weighted as (
    select
        cp.*,
        cast(coalesce(cp.component_retail_price, 0) * cp.qty_per_combo as double)         as w_price,
        cast(cp.qty_per_combo as double)                                                   as w_qty
    from comp_price cp
),
weights as (
    select
        w.*,
        sum(w_price) over (partition by order_line_id)                                     as sum_w_price,
        sum(w_qty)   over (partition by order_line_id)                                     as sum_w_qty,
        row_number() over (partition by order_line_id order by w_price desc, component_product_id) as rn,
        count(*)     over (partition by order_line_id)                                     as n_comp
    from weighted w
),
shares as (
    select
        w.*,
        case when sum_w_price > 0 then w_price / sum_w_price else w_qty / sum_w_qty end    as share
    from weights w
),

combo_split as (
    select
        l.order_line_id,
        s.component_product_id                                                            as product_id,
        s.component_sku_code                                                              as sku_code,
        s.component_name                                                                  as product_name,
        s.component_quantity                                                              as quantity,
        s.component_retail_price,
        s.share,
        s.rn,
        s.n_comp,
        l.revenue_amount                                                                  as line_revenue,
        l.cost_amount                                                                     as line_cost,
        cast(round(l.revenue_amount * s.share, 2) as decimal(18, 2))                      as rev_rounded,
        cast(round(l.cost_amount * s.share, 2) as decimal(18, 2))                         as cost_rounded
    from lines l
    join shares s on s.order_line_id = l.order_line_id
    where l.is_combo
),
combo_final as (
    select
        order_line_id, product_id, sku_code, product_name, quantity, component_retail_price, share,
        -- SKU con cuối (rn = 1 là trọng số lớn nhất) nhận phần dư làm tròn
        case when rn = 1
             then line_revenue - (sum(rev_rounded) over (partition by order_line_id) - rev_rounded)
             else rev_rounded end                                                         as revenue_amount,
        case when rn = 1
             then line_cost - (sum(cost_rounded) over (partition by order_line_id) - cost_rounded)
             else cost_rounded end                                                        as cost_amount
    from combo_split
),

all_rows as (
    select order_line_id, product_id, sku_code, product_name, quantity,
           cast(null as decimal(18, 2)) as component_retail_price, 1.0e0 as share,
           revenue_amount, cost_amount, false as is_from_combo, cast(null as bigint) as combo_product_id
    from lines
    where not is_combo
    union all
    select cf.order_line_id, cf.product_id, cf.sku_code, cf.product_name, cf.quantity,
           cf.component_retail_price, cf.share,
           cf.revenue_amount, cf.cost_amount, true, l.product_id
    from combo_final cf
    join lines l on l.order_line_id = cf.order_line_id
)

select
    r.order_line_id,
    l.order_id,
    l.created_date,
    l.report_month,
    l.channel_code,
    l.shop_code,
    l.depot_id,
    l.status_group,
    l.in_placed_revenue,
    l.in_net_revenue,
    l.is_deleted,
    l.is_gift,
    r.is_from_combo,
    r.combo_product_id,
    r.product_id,
    r.sku_code,
    r.product_name,
    r.quantity,
    r.component_retail_price,
    r.share                                     as revenue_share,
    r.revenue_amount,
    r.cost_amount
from all_rows r
join lines l on l.order_line_id = r.order_line_id
