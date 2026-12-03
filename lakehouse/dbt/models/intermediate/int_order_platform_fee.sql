{#
  int_order_platform_fee — 1 dòng / đơn sàn (Shopee, TikTok Shop): doanh thu đơn và phí sàn.

  Nguồn phí khác nhau theo kênh (seed_nhanh_sale_channel.platform_fee_source):
    - Shopee  (nhanh_cod_fee): lấy trường "Phí thu tiền hộ" của Nhanh (platform_fee_amount). Trường này chỉ đúng cho Shopee.
    - TikTok  (assumption)  : GIẢ ĐỊNH theo seed_cost_assumptions, áp dòng có hiệu lực tại ngày tạo đơn:
                              phí sàn = 24% doanh thu + 2.550đ / đơn, affiliate = 7,5% doanh thu.
  Chỉ đơn tính vào doanh thu đặt hàng (không hủy, không hoàn, không bị xoá) mới có phí:
  Nhanh vẫn ghi phí ước tính cho đơn hủy (Shopee hủy: 17.335 đơn, ~283 triệu) nhưng thực tế sàn không thu.
  Doanh thu đơn = Σ revenue_amount của int_order_lines_enriched (quà tặng đã = 0).
#}
with lines as (
    select * from {{ ref('int_order_lines_enriched') }}
    where channel_code in ('shopee', 'tiktok')
),
orders as (
    select order_id, platform_fee_amount, seller_received_amount
    from {{ source('silver', 'stg_nhanh__orders') }}
),
channel as (
    select channel_code, platform_fee_source from {{ ref('seed_nhanh_sale_channel') }}
),
assumption as (
    select channel_code, cost_type, rate_pct, amount_per_order,
           valid_from, coalesce(valid_to, date '9999-12-31') as valid_to
    from {{ ref('seed_cost_assumptions') }}
    where cost_type in ('platform_fee', 'affiliate_fee')
),

order_rev as (
    select
        order_id,
        min(created_date)          as created_date,
        min(report_month)          as report_month,
        min(channel_code)          as channel_code,
        min(shop_code)             as shop_code,
        min(status_group)          as status_group,
        bool_and(in_placed_revenue) as in_placed_revenue,
        bool_and(in_net_revenue)   as in_net_revenue,
        sum(revenue_amount)        as revenue_amount,
        sum(gift_nhanh_amount)     as gift_nhanh_amount
    from lines
    group by order_id
),

priced as (
    select
        r.*,
        c.platform_fee_source,
        o.platform_fee_amount      as nhanh_fee_amount,
        o.seller_received_amount,
        pf.rate_pct                as fee_rate_pct,
        pf.amount_per_order        as fee_per_order,
        af.rate_pct                as affiliate_rate_pct
    from order_rev r
    join orders o   on o.order_id = r.order_id
    join channel c  on c.channel_code = r.channel_code
    left join assumption pf on pf.channel_code = r.channel_code and pf.cost_type = 'platform_fee'
                           and r.created_date >= pf.valid_from and r.created_date < pf.valid_to
    left join assumption af on af.channel_code = r.channel_code and af.cost_type = 'affiliate_fee'
                           and r.created_date >= af.valid_from and r.created_date < af.valid_to
)

select
    order_id,
    created_date,
    report_month,
    channel_code,
    shop_code,
    status_group,
    in_placed_revenue,
    in_net_revenue,
    revenue_amount,
    gift_nhanh_amount,
    platform_fee_source,
    nhanh_fee_amount,
    seller_received_amount,
    cast(case
        when not in_placed_revenue then 0
        when platform_fee_source = 'nhanh_cod_fee' then coalesce(nhanh_fee_amount, 0)
        when platform_fee_source = 'assumption'
            then revenue_amount * coalesce(fee_rate_pct, 0) / 100 + coalesce(fee_per_order, 0)
        else 0
    end as decimal(18, 2))                                                   as platform_fee_amount,
    cast(case
        when in_placed_revenue and platform_fee_source = 'assumption'
            then revenue_amount * coalesce(affiliate_rate_pct, 0) / 100
        else 0
    end as decimal(18, 2))                                                   as affiliate_fee_amount,
    platform_fee_source = 'assumption'                                       as is_fee_assumed
from priced
