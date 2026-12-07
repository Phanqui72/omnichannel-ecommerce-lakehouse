{#
  int_shopee_ads_simulated — lịch sử quảng cáo Shopee MÔ PHỎNG cho giai đoạn trước khi có dữ liệu thật.

  Vì sao: file quảng cáo Shopee chỉ có từ 19/05/2026, trong khi đơn hàng / listing có từ 01/2024.
  Để trang "Quảng cáo & marketing" và vòng đời sản phẩm xem được nhiều năm, đề tài sinh thêm dữ liệu
  quảng cáo cho 01/01/2024 → ngày trước ngày quảng cáo thật đầu tiên. Mọi dòng có is_simulated = true.
  KHÔNG dùng cho lãi lỗ: mart_revenue_profit_monthly vẫn chỉ đọc quảng cáo thật (source silver).

  Cách sinh (lặp lại được, không dùng hàm random):
    1. Hồ sơ từng chiến dịch trong giai đoạn thật: trung bình / ngày chạy của hiển thị, click, chi phí,
       GMV, đơn, SL; tỉ lệ ngày chạy (active_ratio).
    2. Hệ số mùa vụ của shop theo ngày = click listing của shop ngày đó / TB click listing / ngày của shop
       trong giai đoạn thật (giới hạn 0,2–4). Ngày đôi, Tết... tự có trong dữ liệu listing thật.
    3. Chiến dịch quảng cáo sản phẩm chỉ chạy ngày listing của nó đã tồn tại (có dòng trong listing).
    4. Nhiễu: số giả ngẫu nhiên u ∈ [0, 1) từ xxhash64(campaign_id, ngày, tên chỉ số):
         - chạy hay không: u_on < active_ratio
         - lưu lượng ×(0,7 + 0,6·u), GMV thêm ×(0,6 + 0,8·u) để ROAS dao động.
#}
{% set start_date = "date '2024-01-01'" %}

with real as (
    select a.*, s.shop_code
    from {{ source('silver', 'stg_shopee__ads_campaign_daily') }} a
    join {{ ref('dim_shop') }} s on s.shop_id = a.shop_id
),
coverage as (
    select min(ads_date) as real_start, max(ads_date) as real_end from real
),
profile as (                          -- 1 dòng / chiến dịch: TB mỗi ngày chạy + tỉ lệ ngày chạy
    select
        campaign_id,
        max(shop_id)                   as shop_id,
        max(shop_code)                 as shop_code,
        max(ad_type)                   as ad_type,
        max(ad_name)                   as ad_name,
        max(placement)                 as placement,
        max(item_id)                   as item_id,
        avg(impressions)               as impressions,
        avg(clicks)                    as clicks,
        avg(expense)                   as expense,
        avg(broad_gmv)                 as broad_gmv,
        avg(broad_orders)              as broad_orders,
        avg(broad_units)               as broad_units,
        avg(direct_gmv)                as direct_gmv,
        avg(direct_orders)             as direct_orders,
        avg(direct_units)              as direct_units,
        least(1.0, cast(count(*) as double)
              / (date_diff('day', min(ads_date), (select real_end from coverage)) + 1)) as active_ratio
    from real
    group by campaign_id
),
listing_shop_day as (                 -- click listing theo shop × ngày (cả giai đoạn mô phỏng và thật)
    select p.shop_id, p.perf_date, sum(p.product_card_clicks) as clicks
    from {{ source('silver', 'stg_shopee__product_performance') }} p
    group by 1, 2
),
shop_base as (                        -- TB click listing / ngày của shop trong giai đoạn thật
    select l.shop_id, avg(l.clicks) as avg_clicks
    from listing_shop_day l cross join coverage c
    where l.perf_date between c.real_start and c.real_end
    group by 1
),
season as (
    select l.shop_id, l.perf_date as ads_date,
           greatest(0.2, least(4.0, l.clicks / nullif(b.avg_clicks, 0))) as factor
    from listing_shop_day l
    join shop_base b on b.shop_id = l.shop_id
    cross join coverage c
    where l.perf_date >= {{ start_date }} and l.perf_date < c.real_start
),
item_days as (                        -- listing đã tồn tại ngày đó
    select distinct shop_id, item_id, perf_date
    from {{ source('silver', 'stg_shopee__product_performance') }}
),
grid as (
    select
        p.*,
        s.ads_date,
        s.factor,
        -- 3 số giả ngẫu nhiên độc lập trong [0, 1)
        (bitwise_and(from_big_endian_64(xxhash64(to_utf8(
            cast(p.campaign_id as varchar) || '|' || cast(s.ads_date as varchar) || '|on'))), 1048575)) / 1048576.0  as u_on,
        (bitwise_and(from_big_endian_64(xxhash64(to_utf8(
            cast(p.campaign_id as varchar) || '|' || cast(s.ads_date as varchar) || '|vol'))), 1048575)) / 1048576.0 as u_vol,
        (bitwise_and(from_big_endian_64(xxhash64(to_utf8(
            cast(p.campaign_id as varchar) || '|' || cast(s.ads_date as varchar) || '|gmv'))), 1048575)) / 1048576.0 as u_gmv
    from profile p
    join season s on s.shop_id = p.shop_id
    left join item_days i on i.shop_id = p.shop_id and i.item_id = p.item_id and i.perf_date = s.ads_date
    where p.item_id is null or i.item_id is not null
),
scaled as (
    select g.*,
           g.factor * (0.7 + 0.6 * g.u_vol)                          as k_vol,
           g.factor * (0.7 + 0.6 * g.u_vol) * (0.6 + 0.8 * g.u_gmv)  as k_gmv
    from grid g
    where g.u_on < g.active_ratio
)
select
    ads_date,
    shop_id,
    campaign_id,
    ad_type,
    ad_name,
    placement,
    item_id,
    cast(round(impressions * k_vol) as bigint)                           as impressions,
    cast(least(round(clicks * k_vol), round(impressions * k_vol)) as bigint) as clicks,
    cast(expense * k_vol as decimal(18, 2))                              as expense,
    cast(broad_gmv * k_gmv as decimal(18, 2))                            as broad_gmv,
    cast(round(broad_orders * k_gmv) as bigint)                          as broad_orders,
    cast(round(broad_units * k_gmv) as bigint)                           as broad_units,
    cast(direct_gmv * k_gmv as decimal(18, 2))                           as direct_gmv,
    cast(least(round(direct_orders * k_gmv), round(broad_orders * k_gmv)) as bigint) as direct_orders,
    cast(least(round(direct_units * k_gmv), round(broad_units * k_gmv)) as bigint)   as direct_units
from scaled
