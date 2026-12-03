-- Quảng cáo Shopee: Σ chi phí các chiến dịch của một shop trong ngày = chi phí ở bảng tổng ngày.
-- Lệch → crawl thiếu chiến dịch (hoặc thiếu ngày ở một trong hai bảng).
-- Cho phép lệch ≤ 1đ do làm tròn sau khi chia 100.000. Trả về shop × ngày lệch: 0 dòng → PASS.
with c as (
    select shop_id, ads_date, sum(expense) as expense, sum(broad_gmv) as broad_gmv
    from {{ source('silver', 'stg_shopee__ads_campaign_daily') }}
    group by 1, 2
)
select coalesce(c.shop_id, s.shop_id) as shop_id,
       coalesce(c.ads_date, s.ads_date) as ads_date,
       c.expense as campaign_expense, s.expense as summary_expense,
       c.broad_gmv as campaign_gmv, s.broad_gmv as summary_gmv
from c
full join {{ source('silver', 'stg_shopee__ads_daily_summary') }} s
       on s.shop_id = c.shop_id and s.ads_date = c.ads_date
where abs(coalesce(c.expense, 0) - coalesce(s.expense, 0)) > 1
   or abs(coalesce(c.broad_gmv, 0) - coalesce(s.broad_gmv, 0)) > 1
