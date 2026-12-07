{#
  mart_pnl_steps — báo cáo lãi lỗ (P&L) dạng "từng bước", để vẽ biểu đồ thác nước (waterfall) ở trang "Lãi lỗ".

  Lấy từ mart_revenue_profit_monthly (đã đối soát), xoay cột thành dòng:
    1 Doanh thu thực nhận (+) → 2 Giá vốn (−) → 3 Phí sàn (−) → 4 Phí affiliate (−) → 5 Quảng cáo (−)
    → 6 Chi phí khác (−) = Lãi đóng góp (Power BI tự vẽ cột tổng).
  amount mang dấu: doanh thu dương, chi phí âm → cộng mọi bước = contribution_profit (có test kiểm).
  is_assumed: bước có số giả định (phí TikTok, quảng cáo TikTok, chi phí khác) → ghi chú dưới biểu đồ.
#}
with p as (
    select * from {{ ref('mart_revenue_profit_monthly') }}
)
select
    p.report_month,
    p.channel_code,
    p.shop_code,
    s.step_order,
    s.step_name,
    s.step_group,
    cast(s.amount as decimal(18, 2))     as amount,
    s.is_assumed
from p
cross join unnest(array[
    cast(row(1, '1. Doanh thu thực nhận', 'doanh_thu', p.revenue_net,                   false)
         as row(step_order integer, step_name varchar, step_group varchar, amount decimal(18, 2), is_assumed boolean)),
    cast(row(2, '2. Giá vốn',             'chi_phi',   -p.cogs,                         false)
         as row(step_order integer, step_name varchar, step_group varchar, amount decimal(18, 2), is_assumed boolean)),
    cast(row(3, '3. Phí sàn',             'chi_phi',   -p.platform_fee,                 p.channel_code = 'tiktok')
         as row(step_order integer, step_name varchar, step_group varchar, amount decimal(18, 2), is_assumed boolean)),
    cast(row(4, '4. Phí affiliate',       'chi_phi',   -p.affiliate_fee,                p.channel_code = 'tiktok')
         as row(step_order integer, step_name varchar, step_group varchar, amount decimal(18, 2), is_assumed boolean)),
    cast(row(5, '5. Quảng cáo',           'chi_phi',   -coalesce(p.ads_cost, 0),        p.ads_cost_source = 'gia_dinh')
         as row(step_order integer, step_name varchar, step_group varchar, amount decimal(18, 2), is_assumed boolean)),
    cast(row(6, '6. Chi phí khác',        'chi_phi',   -p.other_cost,                   p.other_cost > 0)
         as row(step_order integer, step_name varchar, step_group varchar, amount decimal(18, 2), is_assumed boolean))
]) as s (step_order, step_name, step_group, amount, is_assumed)
