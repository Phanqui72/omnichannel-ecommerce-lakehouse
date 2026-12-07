-- Tổng các bước P&L phải bằng lãi đóng góp của mart_revenue_profit_monthly (lệch tối đa 1 đồng / dòng).
with steps as (
    select report_month, channel_code, shop_code, sum(amount) as total
    from {{ ref('mart_pnl_steps') }}
    group by 1, 2, 3
)
select s.*, p.contribution_profit
from steps s
join {{ ref('mart_revenue_profit_monthly') }} p
  on p.report_month = s.report_month and p.channel_code = s.channel_code and p.shop_code = s.shop_code
where abs(s.total - p.contribution_profit) > 1
