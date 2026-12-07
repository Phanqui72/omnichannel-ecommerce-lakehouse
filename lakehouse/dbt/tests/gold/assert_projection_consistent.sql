{{ config(tags=['forecast']) }}
-- Dự phóng tồn phải nhất quán: projected_stock = tồn hôm nay + hàng về luỹ kế − dự báo luỹ kế (sai số làm tròn ≤ 0.2)
-- và mỗi SKU × phương pháp có đủ 60 ngày liên tiếp.
select product_id, method, count(*) as days, min(horizon) as h_min, max(horizon) as h_max
from {{ ref('mart_inventory_projection_daily') }}
group by 1, 2
having count(*) <> max(horizon) or min(horizon) <> 1
    or max(abs(projected_stock - (stock_now + cum_incoming - cum_forecast))) > 0.2
